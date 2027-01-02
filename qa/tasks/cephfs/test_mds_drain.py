"""
Tests for the drain of an MDS rank: "ceph fs drain" and "ceph fs clear-drain".

A rank other than rank 0 goes from up:active to up:draining when it drains.
In up:draining the rank continues to serve its clients, and it exports its
metadata to the other ranks. Then its daemon reports down:drained and goes
back to standby. The rank stays in the "in" set with no daemon: it is
"drained". It is not failed, and the file system is not degraded. While the
drain is requested, the rank is "held": no standby daemon takes it. After
"ceph fs clear-drain", a standby daemon starts the rank in up:starting.

Rank 0 keeps the root inode: it goes to up:draining, keeps its daemon and
the active role, and moves the dirfrags of the root directory to the other
ranks. Then its daemon reports down:drained, and the monitor adds rank 0 to
"drained" and keeps the daemon in up:draining. Rank 0 stays drained until
"ceph fs clear-drain" or until its daemon leaves. "ceph fs clear-drain"
moves the daemon back to up:active. TestDrainRank0 has the tests of rank 0.

The tests that kill an MDS daemon at a kill point are in
test_mds_drain_kill.

Many tests hold a rank in up:draining with a quiesce set: a rank does not
export the subtree that holds a quiesce root, so the drain waits until the
release of the set.

These cases have no test, because a cluster cannot show them in a stable
way: a beacon of a draining rank in the short window at the end of rejoin,
two exports between two draining ranks that freeze each other, a beacon
that comes after a change of the monitor leader while a drain is not yet
committed, and a client request at the end of a drain that the client sends
to an active rank because it has no session with the draining rank (the
client must use an old hint in the short time between the close of the
sessions and the new MDSMap).

See: https://tracker.ceph.com/issues/77994
"""

import errno
import json
import logging
import math
import random
import signal
import threading
import time
from io import StringIO

from teuthology.exceptions import CommandFailedError
from teuthology.orchestra import run

from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.cephfs.fragmented_root import FragmentedRoot
from tasks.cephfs.fuse_mount import FuseMount
from tasks.cephfs.test_exports import check_lookup_with_no_up_rank

log = logging.getLogger(__name__)

# MDCache::KILL_SHUTDOWN_AT: the kill points at the end of a stop or a drain
SHUTDOWN_LOGCAP = 9
SHUTDOWN_GLOBALSNAPREALMREMOVAL = 12

# Timeout for a drain to end, also under load: an export that cannot get its
# locks is tried again at the next tick of the rank.
DRAIN_TIMEOUT = 300


class DrainTestCase(CephFSTestCase):
    """
    Base class of the drain tests. The helpers read the MDSMap of self.fs.
    """
    CLIENTS_REQUIRED = 1
    MDSS_REQUIRED = 4

    def setUp(self):
        super().setUp()
        self._quiesce_set_ids = []
        self._loads = []

    def tearDown(self):
        # A writer that a quiesce set blocks keeps its mount busy: release
        # each set before the base class unmounts the clients.
        for set_id in self._quiesce_set_ids:
            try:
                self._quiesce_db("--set-id", set_id, "--release",
                                 tries=3)
            except Exception as e:
                log.warning(f"could not release quiesce set {set_id}: {e}")
        # A test that fails does not stop its background loads. Stop them
        # before the base class unmounts the clients.
        self._end_loads()
        super().tearDown()

    # background loads

    def _add_load(self, stop, proc):
        """
        Record a background process of mount_a that ends when the file
        `stop` (a path of mount_a) exists. tearDown ends each process that
        the test did not end.
        """
        self._loads.append((stop, proc))

    def _end_loads(self, timeout=60):
        """
        Create the stop file of each recorded process that runs, and wait
        until the process ends.
        """
        loads, self._loads = self._loads, []
        for stop, proc in loads:
            if proc.finished:
                continue
            try:
                self.mount_a.run_shell_payload(f"touch {stop}", timeout=30,
                                               check_status=False)
                self.wait_until_true(lambda: proc.finished, timeout=timeout,
                                     period=1)
            except Exception as e:
                log.warning(f"a background load did not stop: {e}")

    # create load

    # The number of client loops of a create load.
    CREATE_LOAD_WORKERS = 4
    # The most files that each loop creates. All loops together stay below
    # mds_bal_split_size, so the load does not split the directory.
    CREATE_LOAD_FILES = 2000
    # The time in seconds between two creates of a loop.
    CREATE_LOAD_SLEEP = 0.1
    # The fewest files that all loops together must create. The load runs
    # for more than 5 seconds.
    CREATE_LOAD_MIN_FILES = 100
    # The time in seconds for the move of the metadata under the load.
    CREATE_LOAD_MOVE_TIMEOUT = 60
    # The perf counters that a failure under the load reports.
    CREATE_LOAD_COUNTERS = [('mds', 'exported'),
                            ('mds_cache', 'ireq_exportdir'),
                            ('mds_server', 'dispatch_server_request'),
                            ('mds_cache', 'strays_migrated')]

    def _load_counters(self, name):
        """
        Return the values of CREATE_LOAD_COUNTERS of the daemon, or None if
        its admin socket does not answer or if it has no such counter. A
        drained daemon respawns as a standby daemon, which has no counters
        of a rank.
        """
        try:
            perf = self.fs.mds_asok(['perf', 'dump'], mds_id=name)
        except CommandFailedError as e:
            log.info(f"no perf dump of mds.{name}: {e}")
            return None
        if perf is None:
            return None
        try:
            return [perf[section][key]
                    for section, key in self.CREATE_LOAD_COUNTERS]
        except KeyError as e:
            log.info(f"no counter {e} in the perf dump of mds.{name}")
            return None

    def _check_rank_daemon(self, rank, gid):
        """
        Return the MDSMap. Fail if the rank is failed or if a daemon other
        than `gid` holds it. A rank other than rank 0 can have no daemon:
        it is drained.
        """
        mdsmap = self._mdsmap()
        allowed = (gid,) if rank == 0 else (gid, None)
        self.assertNotIn(rank, mdsmap['failed'], f"rank {rank} daemon failed")
        self.assertIn(self._rank_gid(rank, mdsmap), allowed,
                      f"rank {rank} daemon failed")
        return mdsmap

    def _drain_under_create_load(self, rank, directory, moved, what):
        """
        Drain the rank while CREATE_LOAD_WORKERS client loops create new
        empty files in `directory` of mount_a. Wait at most
        CREATE_LOAD_MOVE_TIMEOUT seconds, while the load runs, until
        moved(mdsmap, before, now) is true. `before` and `now` are the
        values of CREATE_LOAD_COUNTERS of the daemon of the rank at the
        drain and now, and `now` can be None. Then stop the load, and check
        that it created at least CREATE_LOAD_MIN_FILES files. Return the
        gid of the daemon of the rank.

        The failure message gives `what` and the change of each counter.
        The test reads counters only: a high debug level under this load
        can fill the disk.
        """
        info = self.fs.get_rank(rank=rank)
        name, gid = info['name'], info['gid']

        # Nudge the dirty scatterlocks on each tick. This is not a debug
        # level: it only makes the collision of a nudge and an export in
        # the same tick more likely.
        self._config_set('mds', 'mds_scatter_nudge_interval', '1')

        # ": >" creates the file with no setattr, as touch(1) does. A loop
        # that cannot create a file fails the process.
        stop = "stop_load"
        loader = self.mount_a.run_shell_payload(
            "pids=; "
            f"for w in $(seq 1 {self.CREATE_LOAD_WORKERS}); do "
            f"(i=0; while ! test -f {stop} && "
            f"[ $i -lt {self.CREATE_LOAD_FILES} ]; do "
            f": > {directory}/f.$w.$i || exit 1; i=$((i+1)); "
            f"sleep {self.CREATE_LOAD_SLEEP}; done) & "
            "pids=\"$pids $!\"; done; "
            "rc=0; for p in $pids; do wait $p || rc=1; done; exit $rc",
            wait=False)
        self._add_load(stop, loader)
        done = False
        message = None
        try:
            # Let the load make the locks of the directory dirty.
            time.sleep(5)
            before = self._load_counters(name)
            self.assertIsNotNone(before, f"no perf dump of mds.{name}")
            self._drain(rank)
            start = time.time()
            while time.time() < start + self.CREATE_LOAD_MOVE_TIMEOUT:
                mdsmap = self._check_rank_daemon(rank, gid)
                if moved(mdsmap, before, self._load_counters(name)):
                    done = True
                    break
                time.sleep(1)
            if done:
                log.info(f"rank {rank}: {what} in "
                         f"{time.time() - start:.1f} s under load")
            else:
                # Read the counters while the daemon is still up.
                after = self._load_counters(name)
                if after is None:
                    changes = "no perf dump"
                else:
                    changes = ", ".join(
                        f"{section}.{key} +{a - b}"
                        for (section, key), a, b
                        in zip(self.CREATE_LOAD_COUNTERS, after, before))
                message = (f"rank {rank} did not {what} in "
                           f"{self.CREATE_LOAD_MOVE_TIMEOUT} s under load: "
                           f"{changes}")
        finally:
            self._end_loads()
        self.assertTrue(done, message)
        self.assertTrue(loader.finished, "the create load did not stop")
        loader.wait()
        files = int(self.mount_a.run_shell_payload(
            f'ls {directory} | grep -c "^f\\." || true'
        ).stdout.getvalue().strip())
        log.info(f"the create load made {files} files")
        self.assertGreaterEqual(files, self.CREATE_LOAD_MIN_FILES,
                                "the create load did not run")
        return gid

    # commands

    def _drain(self, rank, fs_name=None):
        """
        Run "fs drain" and return the text of the monitor.
        """
        p = self.run_ceph_cmd("fs", "drain", fs_name or self.fs.name,
                              str(rank), stderr=StringIO())
        return self._last_line(p.stderr.getvalue())

    def _clear_drain(self, rank, fs_name=None):
        """
        Run "fs clear-drain" and return the text of the monitor.
        """
        p = self.run_ceph_cmd("fs", "clear-drain", fs_name or self.fs.name,
                              str(rank), stderr=StringIO())
        return self._last_line(p.stderr.getvalue())

    @staticmethod
    def _last_line(text):
        """
        Return the last line of the output of a command. The ceph tool of a
        development build writes warnings before the text of the monitor.
        """
        lines = text.strip().splitlines()
        return lines[-1].strip() if lines else ""

    def _config_set(self, section, key, value):
        """
        Set a configuration option, and remove it when the test ends. The
        test removes it itself: do not rely on the reset of tearDown.
        """
        self.config_set(section, key, value)
        self.addCleanup(self.config_rm, section, key)

    def _setup_ranks(self, max_mds):
        self.fs.set_max_mds(max_mds)
        return self.fs.wait_for_daemons()

    # MDSMap

    def _mdsmap(self):
        return self.fs.get_mds_map()

    def _fsmap_epoch(self):
        return json.loads(self.get_ceph_cmd_stdout(
            "fs", "dump", "--format=json"))['epoch']

    def _rank_info(self, rank, mdsmap=None):
        """
        Return the info of the daemon that holds the rank, or None.
        """
        if mdsmap is None:
            mdsmap = self._mdsmap()
        gid = mdsmap['up'].get(f"mds_{rank}")
        if gid is None:
            return None
        return mdsmap['info'][f"gid_{gid}"]

    def _rank_state(self, rank, mdsmap=None):
        info = self._rank_info(rank, mdsmap)
        return info['state'] if info else None

    def _rank_gid(self, rank, mdsmap=None):
        info = self._rank_info(rank, mdsmap)
        return info['gid'] if info else None

    def _rank_name(self, rank, mdsmap=None):
        info = self._rank_info(rank, mdsmap)
        return info['name'] if info else None

    def _wait_rank_state(self, rank, state, timeout=120):
        self.wait_until_true(lambda: self._rank_state(rank) == state,
                             timeout=timeout, period=1)

    def _has_active_role(self, rank, mdsmap=None):
        """
        True if the daemon of the rank is up:active, or if the rank is rank
        0 and its daemon is up:draining. Rank 0 keeps the root inode: it
        drains with the active role.
        """
        state = self._rank_state(rank, mdsmap)
        return (state == "up:active" or
                (rank == 0 and state == "up:draining"))

    def _wait_ranks_active(self, ranks, timeout=180):
        """
        Wait until each rank has the active role (see _has_active_role()).
        """
        def all_active():
            mdsmap = self._mdsmap()
            return all(self._has_active_role(r, mdsmap) for r in ranks)
        self.wait_until_true(all_active, timeout=timeout, period=1)

    def _is_drained(self, rank, mdsmap=None, held=True):
        """
        True if the rank is drained: it is in "in" and in "drained", it has
        no daemon, and it is not failed. A held rank is also in "draining".
        """
        if mdsmap is None:
            mdsmap = self._mdsmap()
        return (rank in mdsmap['in'] and
                rank in mdsmap['drained'] and
                rank not in mdsmap['failed'] and
                f"mds_{rank}" not in mdsmap['up'] and
                (rank in mdsmap['draining']) == held)

    def _wait_drained(self, rank, timeout=DRAIN_TIMEOUT, held=True):
        self.wait_until_true(lambda: self._is_drained(rank, held=held),
                             timeout=timeout, period=1)

    def _is_rank0_drained(self, gid=None, mdsmap=None):
        """
        True if rank 0 is drained: it is in "drained" and in "draining",
        and its daemon stays in up:draining. If `gid` is given, the daemon
        is `gid`.
        """
        if mdsmap is None:
            mdsmap = self._mdsmap()
        info = self._rank_info(0, mdsmap)
        return (0 in mdsmap['drained'] and
                0 in mdsmap['draining'] and
                info is not None and
                info['state'] == "up:draining" and
                (gid is None or info['gid'] == gid))

    def _wait_rank0_drained(self, gid=None, timeout=DRAIN_TIMEOUT):
        self.wait_until_true(lambda: self._is_rank0_drained(gid),
                             timeout=timeout, period=1)

    def _standby_names(self):
        return [i['name'] for i in self.fs.status().get_standbys()]

    def _rank_history(self, rank, first_epoch):
        """
        Return the list of (FSMap epoch, gid, state) of the rank, from
        first_epoch to the current epoch, with one entry for each change.
        """
        history = []
        for epoch in range(first_epoch, self._fsmap_epoch() + 1):
            mdsmap = self.fs.status(epoch=epoch).get_fsmap(
                self.fs.id)['mdsmap']
            entry = (self._rank_gid(rank, mdsmap),
                     self._rank_state(rank, mdsmap))
            if not history or history[-1][1:] != entry:
                history.append((epoch,) + entry)
        log.info(f"history of rank {rank}: {history}")
        return history

    # perf counters

    def _mds_cache_counter(self, rank, name):
        """
        Return the perf counter `name` of the MDS cache of the rank.
        """
        return self.fs.rank_asok(['perf', 'dump', 'mds_cache'],
                                 rank=rank)['mds_cache'][name]

    # subtrees

    def _make_dir(self, path, files=0):
        self.mount_a.run_shell_payload(
            f"mkdir -p {path} && "
            f"for i in $(seq 1 {files}); do echo $i > {path}/f$i; done")

    def _pin(self, path, rank, wait=True):
        """
        Pin a directory of mount_a to a rank, and wait until the rank is
        auth for it.
        """
        self.mount_a.setfattr(path, "ceph.dir.pin", str(rank))
        if wait:
            self._wait_auth(f"/{path}", rank)

    def _set_mask(self, path, mask):
        """
        Set ceph.dir.bal.mask of a directory of mount_a. The value "-1"
        removes the mask.
        """
        self.mount_a.setfattr(path, "ceph.dir.bal.mask", mask)

    def _wait_replica_mask(self, path, rank, mask, timeout=60):
        """
        Wait until the inode of a directory of mount_a on the rank has the
        ceph.dir.bal.mask `mask`. A rank that is not the auth of the inode
        gets a new mask some time after the setxattr.
        """
        ino = self.mount_a.path_to_ino(path)

        def rank_mask():
            inode = self.fs.rank_asok(['dump', 'inode', str(ino)], rank=rank)
            for x in inode.get('xattrs', []):
                if x['key'] == "ceph.dir.bal.mask":
                    return x['val']
            return None
        self.wait_until_equal(rank_mask, mask, timeout=timeout)

    def _auth_paths(self, rank):
        """
        Return the paths of the subtrees that the rank is auth for.
        """
        return sorted(s['dir']['path'] for s in self._get_subtrees(rank=rank)
                      if s['auth_first'] == rank)

    def _is_auth(self, path, rank):
        return path in self._auth_paths(rank)

    def _wait_auth(self, path, rank, timeout=60):
        self.wait_until_true(lambda: self._is_auth(path, rank),
                             timeout=timeout, period=1)

    def _auth_rank(self, path):
        """
        Return the up rank that is auth for the subtree `path`, or None.
        """
        for r in self.fs.get_ranks():
            if r['state'] in ("up:active", "up:draining") and \
               self._is_auth(path, r['rank']):
                return r['rank']
        return None

    def _perf_mds(self, rank, name):
        """
        Return the perf counter `name` of the section "mds" of the rank,
        for example "imported" or "exported".
        """
        return self.fs.rank_asok(['perf', 'dump', 'mds'],
                                 rank=rank)['mds'][name]

    def _move_counters(self, ranks):
        """
        Return {(rank, name): value} of the perf counters mds.imported and
        mds.exported of the ranks.
        """
        return {(rank, name): self._perf_mds(rank, name)
                for rank in ranks for name in ("imported", "exported")}

    def _check_moves(self, before, expected):
        """
        Check the change of each counter of _move_counters() since
        `before`. `expected` gives {(rank, name): change}.
        """
        for (rank, name), change in expected.items():
            self.assertEqual(self._perf_mds(rank, name) - before[(rank, name)],
                             change, f"change of mds.{name} of rank {rank}")

    # quiesce

    def _quiesce_db(self, *args, tries=30, timeout=600):
        """
        Send "quiesce db" to the quiesce leader. Return (exit status, JSON).
        """
        status, out = None, None
        for _ in range(tries):
            leader = self._mdsmap()['qdb_leader']
            if leader == 0:
                time.sleep(1)
                continue
            p = self.run_ceph_cmd("tell", f"mds.{leader}", "quiesce", "db",
                                  *args, stdout=StringIO(), stderr=StringIO(),
                                  check_status=False, timeout=timeout)
            status = p.exitstatus
            try:
                out = json.loads(p.stdout.getvalue())
            except json.JSONDecodeError:
                out = None
            if status == errno.ENOTTY:
                # the leader changed
                time.sleep(1)
                continue
            break
        return status, out

    def _quiesce(self, path, set_id, timeout=300, expiration=3600):
        """
        Quiesce `path` (a path of the file system) and wait until the set is
        QUIESCED.
        """
        self._quiesce_set_ids.append(set_id)
        status, out = self._quiesce_db(
            path, "--set-id", set_id, "--timeout", str(timeout),
            "--expiration", str(expiration), "--await")
        self.assertEqual(status, 0, f"quiesce of {path}: {out}")
        self.assertEqual(out['sets'][set_id]['state']['name'], "QUIESCED")

    def _release(self, set_id):
        status, out = self._quiesce_db("--set-id", set_id, "--release",
                                       "--await")
        self.assertEqual(status, 0, f"release of {set_id}: {out}")
        self._quiesce_set_ids.remove(set_id)

    def _hold_draining(self, rank, path="hold", files=10):
        """
        Make the directory `path` with files, pin it to `rank` and quiesce
        `path`/q. Then drain the rank and wait until it is up:draining. The
        rank cannot export `path`, so it stays in up:draining until the
        release of the returned quiesce set.
        """
        self._make_dir(f"{path}/q", files=files)
        self._pin(path, rank)
        set_id = f"hold-{path.replace('/', '-')}"
        self._quiesce(f"/{path}/q", set_id)
        self._drain(rank)
        self._wait_rank_state(rank, "up:draining")
        return set_id

    def _hold_rank0(self, max_mds=2):
        """
        Hold rank 0 in up:draining with its metadata: make /h/q and /h/x,
        quiesce /h/q and drain rank 0. The root dirfrag that holds the
        dentry "h" is on the path of the quiesce root, so rank 0 does not
        split the root and does not export it until the release of the
        returned set. /h/x is not below the quiesce root: rank 0 serves
        the operations in it.
        """
        self._setup_ranks(max_mds)
        self._make_dir("h/q", files=5)
        self._make_dir("h/x", files=5)
        set_id = "hold0"
        self._quiesce("/h/q", set_id)
        self._drain(0)
        self._wait_rank_state(0, "up:draining")
        mdsmap = self._mdsmap()
        self.assertIn(0, mdsmap['draining'])
        self.assertNotIn(0, mdsmap['drained'])
        self.assertEqual(self._root_frags(0), ["0x1"])
        return set_id

    # health and status

    def _health_checks(self):
        health = json.loads(self.get_ceph_cmd_stdout(
            "health", "detail", "--format=json"))
        return health.get('checks', {})

    def _drain_check(self):
        """
        Return (summary, [detail]) of FS_WITH_DRAINING_RANK, or None.
        """
        check = self._health_checks().get('FS_WITH_DRAINING_RANK')
        if check is None:
            return None
        return (check['summary']['message'],
                [d['message'] for d in check['detail']])

    def _wait_drain_check(self, expected, timeout=60):
        """
        Wait until FS_WITH_DRAINING_RANK is `expected`: (summary, details)
        or None.
        """
        def check():
            current = self._drain_check()
            log.info(f"FS_WITH_DRAINING_RANK: {current}")
            return current == expected
        self.wait_until_true(check, timeout=timeout, period=2)

    def _fs_status_rows(self):
        out = json.loads(self.get_ceph_cmd_stdout(
            "fs", "status", self.fs.name, "--format=json"))
        return out['mdsmap']

    def _client_session_ranks(self, mount):
        """
        Return the ranks with which a FUSE client has a session, or None for
        a kernel client.
        """
        if not isinstance(mount, FuseMount):
            return None
        sessions = mount.admin_socket(['mds_sessions'])['sessions']
        return sorted(s['mds'] for s in sessions)

    # cluster log

    def _cluster_log(self):
        """
        Return the last entries of the cluster log, the oldest entry first.
        "ceph -w" does not give its lines before it ends, because the tool
        buffers its output.
        """
        return json.loads(self.get_ceph_cmd_stdout(
            "log", "last", "10000", "--format=json"))

    @staticmethod
    def _log_key(entry):
        return (entry['name'], entry['seq'], entry['stamp'])

    def _watch_cluster_log(self):
        """
        Return the key of the last entry of the cluster log. Give it to
        _wait_cluster_log() to wait for an entry that comes later.
        """
        # "log last <n>" with a small n can give fewer entries than n, or
        # none: ask for the complete window.
        entries = self._cluster_log()
        return self._log_key(entries[-1]) if entries else None

    def _cluster_log_since(self, start, name=None):
        """
        Return the messages of the cluster log entries that come after the
        entry `start` of _watch_cluster_log(). "log last" gives a window
        that moves: when `start` is not in the window, each entry of the
        window is newer. If `name` is given, for example "mds.a", return
        only the entries of that daemon.
        """
        entries = self._cluster_log()
        keys = [self._log_key(e) for e in entries]
        if start in keys:
            entries = entries[keys.index(start) + 1:]
        return [e['message'] for e in entries
                if name is None or e['name'] == name]

    def _cluster_log_has(self, start, text, name=None):
        return any(text in m for m in self._cluster_log_since(start, name))

    def _wait_cluster_log(self, start, text, timeout=120, name=None):
        """
        Wait until an entry with the text comes after the entry `start` of
        _watch_cluster_log(). If `name` is given, the entry must come from
        that daemon.
        """
        self.wait_until_true(
            lambda: self._cluster_log_has(start, text, name),
            timeout=timeout, period=2)

    # client writers

    def _client_time(self):
        p = self.mount_a.client_remote.run(args=["date", "+%s.%N"],
                                           stdout=StringIO())
        return float(p.stdout.getvalue().strip())

    def _start_progress_writer(self, path):
        """
        Start PROGRESS_WRITER in the directory `path` of mount_a.
        """
        self.mount_a.run_shell_payload(f"mkdir -p {path} && rm -f {path}/stop")
        script = self.mount_a.client_remote.mktemp(data=PROGRESS_WRITER)
        writer = self.mount_a.run_shell_payload(f"python3 {script} {path}",
                                                wait=False)
        self._add_load(f"{path}/stop", writer)
        return writer

    def _stop_progress_writer(self, path, writer):
        """
        Stop the writer and return the client times of its creates.
        """
        self.mount_a.run_shell_payload(f"touch {path}/stop")
        writer.wait()
        out = self.mount_a.read_file(f"{path}/progress")
        return [float(t) for t in out.split()]

    @staticmethod
    def _longest_gap(times, start, end):
        """
        Return the longest time in [start, end] with no create of a writer.
        """
        points = [start] + [t for t in times if start < t < end] + [end]
        return max(b - a for a, b in zip(points, points[1:]))

    # root dirfrags

    def _up_ranks(self):
        return [r['rank'] for r in self.fs.get_ranks()
                if r['state'] in ("up:active", "up:draining")]

    @staticmethod
    def _is_root_dirfrag(dirfrag):
        return dirfrag == "0x1" or dirfrag.startswith("0x1.")

    @staticmethod
    def _dirfrag_bits(dirfrag):
        """
        Return the number of bits of a dirfrag string of "get subtrees", for
        example 0 for "0x1" and 3 for "0x1.010*".
        """
        if "." not in dirfrag:
            return 0
        return len(dirfrag.split(".", 1)[1].rstrip("*"))

    @staticmethod
    def _leaf_to_dirfrag(leaf):
        """
        Convert a leaf of "dirfrag ls /", for example "400000/2", to the
        dirfrag string of "get subtrees", for example "0x1.01*".
        """
        value, bits = leaf.split("/")
        bits = int(bits)
        if bits == 0:
            return "0x1"
        return "0x1." + format(int(value, 16) >> (24 - bits),
                               f"0{bits}b") + "*"

    def _root_frags(self, rank):
        """
        Return the dirfrags of the root that the rank is auth for.
        """
        return sorted(s['dir']['dirfrag']
                      for s in self._get_subtrees(rank=rank, path="")
                      if self._is_root_dirfrag(s['dir']['dirfrag']) and
                      s['auth_first'] == rank)

    def _root_owners(self, ranks=None):
        """
        Return {dirfrag: [ranks that are auth for it]} for the root.
        """
        owners = {}
        for rank in ranks if ranks is not None else self._up_ranks():
            for df in self._root_frags(rank):
                owners.setdefault(df, []).append(rank)
        log.info(f"auth ranks of the root dirfrags: {owners}")
        return owners

    def _root_leaves(self):
        """
        Return the leaves of the fragment tree of the root, from rank 0.
        """
        return [f['str'] for f in self.fs.dirfrag_leaves("/", rank=0)]

    def _root_owners_ok(self, ranks=None):
        """
        True if each leaf of the root has exactly one auth rank.
        """
        owners = self._root_owners(ranks)
        leaves = sorted(self._leaf_to_dirfrag(f) for f in self._root_leaves())
        return (sorted(owners) == leaves and
                all(len(r) == 1 for r in owners.values()))

    def _root_drained(self):
        """
        True if rank 0 is auth for no dirfrag of the root, and each leaf has
        exactly one auth rank.
        """
        return self._root_frags(0) == [] and self._root_owners_ok()

    def _wait_root_drained(self, timeout=DRAIN_TIMEOUT):
        self.wait_until_true(self._root_drained, timeout=timeout, period=2)

    def _root_merged(self):
        return (self._root_leaves() == ["0/0"] and
                self._root_frags(0) == ["0x1"])

    def _wait_root_merged(self, timeout=180):
        self.wait_until_true(self._root_merged, timeout=timeout, period=2)

    def _dist_bits(self):
        """
        Return the number of bits that a dirfrag of a distributed ephemeral
        pin needs: MDCache::get_ephemeral_dist_frag_bits().
        """
        max_mds = self._mdsmap()['max_mds']
        if max_mds <= 1:
            return 0
        factor = float(self.config_get(
            'mds', 'mds_export_ephemeral_distributed_factor'))
        return max(0, math.ceil(math.log2(factor * max_mds)))

    def _check_rank0_subtrees(self):
        """
        Check that rank 0 is auth for no dirfrag of the root, and for no
        other subtree with entries.
        """
        self.assertEqual(self._root_frags(0), [])
        for path in self._auth_paths(0):
            if path.startswith("~mds0") or path == "":
                continue
            self.assertEqual(self.mount_a.ls(path.lstrip("/")), [],
                             f"rank 0 is auth for {path}")

    def _make_root_entries(self, count=40, prefix="r"):
        """
        Make `count` files and `count` directories (with one file each)
        directly in the root. Return the names.
        """
        self.mount_a.run_shell_payload(
            f"for i in $(seq 1 {count}); do echo {prefix}f$i > {prefix}f$i; "
            f"mkdir {prefix}d$i; echo {prefix}d$i > {prefix}d$i/f; done")
        return ([f"{prefix}f{i}" for i in range(1, count + 1)] +
                [f"{prefix}d{i}" for i in range(1, count + 1)])

    # mount_b (a test class with CLIENTS_REQUIRED = 2)

    def _remount_b(self):
        self.mount_b.umount_wait()
        self.mount_b.mount_wait()

    def _stat_b(self, path, limit=30):
        """
        Run "stat" of `path` on mount_b, and wait at most `limit` seconds
        until it ends. Return the time that it took. "timeout" cannot stop
        a request that waits in FUSE, so the stat runs in the background:
        a stat that does not end makes the test fail and not hang.
        """
        start = time.time()
        p = self.mount_b.run_shell(["stat", path], wait=False,
                                   check_status=False)
        while not p.finished and time.time() - start < limit:
            time.sleep(0.5)
        took = time.time() - start
        self.assertTrue(p.finished, f"stat of {path} did not end in {limit}s")
        p.wait()
        self.assertEqual(p.exitstatus, 0, f"stat of {path} failed")
        return took

    def _check_root_entries(self, names, mount=None):
        """
        Check that a readdir of the root gives each name one time, and that
        each file and each directory has its content.
        """
        mount = mount or self.mount_a
        ls = mount.ls()
        self.assertEqual(len(ls), len(set(ls)), f"duplicate names: {ls}")
        self.assertEqual(sorted(set(names) - set(ls)), [])
        mount.run_shell_payload(
            f"for n in {' '.join(names)}; do "
            f"if [ -d $n ]; then test \"$(cat $n/f)\" = $n; "
            f"else test \"$(cat $n)\" = $n; fi || exit 1; done")


class TestDrainCommands(DrainTestCase):
    """
    The rules of the monitors for "fs drain", "fs clear-drain" and the
    commands that change the ranks.
    """

    def test_unknown_fs(self):
        """
        The commands fail with ENOENT for a file system that does not exist.
        """
        for cmd in ("drain", "clear-drain"):
            self.negtest_ceph_cmd(args=["fs", cmd, "nosuchfs", "1"],
                                  retval=errno.ENOENT,
                                  errmsgs="Not found: 'nosuchfs'")

    def test_unknown_rank(self):
        """
        "fs drain" and "fs clear-drain" of a rank that does not exist fail
        with ENOENT and change nothing.
        """
        self._setup_ranks(2)
        epoch = self._mdsmap()['epoch']
        for cmd in ("drain", "clear-drain"):
            for rank in ("2", "5", "255"):
                self.negtest_ceph_cmd(
                    args=["fs", cmd, self.fs.name, rank],
                    retval=errno.ENOENT,
                    errmsgs=f"rank {rank} does not exist in file system "
                            f"{self.fs.name}")
        self.assertEqual(self._mdsmap()['epoch'], epoch)

    def test_rank_out_of_range(self):
        """
        The commands accept a rank from 0 to 255. The ceph tool refuses
        other values. The monitor also refuses them when a client does not
        check the signature of the command.
        """
        for cmd in ("drain", "clear-drain"):
            for rank in ("256", "4294967297", "-1"):
                self.negtest_ceph_cmd(
                    args=["fs", cmd, self.fs.name, rank],
                    retval=errno.EINVAL, errmsgs="not in range [0, 255]")

        # A mon_command() through librados does not check the range. The
        # script runs where the ceph tool of the test runs, with the same
        # configuration and keyring (as the raw mon_command() checks of
        # qa/workunits/cephtool/test.sh do). It needs the python3 binding
        # of librados.
        script = f"""
import json, sys
try:
    import rados
except ImportError:
    print("NO_RADOS")
    sys.exit(0)
c = rados.Rados(conffile='')
c.connect()
for prefix in ("fs drain", "fs clear-drain"):
    for rank in (256, 4294967297):
        cmd = {{"prefix": prefix, "fs_name": "{self.fs.name}", "rank": rank}}
        ret, outb, outs = c.mon_command(json.dumps(cmd), b'')
        print(json.dumps([prefix, rank, ret, outs]))
c.shutdown()
"""
        p = self.ceph_cluster.mon_manager.controller.run(
            args=["sudo", "python3", "-c", script], stdout=StringIO())
        out = p.stdout.getvalue().strip()
        if out == "NO_RADOS":
            self.skipTest("no python3 binding of librados on the host of "
                          "the monitor")
        results = [json.loads(line) for line in out.splitlines()]
        log.info(f"mon_command results: {results}")
        self.assertEqual(len(results), 4)
        for prefix, rank, ret, outs in results:
            self.assertEqual(ret, -errno.EINVAL, f"{prefix} {rank}")
            self.assertEqual(outs, "Invalid rank", f"{prefix} {rank}")
        self.assertEqual(self._mdsmap()['draining'], [])

    def test_no_drain_target(self):
        """
        A rank cannot drain when no other rank can take its metadata: with
        one rank, and with two ranks when the other rank drains or is
        drained.
        """
        no_target = (f"no other rank of file system {self.fs.name} can take "
                     f"its metadata (such a rank is below max_mds, and it is "
                     f"not damaged, stopping, draining or drained)")
        self.negtest_ceph_cmd(args=["fs", "drain", self.fs.name, "0"],
                              retval=errno.EINVAL,
                              errmsgs="cannot drain rank 0: " + no_target)
        self.assertEqual(self._mdsmap()['draining'], [])

        self._setup_ranks(2)
        self._drain(1)
        self._wait_drained(1)
        self.negtest_ceph_cmd(args=["fs", "drain", self.fs.name, "0"],
                              retval=errno.EINVAL,
                              errmsgs="cannot drain rank 0: " + no_target)

        # rank 0 drains: rank 1 cannot drain
        self._clear_drain(1)
        self._wait_ranks_active([0, 1])
        self._drain(0)
        self.negtest_ceph_cmd(args=["fs", "drain", self.fs.name, "1"],
                              retval=errno.EINVAL,
                              errmsgs="cannot drain rank 1: " + no_target)
        self.assertEqual(self._mdsmap()['draining'], [0])

    def test_drain_while_other_rank_leaves(self):
        """
        A rank in up:stopping or in up:draining does not count as a rank
        that can take metadata, also after "fs clear-drain" of a rank that
        is still in up:draining. A rank in up:stopping cannot drain.
        """
        self._setup_ranks(2)
        # a quiesce set keeps rank 1 in up:stopping
        self._make_dir("s/q", files=10)
        self._pin("s", 1)
        self._quiesce("/s/q", "stop")
        self.fs.set_max_mds(1)
        self._wait_rank_state(1, "up:stopping")
        self.negtest_ceph_cmd(
            args=["fs", "drain", self.fs.name, "1"], retval=errno.EBUSY,
            errmsgs="rank 1 is up:stopping: the rank leaves the file system,"
                    " a drain is not necessary")
        self.negtest_ceph_cmd(args=["fs", "drain", self.fs.name, "0"],
                              retval=errno.EINVAL, errmsgs="no other rank")
        self.assertEqual(self._mdsmap()['draining'], [])
        self._release("stop")
        self.wait_until_true(lambda: 1 not in self._mdsmap()['in'],
                             timeout=DRAIN_TIMEOUT, period=1)

        # rank 1 drains, and its drain is cleared while it is in up:draining
        self.fs.set_max_mds(2)
        self._wait_ranks_active([0, 1])
        self._wait_auth("/s", 1)
        set_id = self._hold_draining(1, path="d")
        out = self._clear_drain(1)
        self.assertIn("will finish draining; then a standby daemon will start "
                      "it", out)
        self.assertEqual(self._rank_state(1), "up:draining")
        self.negtest_ceph_cmd(args=["fs", "drain", self.fs.name, "0"],
                              retval=errno.EINVAL, errmsgs="no other rank")
        self._release(set_id)
        self.assertEqual(self._mdsmap()['draining'], [])

    def test_max_mds_needs_drain_target(self):
        """
        "fs set max_mds" fails with EBUSY when a rank drains and no rank
        below the new max_mds can take metadata. A larger max_mds works.
        """
        self._setup_ranks(2)
        out = self._drain(0)
        self.assertEqual(
            out, f"rank 0 of file system {self.fs.name} is draining; rank 0 "
                 f"keeps its daemon in up:draining and moves the dirfrags "
                 f"of the root directory to the other ranks")
        self.negtest_ceph_cmd(
            args=["fs", "set", self.fs.name, "max_mds", "1",
                  "--yes-i-really-mean-it"],
            retval=errno.EBUSY,
            errmsgs="cannot set max_mds to 1: rank(s) 0 drain or are "
                    "drained, and no rank below 1 can take metadata (such a "
                    "rank is not damaged, stopping, draining or drained); "
                    "clear a drain first ('ceph fs clear-drain')")
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['max_mds'], 2)
        self.assertEqual(self._rank_state(1, mdsmap), "up:active")

        self.fs.set_max_mds(3)
        self._wait_ranks_active([0, 1, 2])
        self.assertEqual(self._mdsmap()['draining'], [0])

    def test_max_mds_needs_drain_target_with_cleared_draining_rank(self):
        """
        The rule of test_max_mds_needs_drain_target also counts a rank whose
        drain is cleared while its daemon is in up:draining: the rank is in
        no drain set, but it cannot take metadata. A quiesce set holds rank
        1 in up:draining, rank 0 drains, and the drain of rank 1 is
        cleared. "fs set max_mds" 1 and 2 fail with EBUSY, and the text
        names ranks 0 and 1.

        Rank 0 is in the draining set here, so the commands fail with EBUSY
        also when the monitor does not count rank 1. The test finds that
        error only by the rank list of the text: the list must name rank 1,
        the cleared rank in up:draining. test_max_mds_needs_drain_target
        tests the check itself.
        """
        self._setup_ranks(3)
        set_id = self._hold_draining(1)
        self.assertEqual(
            self._drain(0),
            f"rank 0 of file system {self.fs.name} is draining; rank 0 "
            f"keeps its daemon in up:draining and moves the dirfrags of the "
            f"root directory to the other ranks")
        self.assertEqual(
            self._clear_drain(1),
            f"rank 1 of file system {self.fs.name} will finish draining; "
            f"then a standby daemon will start it")
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['draining'], [0])
        self.assertEqual(self._rank_state(1, mdsmap), "up:draining")

        for n in (1, 2):
            self.negtest_ceph_cmd(
                args=["fs", "set", self.fs.name, "max_mds", str(n),
                      "--yes-i-really-mean-it"],
                retval=errno.EBUSY,
                errmsgs=f"cannot set max_mds to {n}: rank(s) 0,1 drain or "
                        f"are drained, and no rank below {n} can take "
                        f"metadata (such a rank is not damaged, stopping, "
                        f"draining or drained); clear a drain first "
                        f"('ceph fs clear-drain')")
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['max_mds'], 3)
        self.assertEqual(sorted(mdsmap['in']), [0, 1, 2])
        self.assertEqual(mdsmap['draining'], [0])
        self.assertEqual(self._rank_state(1, mdsmap), "up:draining")

        self._clear_drain(0)
        self._release(set_id)
        self._wait_ranks_active([0, 1, 2], timeout=DRAIN_TIMEOUT)
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['draining'], [])
        self.assertEqual(mdsmap['drained'], [])

    def test_lower_max_mds_stops_drained_rank(self):
        """
        When max_mds goes below a drained rank, the monitor stops the rank.
        A rank that ends its drain at or above max_mds is stopped too.
        """
        self._setup_ranks(3)
        self._drain(2)
        self._wait_drained(2)
        with self.assert_cluster_log(
                f"drained rank 2 of filesystem {self.fs.name} is now stopped "
                f"(max_mds is 2)"):
            self.fs.set_max_mds(2)
            self.wait_until_true(
                lambda: 2 in self._mdsmap()['stopped'], timeout=60, period=1)
        mdsmap = self._mdsmap()
        self.assertNotIn(2, mdsmap['in'])
        self.assertEqual(mdsmap['drained'], [])
        self.assertEqual(mdsmap['draining'], [])

        # rank 2 ends its drain after max_mds went below it
        self.fs.set_max_mds(3)
        self._wait_ranks_active([0, 1, 2])
        set_id = self._hold_draining(2)
        self.fs.set_max_mds(2)
        self.assertEqual(self._rank_state(2), "up:draining")
        with self.assert_cluster_log(
                f"finished draining rank 2 in filesystem {self.fs.name}; "
                f"max_mds is 2, the monitor stops the rank when it is the "
                f"highest rank"):
            self._release(set_id)
            self.wait_until_true(
                lambda: 2 in self._mdsmap()['stopped'],
                timeout=DRAIN_TIMEOUT, period=1)
        self.assertNotIn(2, self._mdsmap()['in'])

    def test_no_stop_above_drained_rank(self):
        """
        No rank stops above a rank other than 0 that drains or is drained.
        With 3 ranks and rank 1 drained, "max_mds 2", "max_mds 1" and
        "down true" fail with EBUSY, and the MDSMap does not change. After
        "fs clear-drain" and up:active, "max_mds 2" works. While rank 1 is
        in up:draining, "max_mds 2" fails too.
        """
        self._setup_ranks(3)
        self._drain(1)
        self._wait_drained(1)
        for n in (2, 1):
            self.negtest_ceph_cmd(
                args=["fs", "set", self.fs.name, "max_mds", str(n),
                      "--yes-i-really-mean-it"],
                retval=errno.EBUSY,
                errmsgs=f"cannot set max_mds to {n}: rank(s) 2 must stop, "
                        f"and lower rank(s) 1 drain or are drained; clear "
                        f"the drain ('ceph fs clear-drain') and wait until "
                        f"the rank is active")
        self.negtest_ceph_cmd(
            args=["fs", "set", self.fs.name, "down", "true"],
            retval=errno.EBUSY,
            errmsgs=f"{self.fs.name}: cannot set down to true: rank(s) 2 "
                    f"must stop, and lower rank(s) 1 drain or are drained; "
                    f"clear the drain ('ceph fs clear-drain') and wait until "
                    f"the rank is active, or use 'ceph fs fail'")
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['max_mds'], 3)
        self.assertEqual(sorted(mdsmap['in']), [0, 1, 2])
        self.assertEqual(mdsmap['draining'], [1])
        self.assertTrue(self._is_drained(1, mdsmap))
        self.assertEqual(self._rank_state(2, mdsmap), "up:active")

        self._clear_drain(1)
        self._wait_ranks_active([0, 1, 2])
        self.fs.set_max_mds(2)
        self.wait_until_true(lambda: 2 not in self._mdsmap()['in'],
                             timeout=DRAIN_TIMEOUT, period=1)

        # rank 1 in up:draining
        self.fs.set_max_mds(3)
        self._wait_ranks_active([0, 1, 2])
        set_id = self._hold_draining(1)
        self.negtest_ceph_cmd(
            args=["fs", "set", self.fs.name, "max_mds", "2",
                  "--yes-i-really-mean-it"],
            retval=errno.EBUSY,
            errmsgs="cannot set max_mds to 2: rank(s) 2 must stop, and "
                    "lower rank(s) 1 drain or are drained")
        self.assertEqual(self._mdsmap()['max_mds'], 3)
        self.assertEqual(self._rank_state(2), "up:active")
        self._release(set_id)
        self._wait_drained(1)

    def test_no_stop_above_cleared_draining_rank(self):
        """
        A rank whose drain is cleared while its daemon is in up:draining is
        in no drain set, but the daemon finishes the drain. Then the rank is
        drained with no daemon. So no rank stops above it: with 3 ranks,
        "max_mds 2" and "down true" fail with EBUSY, and the MDSMap does not
        change. A second "fs clear-drain" tells the state. When rank 1 is
        active again, "max_mds 2" works.
        """
        self._setup_ranks(3)
        set_id = self._hold_draining(1)
        self.assertEqual(
            self._clear_drain(1),
            f"rank 1 of file system {self.fs.name} will finish draining; "
            f"then a standby daemon will start it")
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['draining'], [])
        self.assertEqual(self._rank_state(1, mdsmap), "up:draining")

        self.negtest_ceph_cmd(
            args=["fs", "set", self.fs.name, "max_mds", "2",
                  "--yes-i-really-mean-it"],
            retval=errno.EBUSY,
            errmsgs="cannot set max_mds to 2: rank(s) 2 must stop, and "
                    "lower rank(s) 1 drain or are drained; clear the drain "
                    "('ceph fs clear-drain') and wait until the rank is "
                    "active")
        self.negtest_ceph_cmd(
            args=["fs", "set", self.fs.name, "down", "true"],
            retval=errno.EBUSY,
            errmsgs=f"{self.fs.name}: cannot set down to true: rank(s) 2 "
                    f"must stop, and lower rank(s) 1 drain or are drained; "
                    f"clear the drain ('ceph fs clear-drain') and wait until "
                    f"the rank is active, or use 'ceph fs fail'")
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['max_mds'], 3)
        self.assertEqual(sorted(mdsmap['in']), [0, 1, 2])
        self.assertEqual(mdsmap['draining'], [])
        self.assertEqual(self._rank_state(1, mdsmap), "up:draining")
        self.assertEqual(self._rank_state(2, mdsmap), "up:active")

        self.assertEqual(
            self._clear_drain(1),
            f"rank 1 of file system {self.fs.name} is not in the draining "
            f"set; its daemon is in up:draining and will finish draining; "
            f"then a standby daemon will start it")
        self.assertEqual(self._mdsmap()['draining'], [])

        self._release(set_id)
        self._wait_ranks_active([0, 1, 2], timeout=DRAIN_TIMEOUT)
        self.assertEqual(self._mdsmap()['drained'], [])
        self.fs.set_max_mds(2)
        self.wait_until_true(lambda: 2 not in self._mdsmap()['in'],
                             timeout=DRAIN_TIMEOUT, period=1)

    def test_no_drain_below_stopping_rank(self):
        """
        "fs drain" of a rank other than 0 fails with EBUSY while a higher
        rank stops. A quiesce set keeps rank 2 in up:stopping after
        "max_mds 2". When rank 2 is stopped, rank 1 drains.
        """
        self._setup_ranks(3)
        self._make_dir("s/q", files=10)
        self._pin("s", 2)
        self._quiesce("/s/q", "stop")
        self.fs.set_max_mds(2)
        self.negtest_ceph_cmd(
            args=["fs", "drain", self.fs.name, "1"], retval=errno.EBUSY,
            errmsgs="cannot drain rank 1: rank(s) 2 stop or must stop "
                    "(max_mds is 2); retry when they are stopped")
        self.assertEqual(self._mdsmap()['draining'], [])
        self._wait_rank_state(2, "up:stopping")
        self.negtest_ceph_cmd(
            args=["fs", "drain", self.fs.name, "1"], retval=errno.EBUSY,
            errmsgs="cannot drain rank 1: rank(s) 2 stop or must stop")
        self.assertEqual(self._mdsmap()['draining'], [])
        self._release("stop")
        self.wait_until_true(lambda: 2 not in self._mdsmap()['in'],
                             timeout=DRAIN_TIMEOUT, period=1)
        self._drain(1)
        self._wait_drained(1)

    def test_drained_rank_and_larger_max_mds(self):
        """
        While rank 1 is drained, a larger max_mds starts a new rank 2, not
        rank 1.
        """
        self._setup_ranks(2)
        self._drain(1)
        self._wait_drained(1)
        self.fs.set_max_mds(3)
        self._wait_rank_state(2, "up:active")
        mdsmap = self._mdsmap()
        self.assertTrue(self._is_drained(1, mdsmap))
        self.assertEqual(sorted(mdsmap['in']), [0, 1, 2])

    def test_drain_is_idempotent(self):
        """
        A second "fs drain" of a draining or a drained rank succeeds and
        changes nothing.
        """
        def drain_state():
            # A beacon can change the epoch of the MDSMap: compare the drain
            # sets and the daemon of the rank.
            mdsmap = self._mdsmap()
            return (mdsmap['draining'], mdsmap['drained'],
                    self._rank_gid(2, mdsmap), self._rank_state(2, mdsmap))

        self._setup_ranks(3)
        set_id = self._hold_draining(2)
        before = drain_state()
        self.assertEqual(before[0], [2])
        self.assertEqual(before[3], "up:draining")
        self.assertEqual(
            self._drain(2),
            f"rank 2 of file system {self.fs.name} is already draining")
        self.assertEqual(drain_state(), before)
        self._release(set_id)
        self._wait_drained(2)
        before = drain_state()
        self.assertEqual(before, ([2], [2], None, None))
        self.assertEqual(
            self._drain(2),
            f"rank 2 of file system {self.fs.name} is already drained")
        self.assertEqual(drain_state(), before)
        self.assertTrue(self._is_drained(2))

    def test_clear_drain_not_draining(self):
        """
        "fs clear-drain" of a rank that does not drain changes nothing.
        """
        def drain_state():
            # A beacon can change the epoch of the MDSMap: compare the drain
            # sets and the daemon of the rank.
            mdsmap = self._mdsmap()
            return (mdsmap['draining'], mdsmap['drained'],
                    self._rank_gid(1, mdsmap), self._rank_state(1, mdsmap))

        self._setup_ranks(2)
        before = drain_state()
        self.assertEqual(before[:2], ([], []))
        self.assertEqual(before[3], "up:active")
        self.assertEqual(
            self._clear_drain(1),
            f"rank 1 of file system {self.fs.name} is not draining")
        self.assertEqual(drain_state(), before)

    def test_drain_again_before_restart(self):
        """
        A drained rank whose drain is cleared waits for a standby daemon. No
        standby takes a rank while the file system is not joinable. A new
        "fs drain" holds the rank again.
        """
        self._setup_ranks(2)
        self._drain(1)
        self._wait_drained(1)
        self.fs.set_joinable(False)
        self.assertEqual(
            self._clear_drain(1),
            f"rank 1 of file system {self.fs.name} is drained and no longer "
            f"held; no standby daemon starts it while the file system is not "
            f"joinable")
        self.assertTrue(self._is_drained(1, held=False))
        self.assertEqual(
            self._clear_drain(1),
            f"rank 1 of file system {self.fs.name} is drained and not held; "
            f"no standby daemon starts it while the file system is not "
            f"joinable")
        self.assertEqual(
            self._drain(1),
            f"rank 1 of file system {self.fs.name} is drained; no standby "
            f"daemon will start it until 'ceph fs clear-drain'")
        self.assertTrue(self._is_drained(1, held=True))

        self.fs.set_joinable(True)
        time.sleep(10)
        self.assertTrue(self._is_drained(1, held=True))
        self._clear_drain(1)
        self._wait_ranks_active([0, 1])
        self.assertEqual(self._mdsmap()['drained'], [])

    def test_cleared_rank_waits_for_other_drain(self):
        """
        A drained rank whose drain is cleared does not start while a
        different rank is in up:draining: the monitor starts a rank only
        when no rank is in up:creating, up:starting, up:stopping or
        up:draining. Here a quiesce set holds rank 2 in up:draining. After
        the release, rank 2 ends its drain, and a standby daemon starts
        rank 1.
        """
        self._setup_ranks(3)
        self._drain(1)
        self._wait_drained(1)
        set_id = self._hold_draining(2)
        self.assertEqual(
            self._clear_drain(1),
            f"rank 1 of file system {self.fs.name} is drained and no longer "
            f"held; a standby daemon will start it")
        grace = float(self.config_get('mon', 'mds_beacon_grace'))
        deadline = time.time() + grace + 5
        while time.time() < deadline:
            mdsmap = self._mdsmap()
            self.assertTrue(self._is_drained(1, mdsmap, held=False))
            self.assertEqual(self._rank_state(2, mdsmap), "up:draining")
            time.sleep(1)
        self.assertNotEqual(self._standby_names(), [])

        self._release(set_id)
        self._wait_drained(2)
        self._wait_rank_state(1, "up:active")
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['draining'], [2])
        self.assertEqual(mdsmap['drained'], [2])

    def test_drain_damaged_rank(self):
        """
        "fs drain" of a damaged rank puts the rank in the draining set. The
        reply says that the rank drains when a standby daemon takes it
        after "ceph mds repaired". While the file system is not joinable,
        the reply also says that no standby daemon takes the rank.
        """
        self._setup_ranks(2)
        # A corrupt journal header makes the next daemon of rank 1 damaged
        self.fs.set_joinable(False)
        self.fs.rank_fail(rank=1)
        self.wait_until_true(lambda: 1 in self._mdsmap()['failed'],
                             timeout=60, period=1)
        self.fs.radosm(["put", "201.00000000", "-"],
                       stdin=StringIO("not a journal header" * 10))
        self.fs.set_joinable(True)
        self.wait_until_true(lambda: 1 in self._mdsmap()['damaged'],
                             timeout=120, period=1)
        self.assertEqual(
            self._drain(1),
            f"rank 1 of file system {self.fs.name} is in the draining set; "
            f"it is damaged, and it drains when a standby daemon takes it "
            f"after 'ceph mds repaired'")
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['draining'], [1])
        self.assertEqual(mdsmap['damaged'], [1])
        self.assertEqual(mdsmap['drained'], [])

        # While the file system is not joinable, the reply also says that
        # no standby daemon takes the rank.
        self._clear_drain(1)
        self.assertEqual(self._mdsmap()['draining'], [])
        self.fs.set_joinable(False)
        try:
            self.assertEqual(
                self._drain(1),
                f"rank 1 of file system {self.fs.name} is in the draining "
                f"set; it is damaged, and it drains when a standby daemon "
                f"takes it after 'ceph mds repaired', and no standby daemon "
                f"takes it while the file system is not joinable")
        finally:
            self.fs.set_joinable(True)
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['draining'], [1])
        self.assertEqual(mdsmap['damaged'], [1])

    def test_fs_down_clears_drains(self):
        """
        "fs set down true" clears the drains. Each drained rank stops, the
        file system goes down and comes back with all ranks.
        """
        self._setup_ranks(3)
        self.mount_a.umount_wait()
        self._drain(2)
        self._wait_drained(2)

        p = self.run_ceph_cmd("fs", "set", self.fs.name, "down", "true",
                              stderr=StringIO())
        self.assertIn("Cleared the drain of rank(s) 2.", p.stderr.getvalue())
        self.assertEqual(self._mdsmap()['draining'], [])

        def is_down():
            mdsmap = self._mdsmap()
            return mdsmap['in'] == [] and mdsmap['up'] == {}
        self.wait_until_true(is_down, timeout=180, period=1)
        self.assertEqual(self._mdsmap()['drained'], [])

        self.fs.set_down(False)
        self.fs.wait_for_daemons()
        mdsmap = self._mdsmap()
        self.assertEqual(sorted(mdsmap['in']), [0, 1, 2])
        self.assertEqual(mdsmap['draining'], [])
        self.assertEqual(mdsmap['drained'], [])

    def test_drain_rank0_needs_root_dirfrags_feature(self):
        """
        Rank 0 drains only when the file system has the incompat feature 13
        "fragmented root directory". A drain of another rank does not need
        it. After "fs fail", rank 1 is failed, and the reply says that no
        standby daemon takes it while the file system is not joinable.
        """
        self._setup_ranks(2)
        self.mount_a.umount_wait()
        self.fs.fail()
        self.run_ceph_cmd("fs", "compat", self.fs.name, "rm_incompat", "13")
        compat = self._mdsmap()['compat']['incompat']
        self.assertNotIn("feature_13", compat)

        self.negtest_ceph_cmd(
            args=["fs", "drain", self.fs.name, "0"], retval=errno.EOPNOTSUPP,
            errmsgs=f"cannot drain rank 0: rank 0 drains by moving the "
                    f"dirfrags of the root directory to other ranks, but file "
                    f"system {self.fs.name} does not have the incompat "
                    f"feature \"fragmented root directory\" (13)")
        self.assertEqual(self._mdsmap()['draining'], [])
        self.assertEqual(
            self._drain(1),
            f"rank 1 of file system {self.fs.name} is in the draining set; "
            f"it is failed, and no standby daemon takes it while the file "
            f"system is not joinable")
        self._clear_drain(1)

    def test_drain_rank0_after_rmfailed(self):
        """
        A rank that "mds rmfailed" removed has no daemon and is not failed.
        It cannot take metadata, so rank 0 cannot drain. The reply of "fs
        drain" of the rank tells that a standby daemon takes it only while
        fewer than max_mds ranks are in. A larger max_mds creates the rank
        again.
        """
        self._setup_ranks(2)
        self.fs.set_joinable(False)
        self.fs.rank_fail(rank=1)
        self.wait_until_true(lambda: 1 in self._mdsmap()['failed'],
                             timeout=60, period=1)
        self.run_ceph_cmd("mds", "rmfailed", f"{self.fs.name}:1",
                          "--yes-i-really-mean-it")
        mdsmap = self._mdsmap()
        log.info(f"in {mdsmap['in']} failed {mdsmap['failed']}")
        self.assertNotIn(1, mdsmap['failed'])
        self.negtest_ceph_cmd(args=["fs", "drain", self.fs.name, "0"],
                              retval=errno.EINVAL, errmsgs="no other rank")
        self.assertEqual(self._mdsmap()['draining'], [])

        self.fs.set_joinable(True)
        self.assertEqual(
            self._drain(1),
            f"rank 1 of file system {self.fs.name} is in the draining set; "
            f"it has no daemon and is not failed, and it drains when a "
            f"standby daemon takes it; a standby daemon takes it only while "
            f"fewer than max_mds (2) ranks are in")
        self._clear_drain(1)
        self.fs.set_max_mds(3)
        self._wait_ranks_active([0, 1, 2])


class TestDrain(DrainTestCase):
    """
    The drain of a rank other than rank 0.
    """

    def test_drain_with_client_io(self):
        """
        Drain rank 1 while a client writes in a directory of the rank. No
        operation fails. The rank goes to up:draining, then it is drained
        and held: it stays in "in" with no daemon, it is not failed, and no
        standby takes it. After "fs clear-drain" a standby daemon starts the
        rank in up:starting, and the rank takes metadata again.
        """
        status = self._setup_ranks(3)
        rank1 = self.fs.get_rank(rank=1, status=status)
        self._make_dir("io", files=1)
        self._pin("io", 1)
        self.mount_a.run_shell_payload("cat io/f1")
        session_ranks = self._client_session_ranks(self.mount_a)
        if session_ranks is not None:
            self.assertIn(1, session_ranks)

        # tearDown creates the stop file if the test fails
        writer = self.mount_a.run_shell_payload(
            "set -e; for i in $(seq 1 2000); do test -f stop_io && exit 1; "
            "echo $i > io/w$i; done; "
            "for i in $(seq 1 2000); do test $(cat io/w$i) = $i; done",
            wait=False)
        self._add_load("stop_io", writer)
        time.sleep(2)
        first_epoch = self._fsmap_epoch()
        with self.assert_cluster_log(
                f"finished draining rank 1 in filesystem {self.fs.name}; "
                f"rank stays drained until 'ceph fs clear-drain'"):
            self.assertEqual(
                self._drain(1),
                f"rank 1 of file system {self.fs.name} is draining")
            self._wait_drained(1)
        writer.wait()
        self.mount_a.run_shell_payload("test $(ls io | wc -l) -eq 2001")

        history = self._rank_history(1, first_epoch)
        states = [state for _, gid, state in history if gid == rank1['gid']]
        self.assertIn("up:draining", states)
        self.assertEqual(history[-1][1:], (None, None))

        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['draining'], [1])
        self.assertEqual(mdsmap['drained'], [1])
        self.assertEqual(mdsmap['failed'], [])
        self.assertEqual(mdsmap['stopped'], [])
        self.assertEqual(sorted(mdsmap['in']), [0, 1, 2])
        self.assertEqual(mdsmap['max_mds'], 3)
        checks = self._health_checks()
        self.assertNotIn('FS_DEGRADED', checks)
        self.assertNotIn('MDS_UP_LESS_THAN_MAX', checks)
        self.assertIn('FS_WITH_DRAINING_RANK', checks)

        # the daemon goes back to standby, and no standby takes the held
        # rank in a few beacon intervals
        self.wait_until_true(lambda: rank1['name'] in self._standby_names(),
                             timeout=60, period=1)
        grace = float(self.config_get('mon', 'mds_beacon_grace'))
        time.sleep(grace + 5)
        self.assertTrue(self._is_drained(1))
        # MDSS_REQUIRED is a minimum: a run can have more standby daemons
        self.assertGreaterEqual(len(self._standby_names()), 2)

        # the client has no session with rank 1, and it uses the metadata
        # that moved to the other ranks
        session_ranks = self._client_session_ranks(self.mount_a)
        if session_ranks is not None:
            self.assertNotIn(1, session_ranks)
        self.mount_a.run_shell_payload(
            "test $(cat io/w2000) = 2000 && touch io/new && ls io > /dev/null")

        # a standby daemon starts rank 1 again, and the pin moves /io back
        first_epoch = self._fsmap_epoch()
        self.assertEqual(
            self._clear_drain(1),
            f"rank 1 of file system {self.fs.name} is drained and no longer "
            f"held; a standby daemon will start it")
        self._wait_rank_state(1, "up:active", timeout=60)
        history = self._rank_history(1, first_epoch)
        self.assertIn("up:starting", [state for _, _, state in history])
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['drained'], [])
        self.assertEqual(mdsmap['draining'], [])
        self._wait_auth("/io", 1)
        self.mount_a.run_shell_payload("test -f io/new && touch io/new2")

    def test_clear_drain_while_draining(self):
        """
        "fs clear-drain" of a rank in up:draining: the rank finishes its
        drain, and then a standby daemon starts it again. The rank is never
        held.
        """
        status = self._setup_ranks(2)
        rank1 = self.fs.get_rank(rank=1, status=status)
        set_id = self._hold_draining(1)
        self.assertEqual(
            self._clear_drain(1),
            f"rank 1 of file system {self.fs.name} will finish draining; "
            f"then a standby daemon will start it")
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['draining'], [])
        self.assertEqual(self._rank_state(1, mdsmap), "up:draining")

        with self.assert_cluster_log(
                f"finished draining rank 1 in filesystem {self.fs.name}; "
                f"drain was cleared, a standby daemon will start the rank"):
            self._release(set_id)

            def restarted():
                mdsmap = self._mdsmap()
                self.assertEqual(mdsmap['draining'], [])
                return (self._rank_state(1, mdsmap) == "up:active" and
                        self._rank_gid(1, mdsmap) != rank1['gid'])
            self.wait_until_true(restarted, timeout=DRAIN_TIMEOUT, period=1)
        self.assertEqual(self._mdsmap()['drained'], [])
        self._wait_auth("/hold", 1)

    def test_failover_of_draining_rank(self):
        """
        Fail the daemon of a rank in up:draining while the monitors propose
        slowly. The rank gets one new daemon. That daemon goes to
        up:draining after its recovery, never to up:active, and it ends the
        drain.

        The failover cancels the quiesce set that holds the drain: a
        quiesce set does not stay through a failover.
        """
        self._setup_ranks(2)
        self._make_dir("other", files=20)
        self._pin("other", 1)
        self._hold_draining(1)
        old_gid = self._rank_gid(1)
        first_epoch = self._fsmap_epoch()

        # Each step of the recovery waits for the proposal interval. A beacon
        # with up:active from the new daemon must not fail the daemon.
        self._config_set('mon', 'paxos_propose_interval', 30)
        self.fs.rank_fail(rank=1)
        self._wait_drained(1, timeout=600)
        self.config_rm('mon', 'paxos_propose_interval')

        history = self._rank_history(1, first_epoch)
        new_gids = {gid for _, gid, _ in history
                    if gid is not None and gid != old_gid}
        self.assertEqual(len(new_gids), 1, f"daemons of rank 1: {history}")
        new_states = [state for _, gid, state in history if gid in new_gids]
        self.assertNotIn("up:active", new_states)
        self.assertIn("up:draining", new_states)
        self.mount_a.run_shell_payload(
            "test $(cat other/f20) = 20 && touch hold/q/new other/new")

    def test_failover_of_draining_rank_with_open_stray(self):
        """
        A client holds an unlinked file of rank 2 open, and rank 2 has no
        auth subtree other than its MDS directory. Rank 2 fails, and a new
        daemon takes it while the rank is in the draining set. The new
        daemon goes from up:rejoin to up:draining. It must move the stray
        of the open file to rank 0 before it closes the client sessions.
        Else the stray loses the caps of the client, the MDS purges it,
        and the client loses the data of its open file.

        The new daemon fetches its MDS directory after up:draining starts,
        and only then can it find its strays. mds_sleep_rank_change holds
        mds_lock at each state change of the new daemon, so a tick waits
        for mds_lock and runs before the fetch ends.
        """
        size = 4 * 1024 * 1024
        self._setup_ranks(3)
        name2 = self._rank_name(2)
        # MDSS_REQUIRED is a minimum: a run can have more standby daemons
        standbys = self._standby_names()
        self.assertGreaterEqual(len(standbys), 1)
        standby = standbys[0]

        # an unlinked file that the client holds open; the journal of rank
        # 2 keeps the stray, so the new daemon gets it from the replay
        self._make_dir("s", files=1)
        self._pin("s", 2)
        script = self.mount_a.client_remote.mktemp(data=OPEN_STRAY_READER)
        self.mount_a.run_shell_payload("rm -f stray_ready stray_stop")
        reader = self.mount_a.run_shell_payload(
            f"python3 {script} s/open_file {size} stray_ready stray_stop",
            wait=False, stdout=StringIO())
        self._add_load("stray_stop", reader)
        self.wait_until_true(
            lambda: self.mount_a.run_shell_payload(
                "test -f stray_ready", check_status=False).exitstatus == 0,
            timeout=60, period=1)
        ino = self.mount_a.path_to_ino("s/open_file")
        self.mount_a.run_shell(["rm", "-f", "s/open_file"])
        self.wait_until_equal(
            lambda: self._mds_cache_counter(2, 'num_strays'), expect_val=1,
            timeout=60, reject_fn=lambda x: x > 1)

        # rank 2 keeps only its MDS directory and the stray
        self._pin("s", 0)
        self.wait_until_true(
            lambda: [p for p in self._auth_paths(2)
                     if not p.startswith("~mds")] == [],
            timeout=60, period=1)
        self.assertEqual(self._mds_cache_counter(2, 'num_strays'), 1)
        strays0 = self._mds_cache_counter(0, 'num_strays')

        def restart_stopped():
            # A test that fails can leave the daemons stopped.
            for name in standbys + [name2]:
                if not self.fs.mds_is_running(name):
                    self.fs.mds_restart(name)
        self.addCleanup(restart_stopped)

        # Fail rank 2 with no standby, and drain it: only the next daemon of
        # the rank drains it, and that daemon goes from up:rejoin to
        # up:draining.
        for name in standbys:
            self.fs.mds_stop(name)
            self.fs.mds_fail(name)
        self.fs.mds_stop(name2)
        self.fs.mds_fail(name2)
        self.wait_until_true(lambda: 2 in self._mdsmap()['failed'],
                             timeout=60, period=1)
        self.assertEqual(
            self._drain(2),
            f"rank 2 of file system {self.fs.name} is in the draining set; "
            f"it is failed, and it drains when a standby daemon takes it")
        self._config_set(f"mds.{standby}", "mds_sleep_rank_change",
                         6000000.0)
        self.fs.mds_restart(standby)
        self._wait_drained(2, timeout=600)
        self.fs.mds_restart(name2)

        # the stray is on rank 0 with the caps of the client, and it keeps
        # its data
        self.assertEqual(self._mds_cache_counter(0, 'num_strays'),
                         strays0 + 1)
        self.assertTrue(self.fs.data_objects_present(ino, size))
        self.mount_a.run_shell_payload("touch stray_stop")
        self.wait_until_true(lambda: reader.finished, timeout=120, period=1)
        self.assertEqual(reader.stdout.getvalue().strip(),
                         f"read={size} match=True")
        self.assertFalse(self.mds_cluster.is_addr_blocklisted(
            self.mount_a.get_global_addr()))
        self.mount_a.run_shell_payload("touch s/new")

    def test_beacon_before_drain_commit(self):
        """
        A beacon of the daemon comes after "fs drain" and before the commit
        of up:draining. The monitor keeps up:draining and does not fail the
        daemon.

        The test cannot see when a beacon arrives at the monitor. A long
        paxos_propose_interval keeps the "fs drain" command waiting for its
        commit for about 30 s. The beacon thread of the daemon sends a
        beacon about each mds_beacon_interval, so beacons with the changed
        health (mds_inject_health_dummy) arrive in that window, before the
        commit. The change of the health does not send a beacon at once. If
        the command returned before the change of the health, the test is
        skipped.
        """
        self._setup_ranks(2)
        name1, gid1 = self._rank_name(1), self._rank_gid(1)
        interval = 30
        self._config_set('mon', 'paxos_propose_interval', interval)
        # wait until the monitors use the interval, then make a commit: the
        # next proposal waits for the interval
        time.sleep(5)
        self._config_set('mon', 'mon_warn_on_pool_no_redundancy', False)
        time.sleep(1)
        drain = self.run_ceph_cmd("fs", "drain", self.fs.name, "1",
                                  wait=False, stdout=StringIO(),
                                  stderr=StringIO())
        time.sleep(0.5)
        # the next beacons of the daemon have a different health
        self.addCleanup(self.run_ceph_cmd, "tell", f"mds.{name1}", "config",
                        "set", "mds_inject_health_dummy", "false",
                        check_status=False)
        self.run_ceph_cmd("tell", f"mds.{name1}", "config", "set",
                          "mds_inject_health_dummy", "true")
        committed_before_beacon = drain.finished
        gids = set()
        deadline = time.time() + interval + 15
        while time.time() < deadline:
            gids.add(self._rank_gid(1))
            time.sleep(0.5)
        drain.wait()
        self.config_rm('mon', 'paxos_propose_interval')
        if committed_before_beacon:
            self.skipTest("the drain was committed before the beacon")
        self.assertEqual(gids, {gid1})
        self.assertIn(self._rank_state(1), ("up:draining", None))
        self._wait_drained(1)

    def test_failover_of_other_rank_while_drained(self):
        """
        A failover of another rank, and of rank 0, while a rank is held
        drained: the recovery does not wait for the drained rank.
        """
        self._setup_ranks(3)
        self._make_dir("a", files=10)
        self._make_dir("b", files=10)
        self._pin("b", 1)
        self._drain(2)
        self._wait_drained(2)
        for rank in (1, 0):
            gid = self._rank_gid(rank)
            self.fs.rank_fail(rank=rank)
            self.wait_until_true(
                lambda: self._rank_state(rank) == "up:active" and
                self._rank_gid(rank) != gid, timeout=180, period=1)
            self.assertTrue(self._is_drained(2))
        self.mount_a.run_shell_payload(
            "test $(cat a/f10) = 10 && test $(cat b/f10) = 10 && "
            "touch a/new b/new")

    def test_drain_ends_while_other_rank_recovers(self):
        """
        Rank 2 finishes its drain while rank 1 is in up:reconnect. Rank 1
        has rank 2 in its recovery set, and it waits for each rank of that
        set in its rejoin. Thus the monitor keeps rank 2 in up:draining
        until no rank is in up:resolve, up:reconnect or up:rejoin. The
        repeated down:drained requests of rank 2 make no new epoch for rank
        2. After the recovery, rank 2 is drained.

        A client that does not reconnect holds rank 1 in up:reconnect until
        mds_reconnect_timeout ends. The MDS reads the option at each tick,
        so a lower value releases the rank. Rank 2 owns no subtree and gets
        no I/O, so it can finish its drain while rank 1 recovers.
        """
        self._setup_ranks(3)
        self._make_dir("r1", files=10)
        self._pin("r1", 1)
        # These requests open the session of the client with rank 1. The
        # fsync of each file and of the directory makes them durable before
        # the client stops.
        self.mount_a.run_shell_payload(
            "for i in $(seq 11 20); do echo $i > r1/f$i; done && "
            "sync r1/* r1")
        self.assertEqual(self._auth_paths(2), [], "rank 2 owns a subtree")

        # The client holds a session with rank 1, and it does not reconnect.
        self._config_set('mds', 'mds_reconnect_timeout', 600)
        if isinstance(self.mount_a, FuseMount):
            # stop ceph-fuse with no session close: this does not need a
            # network namespace for the client
            self.mount_a.send_signal('sigkill')
        else:
            self.mount_a.kill()
        self.mount_a.kill_cleanup()

        self.fs.rank_fail(rank=1)
        self._wait_rank_state(1, "up:reconnect", timeout=180)
        name2 = self._rank_name(2)

        def drain_ended():
            if self._is_drained(2):
                return True
            try:
                status = json.loads(self.get_ceph_cmd_stdout(
                    "tell", f"mds.{name2}", "status"))
            except CommandFailedError:
                # the daemon restarts after its rank is drained
                return self._is_drained(2)
            log.info(f"mds.{name2}: state {status['state']} want_state "
                     f"{status['want_state']}")
            return status['want_state'] == "down:drained"
        self._drain(2)
        self.wait_until_true(drain_ended, timeout=120, period=1)

        def rank2(epoch):
            mdsmap = self.fs.status(epoch=epoch).get_fsmap(
                self.fs.id)['mdsmap']
            info = self._rank_info(2, mdsmap)
            return (info and (info['gid'], info['state'], info['state_seq']),
                    2 in mdsmap['drained'])

        # several beacons (mds_beacon_interval) and ticks of rank 2
        first_epoch = self._fsmap_epoch()
        first = rank2(first_epoch)
        time.sleep(20)
        last_epoch = self._fsmap_epoch()
        changes = [(epoch, rank2(epoch))
                   for epoch in range(first_epoch + 1, last_epoch + 1)]
        log.info(f"rank 2 in epoch {first_epoch}: {first}; "
                 f"{len(changes)} later epochs")
        changes = [(epoch, r) for epoch, r in changes if r != first]
        state1 = self._rank_state(1)

        self.config_set('mds', 'mds_reconnect_timeout', 1)
        try:
            self._wait_ranks_active([0, 1], timeout=180)
        except RuntimeError:
            mdsmap = self._mdsmap()
            self.fail(f"ranks 0 and 1 are not active: rank 0 "
                      f"{self._rank_state(0, mdsmap)}, rank 1 "
                      f"{self._rank_state(1, mdsmap)}, drained "
                      f"{mdsmap['drained']}")
        self.assertEqual(state1, "up:reconnect", "rank 1 left up:reconnect")
        held = (first[0] is not None and first[0][1] == "up:draining" and
                not first[1])
        self.assertTrue(held, f"rank 2 is not in up:draining: {first}")
        self.assertEqual(changes, [], "an epoch changed rank 2")

        self._wait_drained(2)
        self._wait_ranks_active([0, 1])
        self.assertNotIn("FS_DEGRADED", self._health_checks())
        self.mount_a.mount_wait()
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 20); do test $(cat r1/f$i) = $i; done && "
            "touch r1/new")

    def test_drain_ends_while_rank0_and_rank1_recover(self):
        """
        Rank 2 finishes its drain while rank 1 is in up:rejoin, and then rank
        0 fails. The monitor keeps rank 2 in up:draining until no rank is in
        up:resolve, up:reconnect or up:rejoin. Thus the daemon of rank 2 takes
        part in the resolve of rank 0 and in the rejoin of ranks 0 and 1, and
        the recovery ends. After the recovery, rank 2 is drained.

        mds_defer_rejoin_send_for_testing on the daemons of ranks 0 and 2
        holds rank 1 in up:rejoin. The test drains rank 2 after rank 1 is in
        up:rejoin: an earlier drain can end before rank 1 recovers. The file
        system is not joinable, so rank 0 stays failed until the test makes
        it joinable again.

        The scenario comes from the test TestDrainDuringRecovery of Xiubo Li.
        """
        option = 'mds_defer_rejoin_send_for_testing'
        self._setup_ranks(3)
        names = [self._rank_name(rank) for rank in (0, 2)]
        for name in names:
            self._config_set(f'mds.{name}', option, True)
        self.assertEqual(self._auth_paths(2), [], "rank 2 owns a subtree")

        self.fs.rank_fail(rank=1)
        self._wait_rank_state(1, "up:rejoin", timeout=180)
        first_epoch = self._fsmap_epoch()
        gid2 = self._rank_gid(2)

        def drain_requested():
            if self._is_drained(2):
                return True
            try:
                status = json.loads(self.get_ceph_cmd_stdout(
                    "tell", f"mds.{names[1]}", "status"))
            except CommandFailedError:
                # the daemon restarts after its rank is drained
                return self._is_drained(2)
            log.info(f"mds.{names[1]}: state {status['state']} want_state "
                     f"{status['want_state']}")
            return status['want_state'] == "down:drained"
        self._drain(2)
        self.wait_until_true(drain_requested, timeout=120, period=1)

        self.fs.set_joinable(False)
        self.fs.rank_fail(rank=0)
        self.wait_until_true(lambda: self._rank_state(0) is None,
                             timeout=60, period=1)

        # several beacons (mds_beacon_interval) and ticks of rank 2
        samples = []
        end = time.time() + 20
        while time.time() < end:
            mdsmap = self._mdsmap()
            samples.append((self._rank_gid(2, mdsmap),
                            self._rank_state(2, mdsmap),
                            2 in mdsmap['drained'],
                            self._rank_state(1, mdsmap)))
            time.sleep(1)
        log.info(f"rank 2 (gid, state, drained, state of rank 1): {samples}")

        for name in names:
            self.config_rm(f'mds.{name}', option)
        self.fs.set_joinable(True)
        try:
            self._wait_ranks_active([0, 1], timeout=180)
        except RuntimeError:
            mdsmap = self._mdsmap()
            self.fail(f"ranks 0 and 1 are not active: rank 0 "
                      f"{self._rank_state(0, mdsmap)}, rank 1 "
                      f"{self._rank_state(1, mdsmap)}, drained "
                      f"{mdsmap['drained']}")
        held = (gid2, "up:draining", False, "up:rejoin")
        self.assertEqual([s for s in samples if s != held], [],
                         "rank 2 left up:draining while rank 1 recovered")
        self._wait_drained(2)

        # Each epoch until rank 2 is drained: rank 2 is drained only when no
        # rank recovers, and rank 0 resolved with the daemon of rank 2.
        recovery = ("up:resolve", "up:reconnect", "up:rejoin")
        resolved_with_rank2 = False
        for epoch in range(first_epoch, self._fsmap_epoch() + 1):
            mdsmap = self.fs.status(epoch=epoch).get_fsmap(
                self.fs.id)['mdsmap']
            states = {rank: self._rank_state(rank, mdsmap)
                      for rank in (0, 1, 2)}
            if 2 in mdsmap['drained']:
                self.assertFalse(
                    [s for s in states.values() if s in recovery],
                    f"rank 2 is drained in epoch {epoch} while a rank "
                    f"recovers: {states}")
                break
            if (states[0] == "up:resolve" and
                    states[2] == "up:draining" and
                    self._rank_gid(2, mdsmap) == gid2):
                resolved_with_rank2 = True
        self.assertTrue(resolved_with_rank2,
                        "no epoch has rank 0 in up:resolve and rank 2 in "
                        "up:draining")

        self.assertEqual(
            self._clear_drain(2),
            f"rank 2 of file system {self.fs.name} is drained and no longer "
            f"held; a standby daemon will start it")
        self.fs.wait_for_daemons(timeout=180)

    def test_export_pin_to_draining_rank(self):
        """
        The rank of an export pin drains: the pinned directory moves to another
        rank. A pin to a rank that drains or is drained does not move
        the directory to that rank. After "fs clear-drain" the pins move the
        directories to the rank again.
        """
        self._setup_ranks(3)
        self._make_dir("p1", files=10)
        self._pin("p1", 2)
        set_id = self._hold_draining(2)

        # Poll: a broken product can move /p2 to rank 2, and the drain can
        # then move it away again between two checks.
        self._make_dir("p2", files=10)
        self._pin("p2", 2, wait=False)
        deadline = time.time() + 15
        while time.time() < deadline:
            self.assertFalse(self._is_auth("/p2", 2),
                             "the draining rank 2 imported /p2")
            self.assertEqual(self._rank_state(2), "up:draining")
            time.sleep(0.5)

        self._release(set_id)
        self._wait_drained(2)
        self._make_dir("p3", files=10)
        self._pin("p3", 2, wait=False)
        self.mount_a.run_shell_payload(
            "test $(cat p1/f10) = 10 && touch p1/new p2/new p3/new")

        self._clear_drain(2)
        self._wait_rank_state(2, "up:active", timeout=60)
        for path in ("/p1", "/p2", "/p3", "/hold"):
            self._wait_auth(path, 2)

    def test_bal_mask_to_draining_rank(self):
        """
        The only rank of a ceph.dir.bal.mask drains: the directory moves to
        another rank and waits there. A mask does not move a directory to a
        rank that drains or is drained. After "fs clear-drain" the masks move
        the directories to the rank again.
        """
        self._setup_ranks(3)
        self._make_dir("m1", files=10)
        self._set_mask("m1", "2")
        self._wait_auth("/m1", 2)
        set_id = self._hold_draining(2)

        # Poll: a broken product can move /m2 to rank 2, and the drain can
        # then move it away again between two checks.
        self._make_dir("m2", files=10)
        self._set_mask("m2", "2")
        deadline = time.time() + 15
        while time.time() < deadline:
            self.assertFalse(self._is_auth("/m2", 2),
                             "the draining rank 2 imported /m2")
            self.assertEqual(self._rank_state(2), "up:draining")
            time.sleep(0.5)

        self._release(set_id)
        self._wait_drained(2)
        self._make_dir("m3", files=10)
        self._set_mask("m3", "2")
        self.mount_a.run_shell_payload(
            "test $(cat m1/f10) = 10 && touch m1/new m2/new m3/new")

        self._clear_drain(2)
        self._wait_rank_state(2, "up:active", timeout=60)
        for path in ("/m1", "/m2", "/m3", "/hold"):
            self._wait_auth(path, 2)

    def test_bal_mask_selects_other_rank(self):
        """
        A directory /m with the ceph.dir.bal.mask "1,2" is on rank 1, and
        rank 1 drains. Rank 1 sends /m directly to rank 2, the other rank of
        the mask: rank 0 does not import it on the way. A control directory
        /n with the mask "1" is also on rank 1: no rank of its mask can take
        it, so it goes to the rank of its parent directory, rank 0, and
        stays there. While rank 1 is drained, a new directory with the mask
        "1,2" on rank 0 goes to rank 2: the mask of an active rank selects
        the lowest rank that can take metadata, not only the lowest rank.
        After "fs clear-drain" /m stays on rank 2, because rank 2 is in the
        mask.
        """
        self._setup_ranks(3)
        self._make_dir("m", files=10)
        self._make_dir("n", files=10)
        self._set_mask("m", "1")
        self._set_mask("n", "1")
        self._wait_auth("/m", 1)
        self._wait_auth("/n", 1)
        # rank 1 is the lowest rank of the new mask: the directory stays
        self._set_mask("m", "1,2")
        # Rank 1 reads the mask from its replica of the inode of /m.
        self._wait_replica_mask("m", 1, "1,2")
        before = self._move_counters((0, 2))
        self._drain(1)
        self._wait_drained(1)
        self._wait_auth("/m", 2)
        self._wait_auth("/n", 0)
        self._check_moves(before, {(0, "imported"): 1, (2, "imported"): 1,
                                   (0, "exported"): 0, (2, "exported"): 0})
        self.mount_a.run_shell_payload(
            "test $(cat m/f10) = 10 && test $(cat n/f10) = 10 && "
            "touch m/new")

        # the mask of rank 0 skips the drained rank 1
        self._make_dir("k", files=10)
        self._set_mask("k", "1,2")
        self._wait_auth("/k", 2)

        self._clear_drain(1)
        self._wait_rank_state(1, "up:active", timeout=60)
        deadline = time.time() + 15
        while time.time() < deadline:
            self.assertTrue(self._is_auth("/m", 2),
                            "/m left rank 2 after the clear of the drain")
            time.sleep(1)

    def test_bal_mask_spreads_subtrees(self):
        """
        Sixteen directories with the ceph.dir.bal.mask "1,2,3" are on rank
        1, and rank 1 drains. Rank 1 selects a rank of the mask by a hash of
        the inode number of each directory: ranks 2 and 3 each get some of
        the directories, and rank 0 imports none of them.
        """
        self._setup_ranks(4)
        dirs = [f"s{i}" for i in range(16)]
        for d in dirs:
            self._make_dir(d, files=2)
            self._set_mask(d, "1")
        for d in dirs:
            self._wait_auth(f"/{d}", 1)
        for d in dirs:
            self._set_mask(d, "1,2,3")
        for d in dirs:
            self._wait_replica_mask(d, 1, "1,2,3")
        imported0 = self._perf_mds(0, "imported")
        self._drain(1)
        self._wait_drained(1)
        ranks = {}
        for d in dirs:
            self.wait_until_true(
                lambda: self._auth_rank(f"/{d}") in (2, 3), timeout=60,
                period=1)
            ranks[d] = self._auth_rank(f"/{d}")
        log.info(f"ranks of the directories: {ranks}")
        self.assertEqual(sorted(set(ranks.values())), [2, 3])
        self.assertEqual(self._perf_mds(0, "imported"), imported0)

    def test_ephemeral_pins_with_drained_rank(self):
        """
        Distributed and random ephemeral pins do not select a draining or
        drained rank. After "fs clear-drain" the rank gets subtrees again.
        """
        self._config_set('mds', 'mds_export_ephemeral_distributed', True)
        self._config_set('mds', 'mds_export_ephemeral_random', True)
        self._config_set('mds', 'mds_export_ephemeral_random_max', 1.0)
        self._setup_ranks(3)
        self.mount_a.run_shell_payload(
            "mkdir -p dist rnd && for i in $(seq 1 30); do "
            "mkdir dist/$i; echo f > dist/$i/f; done")
        self.mount_a.setfattr("dist", "ceph.dir.pin.distributed", "1")
        self._wait_distributed_subtrees(3 * 2, rank="all", path="/dist")

        def auth_ranks():
            """
            Return the auth ranks and the pin targets of the subtrees below
            /dist and /rnd that the up ranks know.
            """
            ranks = set()
            for r in self.fs.get_ranks():
                if r['state'] not in ("up:active", "up:draining"):
                    continue
                for s in self._get_subtrees(rank=r['rank']):
                    if s['dir']['path'].startswith(("/dist", "/rnd/")):
                        ranks.add(s['auth_first'])
                        if s['export_pin_target'] >= 0:
                            ranks.add(s['export_pin_target'])
            log.info(f"ranks of the ephemeral pins: {ranks}")
            return ranks
        self.wait_until_true(lambda: 2 in auth_ranks(), timeout=60, period=2)

        self._drain(2)
        self._wait_drained(2)
        # A random pin applies to the directories that are made after it.
        # With 1.0 each child of /rnd gets a pin to rank 0 or rank 1.
        self.mount_a.setfattr("rnd", "ceph.dir.pin.random", "1.0")
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 30); do mkdir rnd/$i; echo f > rnd/$i/f; done")
        self._wait_random_subtrees(30, rank="all", path="/rnd")
        self.assertNotIn(2, auth_ranks())
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 30); do cat dist/$i/f rnd/$i/f > /dev/null; "
            "done")

        self._clear_drain(2)
        self._wait_rank_state(2, "up:active", timeout=60)
        self.wait_until_true(lambda: 2 in auth_ranks(), timeout=120,
                             period=2)

    def test_balancer_with_drained_rank(self):
        """
        The balancer continues to work while a rank is drained: it waits
        for the load of each rank that has a daemon, not of the drained
        rank, and it moves subtrees between the other ranks.

        The rule that the balancer sends no metadata to a draining or a
        drained rank has no test here: a drained rank has no daemon, and
        while a rank is in up:draining it sends no load report, so the
        balancer moves nothing.
        """
        self._config_set('mds', 'mds_bal_interval', 2)
        self.run_ceph_cmd("fs", "set", self.fs.name, "balance_automate",
                          "true")
        self._setup_ranks(3)
        dirs = [f"bal{i}" for i in range(6)]
        self.mount_a.run_shell_payload(
            f"for d in {' '.join(dirs)}; do mkdir -p $d; "
            f"for i in $(seq 1 50); do touch $d/f$i; done; done")
        self._drain(1)
        self._wait_drained(1)
        mdsmap = self._mdsmap()
        gids = {rank: self._rank_gid(rank, mdsmap) for rank in (0, 2)}

        def balanced():
            paths = self._auth_paths(2)
            log.info(f"subtrees of rank 2: {paths}")
            return any(p.startswith("/bal") for p in paths)
        self.assertFalse(balanced(), "rank 2 has a subtree before the load")
        load = self.mount_a.run_shell_payload(
            f"while ! test -f stop_load && test -d bal0; do "
            f"for d in {' '.join(dirs)}; do "
            f"ls -l $d > /dev/null; touch $d/f$((RANDOM % 50 + 1)); done; "
            f"done", wait=False)
        self._add_load("stop_load", load)
        self.wait_until_true(balanced, timeout=180, period=2)
        self._end_loads()

        mdsmap = self._mdsmap()
        for rank, gid in gids.items():
            self.assertEqual(self._rank_gid(rank, mdsmap), gid,
                             f"the daemon of rank {rank} was replaced")
            self.assertEqual(self._rank_state(rank, mdsmap), "up:active")
        self.assertTrue(self._is_drained(1, mdsmap))

    def test_drain_migrates_strays(self):
        """
        A draining rank moves its strays that it cannot purge to rank 0, and
        then it ends the drain.
        """
        self._setup_ranks(2)
        # a stray that rank 1 cannot purge: a file with a remote link
        self.mount_a.run_shell_payload(
            "mkdir dir_1 dir_2 && touch dir_1/original && "
            "ln dir_1/original dir_2/linkto")
        self._pin("dir_1", 1)
        self._pin("dir_2", 0, wait=False)

        # Empty the cache of rank 1. Else it reintegrates the stray when the
        # unlink ends.
        self.mount_a.umount_wait()
        self.fs.rank_asok(['flush', 'journal'], rank=1)
        self.fs.rank_asok(['cache', 'drop'], rank=1)
        self.mount_a.mount_wait()
        self.mount_a.run_shell(["rm", "-f", "dir_1/original"])
        self.mount_a.umount_wait()

        def strays_created(rank):
            return self.fs.rank_asok(['perf', 'dump', 'mds_cache'], rank=rank)[
                'mds_cache']['strays_created']
        self.wait_until_true(lambda: strays_created(1) >= 1, timeout=60,
                             period=1)
        before = strays_created(0)

        self._drain(1)
        self._wait_drained(1)
        self.assertEqual(strays_created(0), before + 1)
        self.mount_a.mount_wait()
        self.mount_a.run_shell(["stat", "dir_2/linkto"])

    def _open_stray_on_rank1(self, size_mb=0):
        """
        Make a stray on rank 1 that rank 1 cannot purge: a file that a
        client holds open, unlinked in a directory of rank 1. Return the
        background process that holds the file open, and the inode number.
        """
        self._setup_ranks(2)
        self._make_dir("pin", files=1)
        self._pin("pin", 1)
        p = self.mount_a.open_background("pin/open_file")
        if size_mb:
            self.mount_a.write_n_mb("pin/open_file", size_mb)
        ino = self.mount_a.path_to_ino("pin/open_file")
        self.mount_a.run_shell(["rm", "-f", "pin/open_file"])
        self.wait_until_equal(
            lambda: self._mds_cache_counter(1, 'num_strays'), expect_val=1,
            timeout=60, reject_fn=lambda x: x > 1)
        return p, ino

    def test_purge_migrated_stray_after_close(self):
        """
        A client holds an unlinked file of rank 1 open, and rank 1 drains:
        it moves the stray to rank 0. Rank 0 does not purge the stray while
        the client holds the file. When the client closes the file, rank 0
        purges the stray, with no restart of rank 0.
        """
        size_mb = 8
        p, ino = self._open_stray_on_rank1(size_mb=size_mb)
        gid0 = self._rank_gid(0)
        enqueued = self._mds_cache_counter(0, 'strays_enqueued')

        self._drain(1)
        self._wait_drained(1)
        self.wait_until_equal(
            lambda: self._mds_cache_counter(0, 'num_strays'), expect_val=1,
            timeout=60, reject_fn=lambda x: x > 1)
        self.assertEqual(self._mds_cache_counter(0, 'strays_enqueued'),
                         enqueued)
        self.assertTrue(self.fs.data_objects_present(
            ino, size_mb * 1024 * 1024))

        self.mount_a.kill_background(p)
        self.wait_until_equal(
            lambda: self._mds_cache_counter(0, 'num_strays'), expect_val=0,
            timeout=60)
        self.assertGreater(self._mds_cache_counter(0, 'strays_enqueued'),
                           enqueued)
        self.wait_until_true(
            lambda: self.fs.data_objects_absent(ino, size_mb * 1024 * 1024),
            timeout=60)
        self.assertEqual(self._rank_gid(0), gid0)

    def test_drain_migrates_stray_after_error(self):
        """
        A draining rank moves a stray to rank 0 again after rank 0 replied
        to the move with an error, and the drain ends when rank 0 accepts
        the stray.
        """
        p, _ = self._open_stray_on_rank1()
        # Rank 0 refuses each new entry of a dirfrag with ENOSPC, also the
        # rename that moves the stray. Set at runtime only.
        self.fs.rank_asok(['config', 'set', 'mds_bal_fragment_size_max', '0'],
                          rank=0)
        try:
            self._drain(1)
            self.wait_until_true(
                lambda: self._mds_cache_counter(1, 'strays_migrated') >= 1,
                timeout=60, period=1)
            time.sleep(10)
            self.assertEqual(self._rank_state(1), "up:draining")
            self.assertEqual(self._mds_cache_counter(1, 'num_strays'), 1)
        finally:
            self.fs.rank_asok(['config', 'set', 'mds_bal_fragment_size_max',
                               '100000'], rank=0)
        # Rank 1 must move the stray again, or it stays in up:draining.
        self._wait_drained(1, timeout=120)
        self.assertEqual(self._mds_cache_counter(0, 'num_strays'), 1)
        self.mount_a.kill_background(p)

    def _stray_subtrees(self, rank, owner):
        """
        Return the paths of the auth subtrees of `rank` below a stray
        directory of rank `owner`.
        """
        return sorted(s['dir']['path'] for s in self._get_subtrees(
                          rank=rank, path=f"~mds{owner}/stray")
                      if s['auth_first'] == rank)

    def _leave_with_unlinked_dir(self, drain):
        """
        A client holds a removed directory of rank 2 open while rank 0
        drains, and rank 2 leaves: it stops, or it drains if `drain`.
        Rank 2 moves the stray to rank 0 by a rename, and the rename leaves
        the dirfrag of the unlinked directory on rank 2 as an auth subtree
        below a stray directory of rank 0. Rank 2 must send that dirfrag to
        rank 0, although rank 0 drains. Else rank 2 cannot leave until the
        end of the drain of rank 0. When the client closes the directory,
        rank 0 purges the stray.
        """
        self._setup_ranks(3)
        strays0 = self._mds_cache_counter(0, 'num_strays')
        self._make_dir("pin", files=1)
        self._pin("pin", 2)
        p = self.mount_a.open_dir_background("pin/d")
        self.mount_a.run_shell(["rmdir", "pin/d"])
        self.wait_until_equal(
            lambda: self._mds_cache_counter(2, 'num_strays'), expect_val=1,
            timeout=60, reject_fn=lambda x: x > 1)

        self._drain(0)
        self._wait_rank_state(0, "up:draining", timeout=30)
        imported0 = self._perf_mds(0, 'imported')

        def left():
            if drain:
                return self._is_drained(2)
            return 2 in self._mdsmap()['stopped']
        if drain:
            self._drain(2)
            timeout = DRAIN_TIMEOUT
        else:
            self.fs.set_max_mds(2)
            timeout = 120
        try:
            self.wait_until_true(left, timeout=timeout, period=1)
        except RuntimeError:
            subtrees = self.fs.rank_asok(["get", "subtrees"], rank=2)
            log.info("subtrees of rank 2: " + ", ".join(
                f"{s['dir']['path']} auth {s['auth_first']}"
                for s in subtrees))
            log.info(f"auth subtrees of rank 2 below a stray directory of "
                     f"rank 0: {self._stray_subtrees(2, 0)}")
            raise
        self.assertGreater(self._perf_mds(0, 'imported'), imported0,
                           "rank 0 did not import the dirfrag")

        self.mount_a.kill_background(p)
        self.wait_until_equal(
            lambda: self._mds_cache_counter(0, 'num_strays'),
            expect_val=strays0, timeout=60)

    def test_stop_with_unlinked_dir_while_rank0_drains(self):
        self._leave_with_unlinked_dir(drain=False)

    def test_drain_with_unlinked_dir_while_rank0_drains(self):
        self._leave_with_unlinked_dir(drain=True)

    def test_rmdir_while_rank0_drains(self):
        """
        Rank 0 drains and keeps /p, because a quiesce set holds the root
        dirfrag on rank 0 (see _hold_rank0()). The rmdir of p/d, whose
        dirfrag is on rank 2, makes rank 2 a witness: rank 2 keeps the
        dirfrag of the unlinked directory as an auth subtree below a stray
        directory of rank 0. Rank 2 must send the dirfrag to rank 0,
        although rank 0 drains, and rank 0 then purges the stray. After the
        release, the drain of rank 0 ends.
        """
        self._setup_ranks(3)
        strays0 = self._mds_cache_counter(0, 'num_strays')
        # An export pin does not move an empty directory, and an empty
        # dirfrag goes back to the rank of its inode. Remove the file only
        # while rank 0 drains.
        self._make_dir("p/d", files=1)
        self._pin("p/d", 2)
        hold = self._hold_rank0(max_mds=3)
        imported0 = self._perf_mds(0, 'imported')
        self.mount_a.run_shell(["rm", "p/d/f1"])
        self.mount_a.run_shell(["rmdir", "p/d"])
        self.wait_until_true(
            lambda: self._perf_mds(0, 'imported') > imported0,
            timeout=60, period=1)
        self.wait_until_true(lambda: not self._stray_subtrees(2, 0),
                             timeout=60, period=1)
        self.wait_until_equal(
            lambda: self._mds_cache_counter(0, 'num_strays'),
            expect_val=strays0, timeout=60)
        self.assertEqual(self._rank_state(0), "up:draining")
        self.assertEqual(self._root_frags(0), ["0x1"])
        self._release(hold)
        self._wait_rank0_drained()

    def test_drain_ends_soon_after_session_close(self):
        """
        A draining rank ends soon after it closes the sessions of its
        clients: the time from the close of the sessions to the MDSMap that
        shows the rank drained is less than 10 s, while a client writes in
        a directory that leaves the rank. Before, each step of the drain
        after the close waited for the next tick of the rank: about 20 s in
        all.
        """
        self._setup_ranks(3)
        self._make_dir("soon", files=1)
        self._pin("soon", 2)
        name = self._rank_name(2)

        def open_sessions():
            try:
                sessions = self.fs.mds_asok(['session', 'ls'], mds_id=name)
            except CommandFailedError:
                return None
            return len([s for s in sessions
                        if s['state'] in ("open", "opening", "stale")])

        writer = self.mount_a.run_shell_payload(
            "i=0; while ! test -f stop_soon && test -d soon; do "
            "echo $i > soon/f$((i % 20)); i=$((i + 1)); sleep 0.05; done",
            wait=False)
        self._add_load("stop_soon", writer)
        self.wait_until_true(lambda: (open_sessions() or 0) > 0, timeout=30)
        self._drain(2)
        t_close = t_down = None
        deadline = time.time() + DRAIN_TIMEOUT
        t_poll = time.time()
        while time.time() < deadline:
            if self._is_drained(2):
                t_down = time.time()
                # the close came after the last poll of the sessions
                t_close = t_close or t_poll
                break
            t_poll = time.time()
            if t_close is None and open_sessions() == 0:
                t_close = t_poll
            time.sleep(0.2)
        self._end_loads()
        self.assertIsNotNone(t_down, "rank 2 did not drain")
        log.info(f"rank 2 drained {t_down - t_close:.1f}s after the close of "
                 f"the sessions")
        self.assertLess(t_down - t_close, 10)
        writer.wait()

    def test_drain_with_no_writer_gap(self):
        """
        A client that writes in directories of a draining rank does not
        wait for that rank at the end of the drain. The rank closes the
        session of the client, and the client sends its next requests to
        the new auth rank. From the close to 3 s after the rank is drained,
        the longest time with no create is less than 1 s. Before, the
        client opened a new session with the draining rank and waited for
        the next MDSMap: the longest gaps were 1.99 s to 2.67 s. With the
        correction they were 0.05 s to 0.06 s.

        The test finds the time of the close with a tight poll of the
        sessions of the rank. The window starts at the start of the last
        poll that saw a session, or directly before the drain command if
        no poll saw a session. It can start early by the duration of two
        polls, but not late. The test can detect a gap of 1 s or more that
        starts at the close or later. It cannot detect a shorter gap, or a
        wait of the writers before the close: the export of the subtrees
        of the rank can make such a wait. If the two polls take more than
        0.5 s, the window starts at the end of the first poll that saw no
        session, and the test logs a warning. Then the test can miss a gap
        shorter than 1 s plus the duration of the two polls.

        The test runs only with ceph-fuse.
        """
        if not isinstance(self.mount_a, FuseMount):
            self.skipTest("the kernel client has no fix for the wait at the "
                          "end of a drain")
        self._setup_ranks(3)
        dirs = ["gap0", "gap1"]
        for d in dirs:
            self._make_dir(d, files=1)
            self._pin(d, 2)
        name = self._rank_name(2)

        def open_sessions():
            try:
                sessions = self.fs.mds_asok(['session', 'ls'], mds_id=name)
            except CommandFailedError:
                return None
            return len([s for s in sessions
                        if s['state'] in ("open", "opening", "stale")])

        writers = {d: self._start_progress_writer(d) for d in dirs}
        self.wait_until_true(lambda: (open_sessions() or 0) > 0, timeout=30)
        time.sleep(3)
        # Poll only the sessions of rank 2, with no sleep, to find the time
        # of the close. "seen" is the last poll that saw a session (at first
        # the time directly before the drain command) and "zero" the first
        # poll that saw none (or no rank).
        self.assertTrue(open_sessions(), "rank 2 has no session")
        begin = time.time()
        seen = (begin, begin)
        self._drain(2)
        deadline = time.time() + DRAIN_TIMEOUT
        while True:
            self.assertLess(time.time(), deadline,
                            "rank 2 did not close the sessions")
            begin = time.time()
            count = open_sessions()
            end = time.time()
            if not count:
                zero = (begin, end)
                break
            seen = (begin, end)
        while not self._is_drained(2):
            self.assertLess(time.time(), deadline, "rank 2 did not drain")
            time.sleep(0.2)
        t_down = time.time()
        # The close came after the start of the last poll that saw a
        # session, and before the end of the first poll that saw none.
        uncertainty = zero[1] - seen[0]
        log.info(f"close of the sessions: uncertainty {uncertainty:.2f}s "
                 f"(polls of {seen[1] - seen[0]:.2f}s and "
                 f"{zero[1] - zero[0]:.2f}s)")
        if uncertainty <= 0.5:
            t_close = seen[0]
        else:
            # The window can include a wait of the writers before the
            # close: start it after the first poll that saw no session.
            t_close = zero[1]
            log.warning(f"slow polls: the window starts {uncertainty:.2f}s "
                        f"after the start of the last poll that saw a "
                        f"session; the test can miss a gap shorter than "
                        f"{1 + uncertainty:.2f}s")
        time.sleep(3)
        # The writers record the time of the client host. Compare it with
        # the local time in the middle of the call.
        before = time.time()
        client = self._client_time()
        skew = client - (before + time.time()) / 2
        for d, writer in writers.items():
            times = self._stop_progress_writer(d, writer)
            gap = self._longest_gap(times, t_close + skew,
                                    t_down + skew + 3)
            log.info(f"{d}: longest gap {gap:.2f}s after the close of the "
                     f"sessions")
            self.assertLess(gap, 1.0)

    def _drain_with_events_per_segment(self, events):
        """
        Drain rank 2 with mds_log_events_per_segment=`events` and with no
        mds_debug_subtrees, in 2 cycles. The rank is drained within 180 s.
        """
        self._config_set('mds', 'mds_debug_subtrees', 'false')
        self._config_set('mds', 'mds_log_events_per_segment', str(events))
        self._setup_ranks(3)
        for cycle in range(2):
            path = f"seg{cycle}"
            self._make_dir(path, files=1)
            self._pin(path, 2)
            self._make_dir(path, files=20)
            self.mount_a.run_shell_payload(
                f"for i in $(seq 2 2 20); do rm {path}/f$i; done")
            self._drain(2)
            self._wait_drained(2, timeout=180)
            self._clear_drain(2)
            self._wait_ranks_active([0, 1, 2])
        self.mount_a.run_shell_payload(
            "test $(cat seg0/f19) = 19 && test $(cat seg1/f1) = 1")

    def test_drain_with_two_events_per_segment(self):
        """
        The log of a draining rank can end in a minor segment after the
        last subtree map. The rank trims it and ends the drain.
        """
        self._drain_with_events_per_segment(2)

    def test_drain_with_one_event_per_segment(self):
        """
        With mds_log_events_per_segment=1, a segment with only its boundary
        event is not full: the rank trims its log and ends the drain.
        """
        self._drain_with_events_per_segment(1)

    def test_fsync_on_draining_rank(self):
        """
        A rank in up:draining flushes its journal for an fsync of a
        directory, like an active rank. The call does not wait for the next
        tick of the rank.
        """
        self._setup_ranks(2)
        self._make_dir("hold/w")
        self._hold_draining(1)
        script = (
            "import os, time; "
            "fd = os.open('hold/w/new', os.O_CREAT | os.O_WRONLY); "
            "os.close(fd); d = os.open('hold/w', os.O_RDONLY); "
            "t = time.time(); os.fsync(d); print(time.time() - t); "
            "os.close(d)")
        for i in range(3):
            elapsed = float(self.mount_a.get_shell_stdout(
                ["python3", "-c", script.replace("new", f"new{i}")]))
            log.info(f"fsync of the directory took {elapsed:.2f}s")
            self.assertLess(elapsed, 2.0)
        self.assertEqual(self._rank_state(1), "up:draining")

    def test_perf_stats_of_draining_rank(self):
        """
        A rank in up:draining serves its clients: "fs perf stats" keeps the
        metrics of the rank and its clients until the rank is drained.
        """
        self.run_ceph_cmd("mgr", "module", "enable", "stats")
        self.addCleanup(self.run_ceph_cmd, "mgr", "module", "disable",
                        "stats")
        self._setup_ranks(2)
        self._make_dir("hold/w", files=5)
        self._pin("hold", 1)
        client = f"client.{self.mount_a.get_global_id()}"

        def rank1_clients():
            out = json.loads(self.get_ceph_cmd_stdout("fs", "perf", "stats"))
            metrics = out.get('metrics', {})
            log.info(f"perf stats: ranks {sorted(metrics)}, delayed ranks "
                     f"{metrics.get('delayed_ranks')}")
            return list(metrics.get('mds.1', {}))

        # the client must use rank 1 to be in its metrics
        def has_client():
            self.mount_a.run_shell_payload("cat hold/w/f* > /dev/null")
            return client in rank1_clients()
        self.wait_until_true(has_client, timeout=120, period=2)

        self._hold_draining(1)
        deadline = time.time() + 20
        while time.time() < deadline:
            self.mount_a.run_shell_payload("cat hold/w/f* > /dev/null")
            self.assertIn(client, rank1_clients())
            self.assertEqual(self._rank_state(1), "up:draining")
            time.sleep(2)

    def test_evict_client_of_draining_rank(self):
        """
        "fs subvolume evict" works while a rank is in up:draining. The
        client loses its session with that rank.
        """
        self._setup_ranks(2)
        self.run_ceph_cmd("fs", "subvolume", "create", self.fs.name, "sv1",
                          "--mode=777")
        self.run_ceph_cmd("fs", "subvolume", "pin", self.fs.name, "sv1",
                          "export", "1")
        path = self.get_ceph_cmd_stdout("fs", "subvolume", "getpath",
                                        self.fs.name, "sv1").strip()
        self.run_ceph_cmd("fs", "subvolume", "authorize", self.fs.name, "sv1",
                          "guest")
        key = self.get_ceph_cmd_stdout("auth", "get-key",
                                       "client.guest").strip()
        self.mount_a.umount_wait()
        keyring = self.mount_a.client_remote.mktemp(
            data=f"[client.guest]\n    key = {key}\n")
        self.mount_a.client_id = "guest"
        self.mount_a.mount_wait(cephfs_mntpt=path,
                                client_keyring_path=keyring)
        self.mount_a.run_shell_payload(
            "mkdir -p q && for i in $(seq 1 10); do echo $i > q/f$i; done")
        base = path.rsplit('/', 1)[0]

        def pinned():
            return any(path.startswith(p) and p.startswith(base)
                       for p in self._auth_paths(1))
        self.wait_until_true(pinned, timeout=60, period=1)
        guest_id = self.mount_a.get_global_id()
        self.assertIn(guest_id,
                      [s['id'] for s in self._session_list(rank=1)])

        self._quiesce(f"{path}/q", "evict")
        self._drain(1)
        self._wait_rank_state(1, "up:draining")

        start = time.time()
        self.run_ceph_cmd("fs", "subvolume", "evict", self.fs.name, "sv1",
                          "guest", timeout=60)
        log.info(f"evict took {time.time() - start:.1f}s")
        self.assertLess(time.time() - start, 30)
        self.assertEqual(self._rank_state(1), "up:draining")
        self.wait_until_evicted(guest_id, rank=1)
        self._release("evict")
        self._wait_drained(1)
        # the client is blocklisted: unmount it as test_volumes.py does
        self.mount_a.umount_wait()

    def test_two_ranks_drain_with_renames(self):
        """
        Two ranks drain at the same time while clients rename files between
        their directories. The two drains end, and no rename fails. Then a
        lower max_mds that stops rank 3 while rank 1 drains fails with
        EBUSY.
        """
        self._setup_ranks(4)
        self._make_dir("ra", files=40)
        # an export pin moves only a directory with an open dirfrag
        self.mount_a.run_shell_payload("mkdir rb && touch rb/keep")
        self._pin("ra", 1)
        self._pin("rb", 2)
        loops = []
        for n in range(4):
            # tearDown creates the stop file if the test fails
            loops.append(self.mount_a.run_shell_payload(
                f"set -e; for i in $(seq 1 150); do "
                f"test -f stop_mv && exit 1; "
                f"for j in $(seq {n * 10 + 1} {n * 10 + 10}); do "
                f"mv ra/f$j rb/f$j; mv rb/f$j ra/f$j; done; done",
                wait=False))
            self._add_load("stop_mv", loops[-1])
        time.sleep(2)
        self._drain(1)
        self._drain(2)
        self._wait_drained(1)
        self._wait_drained(2)
        for p in loops:
            p.wait()
        self.mount_a.run_shell_payload(
            "test $(ls ra | wc -l) -eq 40 && test $(ls rb | wc -l) -eq 1")

        self._clear_drain(1)
        self._clear_drain(2)
        self._wait_ranks_active([0, 1, 2, 3])
        self._drain(1)
        self.negtest_ceph_cmd(
            args=["fs", "set", self.fs.name, "max_mds", "3",
                  "--yes-i-really-mean-it"],
            retval=errno.EBUSY,
            errmsgs="cannot set max_mds to 3: rank(s) 3 must stop, and "
                    "lower rank(s) 1 drain or are drained")
        self.assertEqual(self._mdsmap()['max_mds'], 4)
        self._wait_drained(1)
        self.assertIn(3, self._mdsmap()['in'])
        self.mount_a.run_shell_payload("test $(cat ra/f40) = 40")

    def test_drain_with_stray_reintegration(self):
        """
        Drain rank 1 while clients make hard links, unlink the primary
        names and rename the remote links in directories of the rank. The
        MDS reintegrates the strays of the unlinked primary names. In each
        cycle the rank is drained, each kept link has its content, no
        operation fails, and no daemon of rank 0 is replaced.

        This is a stress test for two races: a drain waited for ever for a
        stray that a reintegration moved, and rank 0 expired an inode that
        a rename still exported and aborted in MDCache::expire_recursive().
        A run does not hit the races in each cycle.

        Also, rank 0 migrates no stray to rank 1 after it has the MDSMap
        that shows rank 1 in up:draining. Before, rank 0 migrated the strays
        that the drain had sent to it back to rank 1. A drain does not reach
        this state each time. The counter strays_migration_deferred of rank
        0 counts each time that StrayManager::_eval_stray_remote() keeps a
        stray for the draining rank. After three cycles, the test repeats
        the cycle until the counter increased during a drain.
        """
        self._setup_ranks(2)
        gid0 = self._rank_gid(0)
        dirs = [f"x{n}" for n in range(3)]
        for d in dirs:
            # an export pin moves only a directory with entries
            self._make_dir(d, files=1)
        script = self.mount_a.client_remote.mktemp(data=LINK_LOAD)
        cycles = 5
        reached = 0
        for cycle in range(cycles):
            if cycle >= 3 and reached > 0:
                break
            log.info(f"cycle {cycle}")
            for d in dirs:
                self._pin(d, 1)
            self.mount_a.run_shell_payload("rm -f stop_load")
            loads = [self.mount_a.run_shell_payload(
                f"python3 {script} {d} stop_load", wait=False,
                stdout=StringIO()) for d in dirs for _ in range(2)]
            for p in loads:
                self._add_load("stop_load", p)
            time.sleep(5)

            def draining_epoch():
                """
                Return the epoch of the MDSMap of the file system if rank 1
                is in up:draining or drained, else None. "status" of the MDS
                gives this epoch as mdsmap_epoch. The epoch of the FSMap can
                be higher, for example after a change of a standby. Read the
                map one time for the state and the epoch.
                """
                mdsmap = self._mdsmap()
                if (self._rank_state(1, mdsmap) == "up:draining" or
                        self._is_drained(1, mdsmap)):
                    return mdsmap['epoch']
                return None
            epochs = []

            def draining_seen():
                epochs.append(draining_epoch())
                return epochs[-1] is not None
            deferred = self._mds_cache_counter(0, 'strays_migration_deferred')
            self._drain(1)
            self.wait_until_true(draining_seen, timeout=60, period=0.2)
            epoch = epochs[-1]
            # Rank 0 can migrate a stray until it has the MDSMap.
            self.wait_until_true(
                lambda: self.fs.rank_tell(["status"],
                                          rank=0)['mdsmap_epoch']
                >= epoch, timeout=30, period=0.2)
            migrated = self._mds_cache_counter(0, 'strays_migrated')
            self._wait_drained(1)
            after = self._mds_cache_counter(0, 'strays_migrated')
            deferred = (self._mds_cache_counter(0, 'strays_migration_deferred')
                        - deferred)
            if deferred > 0:
                reached += 1
            log.info(f"strays that rank 0 migrated during the drain: "
                     f"{after - migrated}; rank 0 kept a stray for the "
                     f"draining rank {deferred} times")
            self.assertEqual(after, migrated,
                             "rank 0 migrated strays to the draining rank 1")
            self.mount_a.run_shell_payload("touch stop_load")
            for p in loads:
                p.wait()
                out = p.stdout.getvalue().strip()
                log.info(f"load: {out}")
                self.assertRegex(out, r"^ops=[1-9][0-9]* err=0$")
            self.mount_a.run_shell_payload(
                "for f in x*/k.*; do n=${f##*/k.}; "
                "test \"$(cat $f)\" = \"${n%.*} ${n##*.}\" || exit 1; done")
            self._clear_drain(1)
            self._wait_ranks_active([0, 1])
        self.assertEqual(self._rank_gid(0), gid0)
        self.assertGreater(reached, 0,
                           f"no drain of {cycles} made rank 0 keep a stray "
                           f"for the draining rank")

    def test_drain_under_create_load(self):
        """
        Drain rank 1 while a client creates files all the time in the
        directory of its last subtree. Rank 1 exports the subtree while the
        load runs, and it is drained after the load ends.

        The draining rank freezes the subtree for the export. A create gets
        an early reply and keeps its auth pin until its journal write
        commits. With no other log flush, that write starts with the log
        flush of the next tick, so the freeze completes in that tick. The
        scatter nudge of the same tick must not start a change of the
        nestlock of the subtree root inode: Migrator::export_frozen() then
        cannot get its locks and cancels the export. A create of a new file
        makes no stray and needs no peer request, so the test depends on no
        other log flush.
        """
        self._setup_ranks(2)
        # A pin does not export an empty directory.
        self.mount_a.run_shell_payload("mkdir d && : > d/keep")
        self._pin("d", 1)

        def exported(mdsmap, before, now):
            return (self._is_drained(1, mdsmap) or
                    (now is not None and now[0] > before[0]))
        self._drain_under_create_load(1, "d", exported, "export /d")
        self._wait_drained(1)

    def test_reclaim_with_held_drained_rank(self):
        """
        A libcephfs client that reclaims the state of an earlier client
        does not wait for a held drained rank: Client::start_reclaim()
        skips a rank that has no daemon. The test runs the program
        ceph_test_libcephfs_reclaim with the test LibCephFS.ReclaimReset
        while rank 1 is drained and held, with a limit of 120 s.
        """
        self._setup_ranks(2)
        self._drain(1)
        self._wait_drained(1)
        p = self.mount_a.client_remote.run(
            args=["ceph_test_libcephfs_reclaim",
                  "--gtest_filter=LibCephFS.ReclaimReset"],
            timeout=120, stdout=StringIO(), stderr=StringIO(),
            check_status=False)
        log.info(f"ceph_test_libcephfs_reclaim: {p.stdout.getvalue()}")
        self.assertEqual(p.exitstatus, 0, p.stderr.getvalue())
        self.assertTrue(self._is_drained(1))

    def test_lookup_drained_rank_no_up_rank(self):
        """
        That a lookup does not loop when the client chooses a drained rank
        from its replica map and no rank is up. Ranks 1 and 2 drain in
        place of a stop. The test shows the removal of the drained rank
        from the replica map. See check_lookup_with_no_up_rank() in
        test_exports.py.
        """
        self._setup_ranks(3)

        def drain_ranks():
            for rank in (1, 2):
                self._drain(rank)
            for rank in (1, 2):
                self._wait_drained(rank)
        check_lookup_with_no_up_rank(self, self.mount_a, drain_ranks)

    def test_request_to_drained_rank_no_up_rank(self):
        """
        That a request that the client sends to a given rank waits for an
        MDSMap with an up rank when that rank is drained and no rank is
        up, and that the request ends when rank 0 is up again.

        A lookup of ".." in the root of a libcephfs mount sends
        LOOKUPPARENT to a random rank of the "in" set (the use_mds
        argument of Client::make_request()). A drained rank stays in the
        "in" set. When the client chooses a drained rank and no rank is
        up, make_request() waits for a new MDSMap, and the client log
        has "has stopped and no mds is up". Each of the clients does a
        different number of lookups before the test, so that they do not
        all choose the same rank.
        """
        self._setup_ranks(3)
        clients = 6
        remote = self.mount_a.client_remote
        # A test that fails keeps tmp, with the client logs, as evidence.
        # The test removes tmp at its end.
        tmp = remote.mkdtemp()
        script = remote.mktemp(data=LOOKUP_PARENT_SCRIPT)
        self.addCleanup(remote.remove, script)
        procs = []

        def end_procs():
            # A test that fails leaves the lookups waiting: kill them. The
            # "[p]" keeps pkill from a match with the shell that runs it.
            remote.run(args=['pkill', '-KILL', '-f', f"[p]ython3 {script}"],
                       check_status=False)
            self.wait_until_true(lambda: all(p.finished for p in procs),
                                 timeout=60, period=1)
        self.addCleanup(end_procs)
        procs.extend(remote.run(
            args=['python3', script, tmp, str(n)], wait=False,
            stdin=run.PIPE, stdout=StringIO(), stderr=StringIO())
            for n in range(clients))

        def markers(name):
            p = self.mount_a.client_remote.run(
                args=['sh', '-c', f"ls {tmp} | grep -c '^{name}\\.' || true"],
                stdout=StringIO())
            return int(p.stdout.getvalue().strip())
        self.wait_until_true(lambda: markers("ready") == clients, timeout=60)

        for rank in (1, 2):
            self._drain(rank)
        for rank in (1, 2):
            self._wait_drained(rank)
        self.fs.fail()
        self.wait_until_true(lambda: not self.fs.get_mds_map()['up'],
                             timeout=60)
        self.mount_a.client_remote.run(args=['touch', f"{tmp}/go"])

        # The lookups wait for an MDSMap with an up rank.
        time.sleep(5)
        self.assertEqual(markers("done"), 0)
        waits = self.mount_a.client_remote.run(
            args=['sh', '-c', f"cat {tmp}/client.*.log | grep -c "
                  f"'has stopped and no mds is up, waiting for new mdsmap'"
                  f" || true"],
            stdout=StringIO())
        self.assertGreater(int(waits.stdout.getvalue().strip()), 0)

        self.fs.set_joinable(True)
        self.wait_until_true(lambda: markers("done") == clients, timeout=120)
        for p in procs:
            p.wait()
        remote.remove(tmp)


# Make strays that the MDS reintegrates: create a file, make a hard link,
# unlink the primary name. Keep one link of 10 with a rename, and unlink the
# others. Run in a directory until the stop file is there. Stop when the
# directory is gone, or after 20 errors in sequence (for example when the
# mount is gone).
LINK_LOAD = """
import os, sys
d, stop = sys.argv[1], sys.argv[2]
pid = os.getpid()
i = 0
err = 0
errs_in_sequence = 0
while not os.path.exists(stop) and os.path.isdir(d):
    h = "%s/h.%d.%d" % (d, pid, i)
    link = "%s/l.%d.%d" % (d, pid, i)
    try:
        with open(h, "w") as f:
            f.write("%d %d" % (pid, i))
        os.link(h, link)
        os.unlink(h)
        if i % 10 == 0:
            os.rename(link, "%s/k.%d.%d" % (d, pid, i))
        else:
            os.unlink(link)
        errs_in_sequence = 0
    except OSError as e:
        print("error: %s" % e, file=sys.stderr)
        err += 1
        errs_in_sequence += 1
        if errs_in_sequence >= 20:
            break
    i += 1
print("ops=%d err=%d" % (i, err))
"""


# A libcephfs client that looks up ".." in the root of its mount (a
# LOOKUPPARENT request to a random rank of the "in" set). Do the lookup n
# times, then wait for the file "go" and do it again. The client log is
# client.<n>.log in tmp. The client does not check permissions: else the
# lookup first gets the caps of the root from rank 0, and after "fs fail"
# the caps of the root are not valid. Then the GETATTR of the root waits
# for rank 0, and the client sends no LOOKUPPARENT.
LOOKUP_PARENT_SCRIPT = """
import os, sys, time
import cephfs
tmp, n = sys.argv[1], int(sys.argv[2])
fs = cephfs.LibCephFS(conffile='')
fs.conf_set('log_file', os.path.join(tmp, 'client.%d.log' % n))
fs.conf_set('debug_client', '10')
fs.conf_set('client_permissions', 'false')
fs.mount()
for _ in range(n):
    fs.stat('/..')
open(os.path.join(tmp, 'ready.%d' % n), 'w').close()
while not os.path.exists(os.path.join(tmp, 'go')):
    time.sleep(0.1)
fs.stat('/..')
open(os.path.join(tmp, 'done.%d' % n), 'w').close()
fs.shutdown()
"""


class TestDrainStatus(DrainTestCase):
    """
    The health warning FS_WITH_DRAINING_RANK and the status outputs.
    """

    def test_health_warning(self):
        """
        FS_WITH_DRAINING_RANK appears with "fs drain", has one detail line
        for each rank that tells what the rank does, and clears when no rank
        drains or is drained.
        """
        fs = self.fs.name
        self._setup_ranks(3)
        self.assertIsNone(self._drain_check())

        set_id = self._hold_draining(1)
        self._wait_drain_check(("1 MDS rank is draining or drained",
                                [f"fs {fs} rank 1 is draining"]))
        self._release(set_id)
        self._wait_drained(1)
        held = (f"fs {fs} rank 1 is drained and held; run 'ceph fs "
                f"clear-drain {fs} 1' to start it again")
        self._wait_drain_check(("1 MDS rank is draining or drained", [held]))

        # rank 0 keeps its daemon in up:draining when it is drained
        self._drain(0)
        self._wait_rank0_drained()
        name0 = self._rank_name(0)
        self._wait_drain_check((
            "2 MDS ranks are draining or drained",
            [f"fs {fs} rank 0 is drained and its daemon mds.{name0} stays "
             f"up:draining; run 'ceph mds fail {fs}:0' to replace the "
             f"daemon, or 'ceph fs clear-drain {fs} 0' to end the drain",
             held]))
        self._clear_drain(0)
        self._wait_drain_check(("1 MDS rank is draining or drained", [held]))

        # the rank is not held, but no standby daemon starts it
        self.fs.set_joinable(False)
        self._clear_drain(1)
        self._wait_drain_check((
            "1 MDS rank is draining or drained",
            [f"fs {fs} rank 1 is drained; no standby daemon starts it while "
             f"the file system is not joinable"]))
        self.fs.set_joinable(True)
        self._wait_ranks_active([0, 1, 2])
        self._wait_drain_check(None)

    def test_status_of_drained_rank(self):
        """
        "fs status" shows a drained rank one time, with the state
        "drained", and never as failed. Drained rank 0 keeps its daemon: it
        also shows "drained". "mds stat" and "status" count only the
        drained rank with no daemon.
        """
        self._setup_ranks(3)
        self._drain(1)
        self._wait_drained(1)
        self._drain(0)
        self._wait_rank0_drained()

        def rows_of(rank):
            return [r for r in self._fs_status_rows() if r.get('rank') == rank]
        rows = self._fs_status_rows()
        log.info(f"fs status rows: {rows}")
        self.assertEqual([r['state'] for r in rows_of(1)], ["drained"])
        self.assertEqual([r['state'] for r in rows_of(0)], ["drained"])
        self.assertEqual([r['name'] for r in rows_of(0)], [self._rank_name(0)])
        self.assertEqual([r['state'] for r in rows_of(2)], ["active"])
        self.assertNotIn("failed", [r['state'] for r in rows])
        mds_stat = self.get_ceph_cmd_stdout("mds", "stat")
        self.assertIn("1 drained", mds_stat)
        status = self.get_ceph_cmd_stdout("status")
        self.assertIn("(1 drained)", status)

        self._clear_drain(0)
        self._clear_drain(1)
        self._wait_ranks_active([0, 1, 2])
        rows = self._fs_status_rows()
        self.assertEqual(sorted(r['state'] for r in rows
                                if r.get('rank') in (0, 1, 2)), ["active"] * 3)


# Write a file with a known pattern and hold it open. Create the ready file
# when the data is on the OSDs. When the stop file is there, read the data
# again through the open file descriptor and print the result.
OPEN_STRAY_READER = """
import os, sys, time
path, size, ready, stop = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
data = bytes(i % 251 for i in range(size))
fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o644)
done = 0
while done < size:
    done += os.write(fd, data[done:])
os.fsync(fd)
open(ready, "w").close()
while not os.path.exists(stop):
    time.sleep(1)
got = b""
try:
    os.lseek(fd, 0, os.SEEK_SET)
    while len(got) < size:
        chunk = os.read(fd, size - len(got))
        if not chunk:
            break
        got += chunk
    print("read=%d match=%s" % (len(got), got == data))
except OSError as e:
    print("read=%d error=%s" % (len(got), e))
"""


# A writer for the client: create files in a directory until a stop file is
# there, and write the client time of each create to <dir>/progress.
PROGRESS_WRITER = """
import os, sys, time
d = sys.argv[1]
stop = os.path.join(d, "stop")
i = 0
with open(os.path.join(d, "progress"), "a") as progress:
    while not os.path.exists(stop):
        with open(os.path.join(d, "w%d" % i), "w") as f:
            f.write(str(i))
        progress.write("%f\\n" % time.time())
        progress.flush()
        i += 1
        time.sleep(0.05)
"""


class TestDrainRank0(DrainTestCase):
    """
    The drain of rank 0. Rank 0 goes to up:draining with the same daemon,
    and keeps the active role. It splits the root directory into dirfrags
    with at least the bits of a distributed ephemeral pin, and it moves its
    subtrees and the dirfrags of the root to the other ranks. Then the
    monitor adds rank 0 to "drained", and its daemon stays in up:draining.
    After "fs clear-drain" the daemon is up:active, the dirfrags come back,
    and rank 0 merges the root into one dirfrag.
    """

    def _drain_rank0(self):
        """
        Drain rank 0 and wait until each root dirfrag is on another rank
        and rank 0 is drained with the same daemon in up:draining.
        """
        gid0 = self._rank_gid(0)
        self._drain(0)
        self._wait_root_drained()
        self._wait_rank0_drained(gid=gid0)

    def _wait_mds_config(self, key, value, ranks):
        """
        Wait until each rank has the value of the option.
        """
        self.wait_until_true(
            lambda: all(self.fs.rank_asok(['config', 'get', key],
                                          rank=r)[key] == value
                        for r in ranks), timeout=30, period=1)

    def _wait_failover(self, rank, old_gid, timeout=180):
        """
        Wait until a new daemon holds the rank with the active role: rank 0
        in the draining set comes back in up:draining.
        """
        def replaced():
            mdsmap = self._mdsmap()
            return (self._has_active_role(rank, mdsmap) and
                    self._rank_gid(rank, mdsmap) not in (None, old_gid))
        self.wait_until_true(replaced, timeout=timeout, period=1)

    def _check_create_in_root(self, count=64):
        """
        Create files in the root, so that each dirfrag of the root gets
        some, and remove them.
        """
        self.mount_a.run_shell_payload(
            f"for i in $(seq 1 {count}); do touch new$i; done && "
            f"for i in $(seq 1 {count}); do rm new$i; done")

    def test_drain_with_client_io(self):
        """
        Drain rank 0 while a client writes in the root and in a child
        directory. Rank 0 goes from up:active to up:draining with the same
        daemon, and is drained with that daemon. The root is split into
        dirfrags with enough bits for the ranks, and rank 0 is auth for no
        dirfrag of the root and for no other subtree with entries. After
        "fs clear-drain" the same daemon is up:active, and the root is one
        dirfrag on rank 0 again.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._make_dir("sub/deep", files=10)
        gid0 = self._rank_gid(0)
        first_epoch = self._fsmap_epoch()
        # tearDown creates the stop file if the test fails
        writer = self.mount_a.run_shell_payload(
            "set -e; for i in $(seq 1 1000); do test -f stop_io && exit 1; "
            "echo $i > io$i; echo $i > sub/io$i; done; "
            "for i in $(seq 1 1000); do test $(cat io$i) = $i; "
            "test $(cat sub/io$i) = $i; done", wait=False)
        self._add_load("stop_io", writer)
        time.sleep(2)
        self._drain_rank0()
        writer.wait()

        history = self._rank_history(0, first_epoch)
        self.assertEqual([(gid, state) for _, gid, state in history],
                         [(gid0, "up:active"), (gid0, "up:draining")])
        leaves = self._root_leaves()
        log.info(f"leaves of the root: {leaves}")
        self.assertGreater(len(leaves), 1)
        bits = self._dist_bits()
        for leaf in leaves:
            self.assertGreaterEqual(int(leaf.split("/")[1]), bits)
        self._check_rank0_subtrees()
        self._check_root_entries(names)
        self.mount_a.run_shell_payload(
            "test $(ls | grep -c ^io) -eq 1000 && "
            "test $(cat sub/deep/f10) = 10 && test $(cat sub/io1000) = 1000")
        self._check_create_in_root()

        self._clear_drain(0)
        mdsmap = self._mdsmap()
        self.assertEqual(self._rank_state(0, mdsmap), "up:active")
        self.assertEqual(self._rank_gid(0, mdsmap), gid0)
        self.assertEqual(mdsmap['drained'], [])
        self._wait_root_merged()
        self._check_root_entries(names)

    def test_drain_under_create_load_in_root(self):
        """
        Drain rank 0 while a client creates files all the time in the root.
        Rank 0 moves the dirfrags of the root to rank 1 while the load
        runs, and it is drained after the load ends.

        This test covers MDCache::drain_root_rank_pass() under a create
        load. It is not a regression test of
        Locker::defer_nudge_for_export(): it passed in 3 of 3 runs without
        the call of that function. TestDrain.test_drain_under_create_load
        is the regression test. All files stay below mds_bal_split_size,
        so the root splits only for the drain.
        """
        self._setup_ranks(2)
        gid0 = self._rank_gid(0)

        def moved(mdsmap, before, now):
            return self._root_frags(0) == []
        self._drain_under_create_load(0, ".", moved,
                                      "move the dirfrags of /")
        self._wait_root_drained()
        self._wait_rank0_drained(gid=gid0)

    def _check_rank0_active(self, gid):
        """
        Check that the daemon `gid` holds rank 0 in up:active, and that
        rank 0 is in no drain set.
        """
        mdsmap = self._mdsmap()
        self.assertEqual(self._rank_gid(0, mdsmap), gid)
        self.assertEqual(self._rank_state(0, mdsmap), "up:active")
        self.assertNotIn(0, mdsmap['draining'])
        self.assertNotIn(0, mdsmap['drained'])

    def test_clear_drain_before_and_after_end(self):
        """
        "fs clear-drain 0" before the end of the drain and after it. Before
        the end, a quiesce set holds the root dirfrag of /a on rank 0: rank
        0 is in up:draining and not drained. Each "fs clear-drain" moves
        the same daemon from up:draining to up:active in one epoch, and
        rank 0 leaves "draining" and "drained". The replies name the
        daemon. A second "fs clear-drain" changes nothing.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._make_dir("a/q", files=10)
        gid0 = self._rank_gid(0)
        name0 = self._rank_name(0)
        fs = self.fs.name
        first_epoch = self._fsmap_epoch()

        # before the end
        self._quiesce("/a/q", "q")
        self._drain(0)
        self._wait_rank_state(0, "up:draining")
        time.sleep(10)
        self.assertNotIn(0, self._mdsmap()['drained'])
        self.assertEqual(
            self._clear_drain(0),
            f"rank 0 of file system {fs} is no longer draining; daemon "
            f"mds.{name0} goes back to up:active")
        self._check_rank0_active(gid0)
        self._release("q")

        # after the end
        self._drain_rank0()
        self.assertEqual(
            self._clear_drain(0),
            f"rank 0 of file system {fs} is drained and no longer held; "
            f"daemon mds.{name0} goes back to up:active")
        self._check_rank0_active(gid0)
        self.assertEqual(self._clear_drain(0),
                         f"rank 0 of file system {fs} is not draining")
        self._wait_root_merged()
        self._check_root_entries(names)

        # the daemon stayed, and each change was one epoch
        history = self._rank_history(0, first_epoch)
        self.assertEqual([(gid, state) for _, gid, state in history],
                         [(gid0, "up:active"), (gid0, "up:draining")] * 2 +
                         [(gid0, "up:active")])

    def test_drain_again_after_clear_drain(self):
        """
        Drain rank 0, clear the drain, and drain it again. One daemon holds
        rank 0 all the time, in up:active, up:draining, up:active and
        up:draining, and rank 0 is drained at the end of each drain. After
        the second "fs clear-drain" the same daemon is up:active.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        gid0 = self._rank_gid(0)
        first_epoch = self._fsmap_epoch()
        self._drain_rank0()
        self._clear_drain(0)
        # Check the daemon first: if rank 0 failed, the wait for the merge
        # would not end.
        self._check_rank0_active(gid0)
        self._wait_root_merged()
        self._drain_rank0()
        history = self._rank_history(0, first_epoch)
        self.assertEqual([(gid, state) for _, gid, state in history],
                         [(gid0, "up:active"), (gid0, "up:draining")] * 2)
        self._check_rank0_subtrees()
        self._check_root_entries(names)

        self._clear_drain(0)
        self._check_rank0_active(gid0)
        self._wait_root_merged()
        self._check_root_entries(names)

    def test_want_state_of_drained_rank0(self):
        """
        Rank 0 requests down:drained at the end of its drain. When its
        daemon sees rank 0 in "drained", it wants up:draining again: the
        "status" of the daemon gives up:draining for the state and for the
        wanted state. The monitor writes one line in the cluster log for
        the drain, and the later beacons of the daemon do not repeat it.
        For several beacon intervals, no FSMap epoch changes rank 0: the
        daemon, its state, its state_seq and the drain sets of rank 0 stay
        the same. The test does not compare the FSMap epochs: a beacon of
        any other daemon, for example with a new health metric, can make a
        new epoch in that time.
        """
        self._setup_ranks(2)
        self._make_root_entries(count=10)
        name0 = self._rank_name(0)
        watcher = self._watch_cluster_log()
        self._drain_rank0()

        def want_draining():
            status = self.fs.rank_asok(["status"], rank=0)
            log.info(f"state {status['state']} want_state "
                     f"{status['want_state']}")
            return (status['state'] == "up:draining" and
                    status['want_state'] == "up:draining")
        self.wait_until_true(want_draining, timeout=30, period=1)
        def rank0(epoch):
            mdsmap = self.fs.status(epoch=epoch).get_fsmap(
                self.fs.id)['mdsmap']
            info = self._rank_info(0, mdsmap)
            daemon = (info and (info['gid'], info['state'],
                                info['state_seq'], info['incarnation']))
            return (daemon, 0 in mdsmap['drained'], 0 in mdsmap['draining'])

        first_epoch = self._fsmap_epoch()
        first = rank0(first_epoch)
        self.assertEqual(first[1:], (True, True), "rank 0 is not drained")
        # several beacons (mds_beacon_interval)
        time.sleep(20)
        last_epoch = self._fsmap_epoch()
        changes = [(epoch, rank0(epoch))
                   for epoch in range(first_epoch + 1, last_epoch + 1)]
        log.info(f"rank 0 in epoch {first_epoch}: {first}; "
                 f"{len(changes)} later epochs")
        changes = [(epoch, r) for epoch, r in changes if r != first]
        self.assertEqual(changes, [], "an epoch changed drained rank 0")
        self.assertTrue(self._is_rank0_drained())
        line = (f"daemon mds.{name0} finished draining rank 0 in filesystem "
                f"{self.fs.name}: all dirfrags of / are on other ranks; the "
                f"daemon stays up:draining until 'ceph fs clear-drain'")
        lines = [m for m in self._cluster_log_since(watcher)
                 if "finished draining rank 0" in m]
        self.assertEqual(lines, [line])

        self._clear_drain(0)
        self.wait_until_true(
            lambda: self.fs.rank_asok(["status"], rank=0)['want_state'] ==
            "up:active", timeout=30, period=1)

    def test_drain_and_clear_drain_loop(self):
        """
        Drain rank 0 and clear the drain 20 times. Each "fs clear-drain"
        comes soon after the root dirfrags left rank 0, near the time at
        which rank 0 requests down:drained. The monitor ignores a request
        that comes after "fs clear-drain". The daemon of rank 0 is never
        replaced, and after each "fs clear-drain" it is up:active and rank
        0 is in no drain set. The race is not certain in each loop.
        """
        self._setup_ranks(3)
        names = self._make_root_entries(count=10)
        gid0 = self._rank_gid(0)
        first_epoch = self._fsmap_epoch()
        tick = float(self.config_get('mds', 'mds_tick_interval'))
        late = 0
        for i in range(20):
            self._drain(0)
            self.wait_until_true(lambda: self._root_frags(0) == [],
                                 timeout=DRAIN_TIMEOUT, period=0.2)
            time.sleep(random.uniform(0, tick))
            drained = 0 in self._mdsmap()['drained']
            self._clear_drain(0)
            self._check_rank0_active(gid0)
            if not drained:
                late += 1
            self._wait_root_merged()
        log.info(f"{late} of 20 clear-drains came before rank 0 was drained")
        time.sleep(10)
        history = self._rank_history(0, first_epoch)
        self.assertEqual({gid for _, gid, _ in history}, {gid0})
        self.assertNotIn("up:stopping", [state for _, _, state in history])
        self._check_rank0_active(gid0)
        self._check_root_entries(names)

    # Rank 0 in up:draining has the active role: it does the work of
    # up:active. The tests below check the places that test the role.

    def _delay_proposals(self, seconds):
        """
        Make each monitor wait `seconds` before it proposes a change, also
        after a quiet time (paxos_propose_interval 0, paxos_min_wait
        `seconds`). A change then stays in the pending map for that time,
        and a tick of the monitor examines the pending map. A cleanup
        removes the settings.
        """
        quorum = json.loads(self.get_ceph_cmd_stdout(
            "quorum_status", "--format=json"))['quorum_names']
        for mon in quorum:
            for key, value in (("paxos_propose_interval", "0"),
                               ("paxos_min_wait", str(seconds))):
                self.run_ceph_cmd("tell", f"mon.{mon}", "config", "set", key,
                                  value)
                self.addCleanup(self.run_ceph_cmd, "tell", f"mon.{mon}",
                                "config", "unset", key)

    def _mon_prepared(self, prefix):
        """
        True if a monitor has a command with `prefix` in its ops in flight,
        with the event "mdsmap:prepare_command". The monitor holds its lock
        for the "ops" command and for MDSMonitor::prepare_command(), so the
        command is then in the pending map. The command stays in flight
        until its proposal is committed.
        """
        quorum = json.loads(self.get_ceph_cmd_stdout(
            "quorum_status", "--format=json"))['quorum_names']
        for mon in quorum:
            ops = json.loads(self.get_ceph_cmd_stdout(
                "tell", f"mon.{mon}", "ops", "--format=json"))
            for op in ops['ops']:
                if f'"{prefix}"' not in op['description']:
                    continue
                events = [e['event'] for e in
                          op['type_data']['events']]
                log.info(f"mon.{mon}: {op['description']}: {events}")
                if "mdsmap:prepare_command" in events:
                    return True
        return False

    def test_scrub_on_held_rank0(self):
        """
        "scrub start" on rank 0 in up:draining: the command returns 0, and
        the scrub of /h/x ends with no damage. MDSRankDispatcher accepts
        the scrub commands on a rank with the active role.
        """
        hold = self._hold_rank0()
        out = self.fs.run_scrub(["start", "/h/x", "recursive"], rank=0)
        self.assertEqual(out["return_code"], 0, out)
        self.assertTrue(self.fs.wait_until_scrub_complete(
            tag=out["scrub_tag"], rank=0, sleep=2, timeout=120))
        self.assertEqual(self.fs.rank_tell(["damage", "ls"], rank=0), [])
        self.assertEqual(self._rank_state(0), "up:draining")
        self._release(hold)
        self._wait_rank0_drained()

    def test_flush_journal_on_held_rank0(self):
        """
        "flush journal" on rank 0 in up:draining flushes the journal and
        expires each log segment: the count of the expired events (perf
        counter mds_log.evex) grows by the events of the test at least.
        Rank 0 keeps all segments before the command
        (mds_log_max_segments). C_Flush_Journal does nothing on a rank
        that does not have the active role.
        """
        # "config set" of the MDS has priority over the configuration file,
        # which sets mds_log_max_segments.
        self.fs.rank_tell(["config", "set", "mds_log_max_segments",
                           "100000"], rank=0)
        hold = self._hold_rank0()
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 200); do echo $i > h/x/j$i; done")

        def expired():
            return self.fs.rank_asok(['perf', 'dump', 'mds_log'],
                                     rank=0)['mds_log']['evex']
        before = expired()
        out = self.fs.rank_tell(["flush", "journal"], rank=0)
        self.assertEqual(out["return_code"], 0, out)
        self.wait_until_true(lambda: expired() >= before + 200, timeout=30,
                             period=1)
        log.info(f"expired events of rank 0: {before} before the flush, "
                 f"{expired()} after it")
        self.assertEqual(self._rank_state(0), "up:draining")
        self._release(hold)
        self._wait_rank0_drained()

    def test_flush_after_root_split_while_rank0_drains(self):
        """
        Rank 0 in up:draining splits the root, and it then flushes its
        journal (mds_flush_journal_after_root_fragment): the root inode
        object gets the fragment tree of the split. Rank 0 keeps all log
        segments (mds_log_max_segments), so only that flush writes the
        root inode object.
        """
        self.fs.rank_tell(["config", "set", "mds_log_max_segments",
                           "100000"], rank=0)
        self._setup_ranks(3)
        self._make_root_entries()
        root = FragmentedRoot(self.fs, self.mount_a)
        self.assertEqual(root.inode_object_leaves(), ["0/0"])
        self._drain_rank0()
        leaves = sorted(self._root_leaves())
        self.assertGreater(len(leaves), 1)

        def written():
            on_disk = sorted(root.inode_object_leaves())
            log.info(f"root inode object: leaves {on_disk}")
            return on_disk == leaves
        self.wait_until_true(written, timeout=60, period=2)

        self._clear_drain(0)
        self._wait_root_merged()

    def test_split_and_merge_on_held_rank0(self):
        """
        Rank 0 in up:draining fragments a directory that is not on the
        path of a quiesce root: "dirfrag split" of /h/x, a split of /h/x/big
        by size, and a merge of /h/x/big after the removal of its files.
        MDBalancer::queue_split() and queue_merge() ignore the request only
        on a rank that leaves.
        """
        self._config_set('mds', 'mds_bal_split_size', 40)
        self._config_set('mds', 'mds_bal_merge_size', 5)
        hold = self._hold_rank0()

        def counter(name):
            return self._perf_mds(0, name)

        def leaves(path):
            return [f['str'] for f in self.fs.dirfrag_leaves(path, rank=0)]
        splits = counter("dir_split")
        self.fs.rank_tell(["dirfrag", "split", "/h/x", "0/0", "1"], rank=0)
        self.wait_until_true(lambda: counter("dir_split") > splits and
                             len(leaves("/h/x")) == 2, timeout=30, period=1)

        self._make_dir("h/x/big")
        splits = counter("dir_split")
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 100); do touch h/x/big/f$i; done")
        self.wait_until_true(lambda: counter("dir_split") > splits and
                             len(leaves("/h/x/big")) > 1, timeout=60,
                             period=1)
        log.info(f"leaves of /h/x/big: {leaves('/h/x/big')}")

        merges = counter("dir_merge")
        self.mount_a.run_shell_payload("rm -f h/x/big/f*")
        self.wait_until_true(lambda: counter("dir_merge") > merges and
                             leaves("/h/x/big") == ["0/0"], timeout=60,
                             period=1)
        self.assertEqual(self._rank_state(0), "up:draining")
        self._release(hold)
        self._wait_rank0_drained()

    def test_new_mount_on_held_rank0(self):
        """
        A new mount while rank 0 is in up:draining and holds /h: a stat in
        /h/x ends in 30 s. Only rank 0 has the metadata of /h, and rank 0
        has the active role: it accepts the new session and the request.
        The client has a session with rank 0, and rank 0 lists the
        session.
        """
        hold = self._hold_rank0()
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()
        start = time.time()
        p = self.mount_a.run_shell(["stat", "h/x/f1"], wait=False,
                                   check_status=False)
        while not p.finished and time.time() - start < 30:
            time.sleep(0.5)
        self.assertTrue(p.finished, "stat of h/x/f1 did not end in 30s")
        p.wait()
        self.assertEqual(p.exitstatus, 0)
        log.info(f"stat took {time.time() - start:.1f}s")
        ranks = self._client_session_ranks(self.mount_a)
        if ranks is not None:
            self.assertIn(0, ranks)
        client_id = self.mount_a.get_global_id()
        sessions = self.fs.rank_asok(['session', 'ls'], rank=0)
        self.assertIn(client_id, [s['id'] for s in sessions])
        self.assertEqual(self._rank_state(0), "up:draining")
        self._release(hold)
        self._wait_rank0_drained()

    def test_journal_tool_refuses_held_rank0(self):
        """
        cephfs-journal-tool refuses rank 0 in up:draining with EPERM: the
        daemon of rank 0 has the active role and writes the journal.
        """
        hold = self._hold_rank0()
        with self.assertRaises(CommandFailedError) as cm:
            self.fs.journal_tool(["journal", "inspect"], 0, quiet=True)
        # -EPERM is the exit status
        self.assertEqual(cm.exception.exitstatus, 256 - errno.EPERM)
        self._release(hold)
        self._wait_rank0_drained()

    def test_balancer_with_drained_rank0(self):
        """
        The balancer works while rank 0 is drained: rank 0 has the active
        role and starts each balance round (MDBalancer::tick() sends the
        heartbeat), and the other ranks answer it. /bal has the
        ceph.dir.bal.mask "1,2" and is on rank 1. A load on the directories
        below /bal makes rank 1 move some of them to rank 2. Without the
        heartbeat of rank 0 no rank compares its load.
        """
        self._config_set('mds', 'mds_bal_interval', 2)
        self.run_ceph_cmd("fs", "set", self.fs.name, "balance_automate",
                          "true")
        self._setup_ranks(3)
        gid0 = self._rank_gid(0)
        self._drain_rank0()
        dirs = 10
        self.mount_a.run_shell_payload(
            "mkdir -p " + " ".join(f"bal/{i}" for i in range(dirs)))
        self._set_mask("bal", "1,2")
        self._wait_auth("/bal", 1)

        def spread():
            # The balancer uses the recent load: keep the directories busy.
            for i in range(dirs):
                self.mount_a.create_n_files(f"bal/{i}/file", 100, sync=True)
            paths = self._auth_paths(2)
            log.info(f"subtrees of rank 2: {paths}")
            return any(p.startswith("/bal/") for p in paths)
        self.wait_until_true(spread, timeout=180, period=2)
        self.assertTrue(self._is_rank0_drained(gid=gid0))
        self.assertEqual(self._root_frags(0), [])

    def test_failover_of_rank1_while_rank0_drained(self):
        """
        Rank 0 is drained, and rank 1 owns each root dirfrag. A failover of
        rank 1 goes through up:resolve: rank 0 keeps its daemon and its
        metadata, so the new daemon of rank 1 is not alone. After the
        failover each name of the root is there, and rank 0 is drained
        with the same daemon.
        """
        self._setup_ranks(2)
        names = self._make_root_entries()
        gid0 = self._rank_gid(0)
        self._drain_rank0()
        self.assertEqual(len(self._root_frags(1)), len(self._root_leaves()))
        gid1 = self._rank_gid(1)
        first_epoch = self._fsmap_epoch()
        self.fs.rank_fail(rank=1)
        self._wait_failover(1, gid1)
        history = self._rank_history(1, first_epoch)
        self.assertIn("up:resolve", [state for _, _, state in history])
        self.wait_until_true(self._root_owners_ok, timeout=60, period=2)
        self._check_root_entries(names)
        self._check_create_in_root()
        self.assertTrue(self._is_rank0_drained(gid=gid0))

    def test_strays_to_drained_rank0(self):
        """
        Rank 0 is drained. Rank 3 stops and rank 1 drains, each with a
        stray that a client holds open: each rank moves its stray to rank
        0 and leaves. Rank 0 in up:draining has the active role and takes
        the strays (MDCache::shutdown_export_strays()). When the client
        closes the files, rank 0 purges the strays.
        """
        self._setup_ranks(4)
        procs = {}
        for rank in (1, 3):
            self._make_dir(f"s{rank}", files=1)
            self._pin(f"s{rank}", rank)
            procs[rank] = self.mount_a.open_background(f"s{rank}/open")
            self.mount_a.run_shell(["rm", "-f", f"s{rank}/open"])
            self.wait_until_equal(
                lambda: self._mds_cache_counter(rank, 'num_strays'),
                expect_val=1, timeout=60, reject_fn=lambda x: x > 1)
        gid0 = self._rank_gid(0)
        self._drain_rank0()
        strays0 = self._mds_cache_counter(0, 'num_strays')

        self.fs.set_max_mds(3)
        self.wait_until_true(lambda: 3 not in self._mdsmap()['in'],
                             timeout=120, period=1)
        self.assertEqual(self._mds_cache_counter(0, 'num_strays'),
                         strays0 + 1)
        self._drain(1)
        self._wait_drained(1, timeout=120)
        self.assertEqual(self._mds_cache_counter(0, 'num_strays'),
                         strays0 + 2)
        self.assertTrue(self._is_rank0_drained(gid=gid0))

        for p in procs.values():
            self.mount_a.kill_background(p)
        self.wait_until_equal(
            lambda: self._mds_cache_counter(0, 'num_strays'),
            expect_val=strays0, timeout=60)

    def test_reclaim_with_drained_rank0(self):
        """
        A libcephfs client reclaims the sessions of an earlier client while
        rank 0 is drained: Client::start_reclaim() skips only a drained
        rank with no daemon. Rank 0 keeps its daemon, so the reclaim goes
        to rank 0 too. The program ceph_test_libcephfs_reclaim (test
        LibCephFS.ReclaimReset) runs a client that mounts, creates a file
        in the root and exits with its sessions open. A second client
        reclaims them with CEPH_RECLAIM_RESET.

        The first client sends its requests to rank 1. Thus it usually
        has no session on rank 0 that the second client can reclaim. The
        test reads the messenger log of the second client (debug_ms=1).
        The log must show a client_reclaim_reply from rank 0: then the
        client sent its client_reclaim to rank 0. After the program, rank
        0 has no session of the two clients.
        """
        self._setup_ranks(2)
        gid0 = self._rank_gid(0)
        self._drain_rank0()
        remote = self.mount_a.client_remote
        logdir = remote.mkdtemp()
        self.addCleanup(remote.remove, logdir)
        # Each process of the program writes its own log: Ceph expands
        # $pid. Keep the value of CEPH_ARGS that the environment sets.
        ceph_args = ('CEPH_ARGS="$CEPH_ARGS --debug-ms=1 '
                     '--log-to-stderr=false '
                     f'--log-file={logdir}/reclaim.\\$pid.log"')
        p = remote.run(
            args=[run.Raw(ceph_args), "ceph_test_libcephfs_reclaim",
                  "--gtest_filter=LibCephFS.ReclaimReset"],
            timeout=120, stdout=StringIO(), stderr=StringIO(),
            check_status=False)
        log.info(f"ceph_test_libcephfs_reclaim: {p.stdout.getvalue()}")
        self.assertEqual(p.exitstatus, 0, p.stderr.getvalue())

        # The uuid of the program is "simplereclaim:<pid of the second
        # client, in hex>". The first client is a child process.
        logs = {}
        for name in remote.sh(["ls", logdir]).split():
            logs[name] = remote.read_file(
                f"{logdir}/{name}", stdout=StringIO()).splitlines()
        uuids = {line.split("client_reclaim(simplereclaim:")[1].split()[0]
                 for lines in logs.values() for line in lines
                 if "client_reclaim(simplereclaim:" in line}
        log.info(f"client logs {sorted(logs)}, uuids {uuids}")
        self.assertEqual(len(uuids), 1)
        name = f"reclaim.{int(uuids.pop(), 16)}.log"
        self.assertIn(name, logs)
        replies = [line for line in logs[name]
                   if "<== mds.0 " in line and
                   "client_reclaim_reply(" in line]
        log.info(f"client_reclaim_reply from mds.0: {replies}")
        self.assertGreater(len(replies), 0,
                           "the reclaim did not go to drained rank 0")

        sessions = self.fs.rank_asok(['session', 'ls'], rank=0)
        uuids = [s.get('client_metadata', {}).get('uuid', '')
                 for s in sessions]
        log.info(f"sessions of rank 0: uuids {uuids}")
        self.assertEqual([u for u in uuids if u.startswith("simplereclaim:")],
                         [])
        self.assertTrue(self._is_rank0_drained(gid=gid0))

    def test_perf_stats_after_failover_of_drained_rank0(self):
        """
        Rank 0 in up:draining has the active role and collects the metrics
        of the clients. After a failover of drained rank 0, the new daemon
        is in up:draining, the stats module registers its queries with it,
        and "fs perf stats" shows the metrics of rank 0 and of the client.
        """
        self.run_ceph_cmd("mgr", "module", "enable", "stats")
        self.addCleanup(self.run_ceph_cmd, "mgr", "module", "disable",
                        "stats")
        self._setup_ranks(2)
        self._make_root_entries(count=10)
        self._drain_rank0()
        gid0 = self._rank_gid(0)
        self.fs.rank_fail(rank=0)
        self._wait_failover(0, gid0)
        self._wait_rank0_drained(gid=self._rank_gid(0))
        client = f"client.{self.mount_a.get_global_id()}"

        def has_client():
            self.mount_a.run_shell_payload("cat rf1 rd1/f > /dev/null")
            out = json.loads(self.get_ceph_cmd_stdout("fs", "perf", "stats"))
            metrics = out.get('metrics', {})
            clients = out.get('global_metrics', {}).get(self.fs.name, {})
            log.info(f"perf stats: ranks {sorted(metrics)}, delayed ranks "
                     f"{metrics.get('delayed_ranks')}, clients "
                     f"{sorted(clients)}")
            return ('mds.0' in metrics and
                    metrics.get('delayed_ranks') == [] and
                    client in clients)
        self.wait_until_true(has_client, timeout=180, period=5)

    def test_mount_with_drained_rank0_and_failed_rank1(self):
        """
        Rank 0 is drained, and rank 1 is failed with no standby daemon. A
        new mount does not stop at the availability check: rank 0 in
        up:draining has the active role, so the cluster is available
        (MDSMap::is_cluster_available()), and the client opens a session
        with rank 0. Rank 1 has the root dirfrags, so the getattr of the
        root waits for rank 1. When a daemon takes rank 1 again, the mount
        ends, and each name of the root is there.
        """
        self._setup_ranks(2)
        names = self._make_root_entries()
        gid0 = self._rank_gid(0)
        self._drain_rank0()
        standbys = self._standby_names()
        for name in standbys:
            self.fs.mds_stop(name)
            self.fs.mds_fail(name)
        self.wait_until_true(lambda: self._standby_names() == [],
                             timeout=60, period=1)
        self.mount_a.umount_wait()
        self.wait_until_true(lambda: self._session_list(rank=0) == [],
                             timeout=60, period=1)
        # Stop the daemon of rank 1 first: a failed daemon that runs comes
        # back as a standby daemon and takes rank 1 again.
        name1 = self._rank_name(1)
        self.fs.mds_stop(name1)
        self.fs.mds_fail(name1)
        self.wait_until_true(lambda: 1 in self._mdsmap()['failed'],
                             timeout=60, period=1)

        # The mount ends only after rank 1 is back: wait longer than the
        # default 30 s for the FUSE connection.
        config = self.mount_a.client_config
        old_timeout = config.get('mount_timeout')

        def restore_timeout():
            if old_timeout is None:
                config.pop('mount_timeout', None)
            else:
                config['mount_timeout'] = old_timeout
        self.addCleanup(restore_timeout)
        config['mount_timeout'] = 300
        errors = []

        def mount():
            try:
                self.mount_a.mount_wait()
            except Exception as e:
                errors.append(e)
        mounter = threading.Thread(target=mount)
        mounter.start()
        try:
            self.wait_until_true(
                lambda: [x['state'] for x in self._session_list(rank=0)] ==
                ["open"], timeout=30, period=1)
            self.assertTrue(mounter.is_alive())
            self.assertIn(1, self._mdsmap()['failed'])
            self.assertTrue(self._is_rank0_drained(gid=gid0))

            for name in standbys + [name1]:
                self.fs.mds_restart(name)
            mounter.join(timeout=300)
            self.assertFalse(mounter.is_alive())
        finally:
            if mounter.is_alive():
                # A check failed while the mount waits for rank 1. Start
                # the stopped daemons, so that the mount ends, and wait for
                # the thread: it must not run into tearDown().
                for name in standbys + [name1]:
                    if not self.fs.mds_is_running(name):
                        self.fs.mds_restart(name)
                mounter.join(timeout=300)
                if mounter.is_alive():
                    log.error("the mount thread did not end")
        self.assertEqual(errors, [])
        self._wait_ranks_active([0, 1])
        self.mount_a.run_shell(["stat", "."])
        self.wait_until_true(self._root_owners_ok, timeout=60, period=2)
        self._check_root_entries(names)
        self.assertTrue(self._is_rank0_drained(gid=gid0))

    def test_affinity_replaces_draining_rank0(self):
        """
        A standby daemon with mds_join_fs of the file system replaces the
        daemon of rank 0 while rank 0 is drained: the daemon of rank 0 has
        no file system affinity. The daemon of rank 1 has the affinity,
        so only rank 0 can be replaced. The affinity check of the monitor
        handles a daemon with the active role in up:draining: the monitor
        stays up. The new daemon of rank 0 is in up:draining, and rank 0 is
        drained again with it.
        """
        self._setup_ranks(2)
        names = self._make_root_entries()
        self._drain_rank0()
        gid0 = self._rank_gid(0)
        gid1 = self._rank_gid(1)
        self._config_set(f"mds.{self._rank_name(1)}", "mds_join_fs",
                         self.fs.name)
        self.wait_until_true(
            lambda: self._rank_info(1)['join_fscid'] == self.fs.id,
            timeout=60, period=1)
        standby = self._standby_names()[0]
        watcher = self._watch_cluster_log()
        self._config_set(f"mds.{standby}", "mds_join_fs", self.fs.name)
        self._wait_failover(0, gid0)
        self.assertEqual(self._rank_name(0), standby)
        self._wait_rank0_drained(gid=self._rank_gid(0))
        self.assertTrue(self._cluster_log_has(
            watcher, "Dropping low affinity active"))
        self.assertEqual(self._rank_gid(1), gid1)
        quorum = json.loads(self.get_ceph_cmd_stdout(
            "quorum_status", "--format=json"))['quorum_names']
        for mon in quorum:
            self.run_ceph_cmd("tell", f"mon.{mon}", "mon_status",
                              timeoutcmd=60)
        self._check_root_entries(names)
        self._clear_drain(0)
        self._wait_root_merged()

    def test_fs_down_while_rank0_drains_alone(self):
        """
        "fs set down true" while rank 0 is in up:draining and is the only
        rank in "in". Rank 1 in up:creating is a target of "fs drain 0";
        then "mds fail" of its daemon removes the rank. "fs set down true"
        moves rank 0 to up:active and sets max_mds 0 in the pending map.
        The monitors wait 15 s before each proposal, so a tick of the
        monitor examines that pending map. The tick must not stop rank 0
        before up:active is committed: the daemon would see the transition
        from up:draining to up:stopping, which is not valid, and respawn.
        Rank 0 stops with its daemon.
        """
        self._setup_ranks(1)
        gid0 = self._rank_gid(0)
        standbys = self._standby_names()
        self.assertGreaterEqual(len(standbys), 1)
        creator = standbys[0]
        for name in standbys[1:]:
            self.fs.mds_stop(name)
            self.fs.mds_fail(name)
        self.wait_until_true(lambda: self._standby_names() == [creator],
                             timeout=60, period=1)

        # The cleanup kills the stopped daemon only if the test did not
        # kill it: the test restarts the daemon at its end.
        creator_killed = []

        def kill_creator():
            if not creator_killed and self.fs.mds_is_running(creator):
                self.fs.mds_signal(creator, signal.SIGKILL, silent=True)
            creator_killed.append(True)
        self.addCleanup(kill_creator)
        # A stopped daemon does not create rank 1: the rank stays in
        # up:creating.
        self.fs.mds_signal(creator, signal.SIGSTOP)
        self.fs.set_max_mds(2)
        self.wait_until_true(lambda: self._rank_state(1) == "up:creating",
                             timeout=30, period=0.5)
        self._drain(0)
        self._wait_rank_state(0, "up:draining")
        self.fs.mds_fail(creator)
        kill_creator()
        self.wait_until_true(lambda: self._mdsmap()['in'] == [0],
                             timeout=30, period=1)
        mdsmap = self._mdsmap()
        self.assertEqual(self._rank_state(0, mdsmap), "up:draining")
        self.assertIn(0, mdsmap['draining'])

        self.mount_a.umount_wait()
        self.wait_until_true(lambda: self._session_list(rank=0) == [],
                             timeout=60, period=1)
        first_epoch = self._fsmap_epoch()
        self._delay_proposals(15)
        self.fs.set_down(True)
        self.wait_until_true(lambda: self._mdsmap()['in'] == [],
                             timeout=180, period=1)
        history = self._rank_history(0, first_epoch)
        self.assertEqual({gid for _, gid, _ in history if gid is not None},
                         {gid0})
        self.assertEqual([state for _, _, state in history if state],
                         ["up:draining", "up:active", "up:stopping"])
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['failed'], [])
        self.assertEqual(mdsmap['draining'], [])
        # "fs set down false" sets max_mds 2 again: start the daemons that
        # the test stopped.
        for name in standbys:
            self.fs.mds_restart(name)
        self.fs.set_down(False)
        self.fs.wait_for_daemons()
        self.mount_a.mount_wait()

    def test_draining_beacon_after_clear_drain(self):
        """
        "fs clear-drain 0" moves rank 0 to up:active in the pending map.
        The monitors wait 15 s before each proposal. In that time the
        daemon of rank 0, which did not see the new map, sends a beacon
        with up:draining that the monitor examines in prepare_beacon(): the
        test changes mds_join_fs of the daemon. The monitor keeps
        up:active: after the commit, rank 0 is up:active with the same
        daemon and is in no drain set. The join_fscid of the daemon is in
        the same epoch, so the beacon came before the commit.

        The test changes mds_join_fs only after a monitor shows the
        command in its ops in flight with the event
        "mdsmap:prepare_command" (see _mon_prepared()). The monitor
        then has up:active in its pending map, so the beacon comes after
        "fs clear-drain" in the pending map.
        """
        hold = self._hold_rank0()
        gid0 = self._rank_gid(0)
        name0 = self._rank_name(0)
        first_epoch = self._fsmap_epoch()
        self._delay_proposals(15)
        replies = []
        clear = threading.Thread(
            target=lambda: replies.append(self._clear_drain(0)))
        clear.start()
        self.wait_until_true(
            lambda: (self._mon_prepared("fs clear-drain") or
                     not clear.is_alive()), timeout=30, period=0.5)
        self.assertTrue(clear.is_alive(),
                        "fs clear-drain ended before the test saw it in "
                        "the pending map")
        self.fs.mds_asok(['config', 'set', 'mds_join_fs', self.fs.name],
                         mds_id=name0)
        clear.join(timeout=60)
        self.assertFalse(clear.is_alive())
        log.info(f"fs clear-drain: {replies}")
        mdsmap = self._mdsmap()
        info = self._rank_info(0, mdsmap)
        self.assertEqual(info['join_fscid'], self.fs.id,
                         "the beacon came after the commit")
        history = self._rank_history(0, first_epoch)
        self.assertEqual([(gid, state) for _, gid, state in history],
                         [(gid0, "up:draining"), (gid0, "up:active")])
        # several beacons (mds_beacon_interval)
        time.sleep(15)
        self._check_rank0_active(gid0)
        self._release(hold)
        self.assertTrue(self._root_merged())

    def _rank0_imports(self):
        """
        Return the count of the imports of rank 0 (perf counter
        mds.imported).
        """
        return self.fs.rank_asok(['perf', 'dump', 'mds'],
                                 rank=0)['mds']['imported']

    def _root_dentry_auth(self, name):
        """
        Return the rank, 1 or 2, that is auth for the root dirfrag that
        holds the dentry `name`, or None.
        """
        for rank in (1, 2):
            frags = self._root_frags(rank)
            dirs = self.fs.rank_asok(['dump', 'dir', '/', 'true'], rank=rank)
            for d in dirs:
                if d.get('dirfrag') not in frags:
                    continue
                for dn in d.get('dentries', []):
                    if dn['path'].strip("/") == name:
                        return rank
        return None

    def _move_with_pin(self, path):
        """
        Make the directory `path` of the root a subtree of rank 1 or 2 with
        no pin and no mask of its own. Pin it to the rank that is not auth
        for its root dirfrag, and remove the pin: the subtree does not merge
        into a dirfrag of a different rank. Return the rank. Call this while
        rank 0 drains: before the drain, a mask that names only rank 0
        sends the subtree to rank 0.
        """
        parent = self._root_dentry_auth(path)
        self.assertIn(parent, (1, 2), f"no auth rank for the dentry {path}")
        rank = 3 - parent
        self._pin(path, rank)
        self.mount_a.setfattr(path, "ceph.dir.pin", "-1")

        def unpinned():
            for s in self._get_subtrees(rank=rank):
                if s['dir']['path'] == f"/{path}":
                    return s['auth_first'] == rank and s['export_pin'] == -1
            return False
        self.wait_until_true(unpinned, timeout=30, period=1)
        log.info(f"/{path} is a subtree of rank {rank} with no pin, the "
                 f"auth rank of its root dirfrag is {parent}")
        return rank

    def _drain_rank0_with_mask(self, names, path, pin=False):
        """
        Drain rank 0 with a mask that names only rank 0. While rank 0
        drains, the directory `path` of the root must be a subtree of rank 1
        or 2 with entries. With `pin`, make it one with _move_with_pin().
        The rank keeps the subtree, rank 0 imports nothing while it drains,
        and the drain ends. After "fs clear-drain" the root is one dirfrag
        on rank 0 again, and the other ranks own no subtree with entries.
        """
        imports = self._rank0_imports()
        self._drain_rank0()
        if pin:
            rank = self._move_with_pin(path)
        else:
            self.wait_until_true(
                lambda: self._auth_rank(f"/{path}") in (1, 2),
                timeout=30, period=1)
            rank = self._auth_rank(f"/{path}")
        # The mask of the subtree names only rank 0, which drains. The rank
        # keeps the subtree, and rank 0 keeps no subtree with entries.
        deadline = time.time() + 15
        while time.time() < deadline:
            self._check_rank0_subtrees()
            self.assertTrue(self._is_auth(f"/{path}", rank),
                            f"rank {rank} is not auth for /{path}")
            time.sleep(1)
        self.assertEqual(self._rank0_imports(), imports,
                         "rank 0 imported a subtree while it drains")
        self._check_root_entries(names)

        self._clear_drain(0)
        self._wait_root_merged()

        def others_empty():
            for r in (1, 2):
                for p in self._auth_paths(r):
                    if p.startswith("~mds") or p in ("", "/"):
                        continue
                    if self.mount_a.ls(p.lstrip("/")) != []:
                        log.info(f"rank {r} owns {p}")
                        return False
            return True
        self.wait_until_true(others_empty, timeout=60, period=2)
        self._check_root_entries(names)

    def test_drain_with_bal_mask(self):
        """
        Drain rank 0 three times, each time with a mask that names only
        rank 0: a ceph.dir.bal.mask "0" on /m0, a ceph.dir.bal.mask "0" on
        the root, and the file system setting bal_rank_mask 0x1. In each
        case, a rank other than 0 owns a subtree with entries that is not a
        root dirfrag while rank 0 drains. In the first case, this is /m0.
        In the other cases, this is /p, which has no mask of its own: it
        gets the mask of the root or bal_rank_mask. The rank keeps the
        subtree while rank 0 drains, because no rank of its mask can take
        metadata. Rank 0 is drained at the end of each drain, and rank 0
        imports nothing while it drains. The root dirfrags go to the ranks
        of their hash: the masks do not limit them. After "fs clear-drain"
        the subtrees and the root dirfrags come back to rank 0, and the
        root merges.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._make_dir("m0/sub", files=10)
        self._make_dir("p", files=10)

        # a mask on a directory below the root
        self._set_mask("m0", "0")
        self._drain_rank0_with_mask(names, "m0")
        self._set_mask("m0", "-1")

        # a mask on the root
        self._set_mask(".", "0")
        self._drain_rank0_with_mask(names, "p", pin=True)
        self._set_mask(".", "-1")

        # the setting of the file system
        self.fs.set_bal_rank_mask("0x1")
        self._drain_rank0_with_mask(names, "p", pin=True)
        self.fs.set_bal_rank_mask("-1")
        self.mount_a.run_shell_payload(
            "test $(cat m0/sub/f10) = 10 && test $(cat p/f10) = 10")

    def test_drain_with_bal_mask_of_other_rank(self):
        """
        A directory /m with the ceph.dir.bal.mask "0,2" is on rank 0, and
        rank 0 drains. Rank 0 sends /m directly to rank 2, the other rank of
        the mask: rank 1 does not import /m and send it on. After "fs
        clear-drain" /m stays on rank 2, because rank 2 is in the mask.
        """
        self._setup_ranks(3)
        self._make_dir("m", files=10)
        self._set_mask("m", "0,2")
        self._wait_auth("/m", 0)
        exported1 = self._perf_mds(1, "exported")
        self._drain_rank0()
        self._wait_auth("/m", 2)
        self.assertEqual(self._perf_mds(1, "exported"), exported1,
                         "rank 1 exported a subtree while rank 0 drains")
        self.mount_a.run_shell_payload("test $(cat m/f10) = 10")

        self._clear_drain(0)
        self._wait_root_merged()
        self.assertTrue(self._is_auth("/m", 2))

    def _split_before_export(self, failover):
        """
        Go from max_mds 1 to 3 and drain rank 0 at once. Rank 0 never sends
        the root as one dirfrag: each root dirfrag on another rank has at
        least the bits of a distributed ephemeral pin, at each poll. With
        `failover`, fail rank 0 right after the drain command.
        """
        self._setup_ranks(1)
        names = self._make_root_entries()
        self.fs.set_max_mds(3)
        start = time.time()
        while True:
            p = self.run_ceph_cmd("fs", "drain", self.fs.name, "0",
                                  check_status=False, stderr=StringIO())
            if p.exitstatus == 0:
                break
            self.assertEqual(p.exitstatus, errno.EINVAL,
                             p.stderr.getvalue())
            self.assertLess(time.time() - start, 60)
            time.sleep(0.2)
        if failover:
            gid0 = self._rank_gid(0)
            self.fs.rank_fail(rank=0)
            self._wait_failover(0, gid0)
        # the bits for max_mds 3
        bits = self._dist_bits()
        self.assertEqual(bits, 3)

        def check():
            for rank in (1, 2):
                if self._rank_state(rank) != "up:active":
                    continue
                try:
                    frags = self._root_frags(rank)
                except (RuntimeError, CommandFailedError):
                    continue
                for df in frags:
                    self.assertGreaterEqual(
                        self._dirfrag_bits(df), bits,
                        f"rank {rank} has the root dirfrag {df}")
            return self._is_rank0_drained()
        self.wait_until_true(check, timeout=DRAIN_TIMEOUT, period=0.5)
        self._wait_root_drained()
        for leaf in self._root_leaves():
            self.assertGreaterEqual(int(leaf.split("/")[1]), bits)
        self._check_root_entries(names)

        self._clear_drain(0)
        self._wait_root_merged()

    def test_split_before_export(self):
        self._split_before_export(failover=False)

    def test_split_before_export_with_failover(self):
        self._split_before_export(failover=True)

    def _drained_history(self, first_epoch):
        """
        Return the list of (FSMap epoch, gid, state, drained) of rank 0,
        from first_epoch to the current epoch, with one entry for each
        change. `drained` is True if rank 0 is in "drained".
        """
        history = []
        for epoch in range(first_epoch, self._fsmap_epoch() + 1):
            mdsmap = self.fs.status(epoch=epoch).get_fsmap(
                self.fs.id)['mdsmap']
            entry = (self._rank_gid(0, mdsmap), self._rank_state(0, mdsmap),
                     0 in mdsmap['drained'])
            if not history or history[-1][1:] != entry:
                history.append((epoch,) + entry)
        log.info(f"history of rank 0 and the drained set: {history}")
        return history

    def test_failover_of_rank0_while_drained(self):
        """
        Fail rank 0 while it is drained. Rank 0 leaves "drained" in the
        epoch in which its daemon leaves, and it is never in "drained"
        without a daemon in up:draining. A writer in a child directory
        continues while rank 0 recovers. The new daemon comes back in
        up:draining, never in up:active, and rank 0 is drained again with
        that daemon. The root dirfrags stay on the other ranks. After "fs
        clear-drain" the root is one dirfrag on rank 0.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._drain_rank0()
        owners = self._root_owners()

        writer = self._start_progress_writer("w")
        time.sleep(3)
        gid0 = self._rank_gid(0)
        first_epoch = self._fsmap_epoch()
        t_fail = self._client_time()
        self.fs.rank_fail(rank=0)

        # End the window at the first state after up:replay that a poll
        # sees: creates after that time do not count.
        def replayed():
            info = self._rank_info(0)
            return (info is not None and info['gid'] != gid0 and
                    info['state'] != "up:replay")
        self.wait_until_true(replayed, timeout=180, period=0.2)
        t_replayed = self._client_time()
        self._wait_failover(0, gid0)
        gid_new = self._rank_gid(0)
        self._wait_rank0_drained(gid=gid_new)
        time.sleep(2)
        times = self._stop_progress_writer("w", writer)

        history = self._drained_history(first_epoch)
        self.assertEqual(history[0][1:], (gid0, "up:draining", True))
        self.assertEqual(history[-1][1:], (gid_new, "up:draining", True))
        for _, gid, state, drained in history:
            self.assertIn(gid, (gid0, gid_new, None), history)
            if drained:
                self.assertEqual(state, "up:draining", history)
            if gid == gid_new:
                self.assertNotEqual(state, "up:active", history)
        # rank 0 left the drained set with the old daemon, and the new
        # daemon was not drained at once
        first_new = [h for h in history if h[1] == gid_new][0]
        self.assertFalse(first_new[3], history)

        # Count the creates while rank 0 failed and replayed its journal.
        # Leave a margin of 1 s after the failure.
        window = (t_fail + 1, t_replayed)
        during = [t for t in times if window[0] < t < window[1]]
        log.info(f"rank 0 failed and replayed for {t_replayed - t_fail:.1f}s;"
                 f" {len(during)} creates in the window {window}")
        if window[1] - window[0] >= 2:
            self.assertGreater(len(during), 0)

        self.assertEqual(self._root_owners(), owners)
        self._check_rank0_subtrees()
        self._check_root_entries(names)
        self._check_create_in_root()

        self._clear_drain(0)
        self._wait_root_merged()
        self._check_root_entries(names)

    def _check_after_failover(self, names, ranks):
        self._wait_ranks_active(ranks)
        self.wait_until_true(self._root_owners_ok, timeout=60, period=2)
        self._check_root_entries(names)
        self._check_create_in_root()

    def test_failover_of_ranks_with_root_dirfrags(self):
        """
        Fail a rank that owns root dirfrags, then rank 0 while the other
        ranks own the root dirfrags, then the two together. After each
        failover each name of the root is there, a create in each root
        dirfrag works, and each root dirfrag has one auth rank.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._drain_rank0()
        self.assertNotEqual(self._root_frags(1), [])
        for ranks in ((1,), (0,), (0, 1)):
            log.info(f"fail the ranks {ranks}")
            gids = {r: self._rank_gid(r) for r in ranks}
            for r in ranks:
                self.fs.rank_fail(rank=r)
            for r in ranks:
                self._wait_failover(r, gids[r])
            self._check_after_failover(names, [0, 1, 2])
            self.assertEqual(self._root_frags(0), [])

    def _failover_without_dentries(self, flush):
        """
        Regression test for an abort in MDCache::trim_non_auth(): a rank
        that owns root dirfrags, and that has no dentry in its cache at the
        start of rejoin, closed its own root dirfrags. The new daemon
        aborted in rejoin, and each next daemon aborted at the same point.
        The journal of the rank has no dentry when the root is empty, or
        after "flush journal".
        """
        self._setup_ranks(3)
        if flush:
            self._make_root_entries()
        self._drain_rank0()
        frags1 = self._root_frags(1)
        self.assertNotEqual(frags1, [])
        self.mount_a.umount_wait()
        if flush:
            self.fs.rank_asok(["flush", "journal"], rank=1)
        gid1 = self._rank_gid(1)
        first_epoch = self._fsmap_epoch()
        self.fs.rank_fail(rank=1)
        self._wait_failover(1, gid1)
        # the new daemon stays active
        time.sleep(10)
        history = self._rank_history(1, first_epoch)
        new_gids = {gid for _, gid, _ in history
                    if gid is not None and gid != gid1}
        self.assertEqual(len(new_gids), 1, f"daemons of rank 1: {history}")
        self.assertEqual(self._rank_state(1), "up:active")
        self.assertEqual(self._root_frags(1), frags1)
        self.assertTrue(self._root_owners_ok())
        self.mount_a.mount_wait()
        self._check_create_in_root()

    def test_failover_with_empty_root(self):
        self._failover_without_dentries(flush=False)

    def test_failover_after_flush_journal(self):
        self._failover_without_dentries(flush=True)

    def test_failover_with_standby_replay(self):
        """
        The standby-replay daemon of a rank that owns root dirfrags takes
        over the rank. The rank becomes active and keeps its root dirfrags.
        """
        self._setup_ranks(2)
        names = self._make_root_entries()
        self._drain_rank0()
        frags1 = self._root_frags(1)
        self.assertEqual(len(frags1), len(self._root_leaves()))
        self.fs.set_allow_standby_replay(True)
        self.wait_until_true(lambda: self.fs.get_replay(rank=1) is not None,
                             timeout=60, period=1)
        replay = self.fs.get_replay(rank=1)
        # let the standby-replay daemon read the journal
        time.sleep(5)
        gid1 = self._rank_gid(1)
        self.fs.rank_fail(rank=1)
        self._wait_failover(1, gid1)
        self.assertEqual(self._rank_gid(1), replay['gid'])
        self.assertEqual(self._root_frags(1), frags1)
        self._check_after_failover(names, [0, 1])
        self.assertEqual(self._root_frags(0), [])

    def test_failover_of_drained_rank0_with_standby_replay(self):
        """
        The standby-replay daemon of rank 0 follows the drain of rank 0 and
        takes rank 0 after the drain. The rank comes back in up:draining
        with that daemon, rank 0 is drained again with that daemon, and the
        root dirfrags stay on the other ranks. After "fs clear-drain" the
        root is one dirfrag on rank 0.
        """
        self._setup_ranks(2)
        self.fs.set_allow_standby_replay(True)
        self.wait_until_true(lambda: self.fs.get_replay(rank=0) is not None,
                             timeout=60, period=1)
        replay = self.fs.get_replay(rank=0)
        names = self._make_root_entries()
        self._drain_rank0()
        owners = self._root_owners()
        # let the standby-replay daemon read the journal
        time.sleep(5)
        gid0 = self._rank_gid(0)
        self.fs.rank_fail(rank=0)
        self._wait_failover(0, gid0)
        self.assertEqual(self._rank_gid(0), replay['gid'])
        self._wait_rank0_drained(gid=replay['gid'])
        self.wait_until_true(self._root_owners_ok, timeout=60, period=2)
        self.assertEqual(self._root_owners(), owners)
        self._check_rank0_subtrees()
        self._check_root_entries(names)
        self._check_create_in_root()

        self._clear_drain(0)
        self._wait_root_merged()
        self._check_root_entries(names)

    def test_drain_sequence_for_one_rank(self):
        """
        The procedure for a file system with one rank: max_mds 2, drain
        rank 0, fail rank 0, clear the drain, max_mds 1. A lower max_mds
        before "fs clear-drain" fails with EBUSY: rank 0 drains, and no
        other rank below the new max_mds can take its metadata. At the
        end rank 1 is stopped, the root is one dirfrag on rank 0, and the
        root has its entries.
        """
        names = self._make_root_entries()
        self._setup_ranks(2)
        self._drain_rank0()
        gid0 = self._rank_gid(0)
        self.fs.rank_fail(rank=0)
        self._wait_failover(0, gid0)
        self._wait_root_drained()

        self.negtest_ceph_cmd(
            args=["fs", "set", self.fs.name, "max_mds", "1",
                  "--yes-i-really-mean-it"],
            retval=errno.EBUSY,
            errmsgs="cannot set max_mds to 1: rank(s) 0 drain or are "
                    "drained, and no rank below 1 can take metadata")
        self.assertEqual(self._mdsmap()['max_mds'], 2)

        self._clear_drain(0)
        self._wait_root_merged()
        self.fs.set_max_mds(1)
        self.wait_until_true(lambda: self._mdsmap()['in'] == [0],
                             timeout=DRAIN_TIMEOUT, period=1)
        self._wait_ranks_active([0])
        self.assertTrue(self._root_merged())
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['draining'], [])
        self.assertEqual(mdsmap['drained'], [])
        self._check_root_entries(names)
        self._check_create_in_root()

    def test_failover_in_middle_of_drain(self):
        """
        Fail rank 0 in the middle of the drain, when it split the root and
        still owns root dirfrags: the new daemon of rank 0 ends the drain.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        gid0 = self._rank_gid(0)
        self._drain(0)
        frags = []

        def split():
            frags[:] = self._root_frags(0)
            return frags != ["0x1"]
        self.wait_until_true(split, timeout=120, period=0.2)
        self.assertNotEqual(frags, [], "the drain ended before the failover")
        self.fs.rank_fail(rank=0)
        self._wait_failover(0, gid0)
        self._wait_root_drained()
        self._wait_rank0_drained(gid=self._rank_gid(0))
        self._check_rank0_subtrees()
        self._check_root_entries(names)
        self._clear_drain(0)
        self._wait_root_merged()

    def test_clear_drain_during_quiesce(self):
        """
        "fs clear-drain" while a quiesce set holds a directory of the root:
        the other root dirfrags come back to rank 0, but the root dirfrag on
        the path of the quiesce root stays on its rank, and the root is not
        merged. A writer in another directory of the root continues while
        the dirfrags come back: it has no gap of 30 s or more, and it makes
        creates in the last 5 s before the release. After the release the
        root is one dirfrag on rank 0.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._drain_rank0()
        writer = self._start_progress_writer("cw")
        time.sleep(3)
        self._quiesce("/rd1", "clear")
        t_clear = self._client_time()
        self._clear_drain(0)

        # Only a clear-drain with effect gives this state.
        def others_back():
            frags = self._root_frags(1) + self._root_frags(2)
            log.info(f"root dirfrags on ranks 1 and 2: {frags}")
            return len(frags) == 1
        self.wait_until_true(others_back, timeout=120, period=2)
        time.sleep(10)
        self.assertGreater(len(self._root_leaves()), 1)
        self.assertEqual(len(self._root_frags(1) + self._root_frags(2)), 1)
        self.assertTrue(self._root_owners_ok())
        self.mount_a.run_shell_payload("ls > /dev/null && touch rf1")
        t_rel = self._client_time()
        times = self._stop_progress_writer("cw", writer)
        gap = self._longest_gap(times, t_clear, t_rel)
        log.info(f"writer in cw: longest gap {gap:.1f}s after clear-drain")
        self.assertLess(gap, 30)
        # The window can be shorter than 30 s: the writer must also make
        # creates at its end.
        self.assertNotEqual([t for t in times if t_rel - 5 < t < t_rel], [],
                            "the writer in cw waited")
        self._release("clear")
        self._wait_root_merged()
        self._check_root_entries(names)

    def test_no_merge_of_large_root(self):
        """
        After "fs clear-drain" the root dirfrags come back to rank 0. A root
        with mds_bal_split_size entries or more stays split.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._drain_rank0()
        leaves = self._root_leaves()
        # 80 entries: no merge, and no split by size
        self._config_set('mds', 'mds_bal_split_size', 60)
        self._config_set('mds', 'mds_bal_merge_size', 0)
        self._clear_drain(0)
        self.wait_until_true(
            lambda: len(self._root_frags(0)) == len(leaves) and
            self._root_owners_ok(), timeout=120, period=2)
        time.sleep(15)
        self.assertEqual(self._root_leaves(), leaves)
        self.assertEqual(len(self._root_frags(0)), len(leaves))
        self._check_root_entries(names)

    def test_large_root_stays_split_with_fragment_root_off(self):
        """
        With mds_bal_fragment_root false, the drain of rank 0 still splits
        the root and moves its dirfrags. After "fs clear-drain" the root
        dirfrags come back to rank 0. A root with mds_bal_split_size
        entries or more stays split: rank 0 does not merge it, and the
        balancer does not merge it.
        """
        self._setup_ranks(3)
        self._config_set('mds', 'mds_bal_fragment_root', False)
        # 80 entries: rank 0 does not merge the root after the drain
        self._config_set('mds', 'mds_bal_split_size', 60)
        self._wait_mds_config('mds_bal_fragment_root', 'false', (0, 1, 2))
        names = self._make_root_entries()
        self._drain_rank0()
        leaves = self._root_leaves()
        self.assertGreater(len(leaves), 1)
        self._clear_drain(0)
        self.wait_until_true(
            lambda: len(self._root_frags(0)) == len(leaves) and
            self._root_owners_ok(), timeout=120, period=2)
        time.sleep(15)
        self.assertEqual(self._root_leaves(), leaves)
        self.assertEqual(len(self._root_frags(0)), len(leaves))
        self._check_root_entries(names)

    def test_drain_rank0_and_rank1(self):
        """
        Rank 1 drains while rank 0 is drained and rank 1 owns root
        dirfrags: rank 1 sends its root dirfrags to rank 2 and is drained.
        Rank 0 stays drained with its daemon in up:draining. After "fs
        clear-drain" of the two ranks, rank 1 gets root dirfrags again, and
        then the root is one dirfrag on rank 0.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._drain_rank0()
        self.assertNotEqual(self._root_frags(1), [])
        self._drain(1)
        self._wait_drained(1)
        self.wait_until_true(
            lambda: self._root_frags(0) == [] and
            self._root_owners_ok(ranks=[0, 2]), timeout=60, period=2)
        self.assertTrue(self._is_rank0_drained())
        self._check_rank0_subtrees()
        self._check_root_entries(names)
        self._check_create_in_root()

        self._clear_drain(1)
        self._wait_ranks_active([0, 1, 2])
        self.wait_until_true(lambda: self._root_frags(1) != [] and
                             self._root_drained(), timeout=120, period=2)
        self._clear_drain(0)
        self._wait_root_merged()
        self._check_root_entries(names)

    def test_max_mds_changes_during_drain(self):
        """
        While rank 0 drains: max_mds 3 to 2 stops rank 2, which owns root
        dirfrags; the dirfrags go to rank 1, not to rank 0. max_mds 2 to 3
        starts rank 2, which gets root dirfrags again, each with the bits
        for 3 ranks.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._drain_rank0()
        self.assertNotEqual(self._root_frags(2), [])
        self.fs.set_max_mds(2)
        self.wait_until_true(lambda: 2 not in self._mdsmap()['in'],
                             timeout=DRAIN_TIMEOUT, period=1)
        self.wait_until_true(
            lambda: self._root_frags(0) == [] and
            self._root_owners_ok(ranks=[0, 1]), timeout=60, period=2)
        self._check_root_entries(names)

        self.fs.set_max_mds(3)
        self._wait_ranks_active([0, 1, 2])
        self.wait_until_true(lambda: self._root_frags(2) != [] and
                             self._root_drained(), timeout=120, period=2)
        for leaf in self._root_leaves():
            self.assertGreaterEqual(int(leaf.split("/")[1]), 3)
        self._check_root_entries(names)
        self._check_create_in_root()

    def test_drain_while_max_mds_grows(self):
        """
        Rank 0 is drained. Rank 1 drains while max_mds goes from 4 to 5:
        the root dirfrags of rank 1 have too few bits for 5 ranks. Rank 1
        sends them to another rank, which splits them, and rank 1 is
        drained.
        """
        self._setup_ranks(4)
        names = self._make_root_entries()
        self._drain_rank0()
        self.assertNotEqual(self._root_frags(1), [])
        self._drain(1)
        self.fs.set_max_mds(5)
        self._wait_drained(1)
        self._wait_ranks_active([0, 2, 3, 4])
        self.assertEqual(self._dist_bits(), 4)

        def done():
            if self._root_frags(0) != [] or \
               not self._root_owners_ok(ranks=[0, 2, 3, 4]):
                return False
            return all(int(leaf.split("/")[1]) >= 4
                       for leaf in self._root_leaves())
        self.wait_until_true(done, timeout=180, period=2)
        self._check_root_entries(names)

    def test_drain_with_max_mds_above_ranks(self):
        """
        max_mds is 3, but no daemon can take rank 2. Rank 0 sends the root
        dirfrags of rank 2 to rank 1 and is drained. When a daemon takes
        rank 2, rank 1 sends it the root dirfrags of its hash.
        """
        self._setup_ranks(2)
        names = self._make_root_entries()
        # MDSS_REQUIRED is a minimum: a run can have more standby daemons
        standbys = self._standby_names()
        self.assertGreaterEqual(len(standbys), 2)
        for name in standbys:
            self.fs.mds_stop(name)
            self.fs.mds_fail(name)
        self.wait_until_true(lambda: self._standby_names() == [],
                             timeout=60, period=1)
        self.fs.set_max_mds(3)
        self._drain_rank0()
        self.assertTrue(self._root_owners_ok(ranks=[0, 1]))
        self.assertIsNone(self._rank_state(2))
        self._check_root_entries(names)

        self.fs.mds_restart(standbys[0])
        self._wait_ranks_active([0, 1, 2])
        self.wait_until_true(lambda: self._root_frags(2) != [] and
                             self._root_drained(), timeout=120, period=2)
        self.fs.mds_restart(standbys[1])
        self._check_root_entries(names)

    def _leave_with_root_dirfrags(self, drain):
        """
        Rank 2 owns root dirfrags while rank 0 does not drain: a quiesce set
        of each directory of the root holds the root dirfrags on their
        ranks after "fs clear-drain" of rank 0. Then rank 2 stops (or
        drains). It leaves after the release, and the root is one dirfrag
        on rank 0 again.
        """
        self._setup_ranks(3)
        names = self._make_root_entries(count=80)
        self._drain_rank0()
        paths = [f"/rd{i}" for i in range(1, 81)]
        self._quiesce_set_ids.append("all")
        status, out = self._quiesce_db(
            *paths, "--set-id", "all", "--timeout", "300",
            "--expiration", "3600", "--await")
        self.assertEqual(status, 0, f"quiesce: {out}")
        self._clear_drain(0)
        time.sleep(10)
        self.assertNotEqual(self._root_frags(2), [])
        self.assertEqual(self._mdsmap()['draining'], [])
        if drain:
            self._drain(2)
            self._wait_rank_state(2, "up:draining")
        else:
            self.fs.set_max_mds(2)
            self._wait_rank_state(2, "up:stopping")
        time.sleep(5)
        self.assertNotEqual(self._root_frags(2), [])
        self._release("all")
        if drain:
            self._wait_drained(2)
        else:
            self.wait_until_true(lambda: 2 not in self._mdsmap()['in'],
                                 timeout=DRAIN_TIMEOUT, period=1)
        self._wait_root_merged()
        self._check_root_entries(names)

    def test_stop_rank_with_root_dirfrags(self):
        self._leave_with_root_dirfrags(drain=False)

    def test_drain_rank_with_root_dirfrags(self):
        self._leave_with_root_dirfrags(drain=True)

    def _check_no_export_pin_warning(self, watcher):
        """
        Check that the cluster log has no line about mds_bal_export_pin
        after the entry `watcher` of _watch_cluster_log().
        """
        lines = [m for m in self._cluster_log_since(watcher)
                 if "mds_bal_export_pin" in m or
                 "cannot move the dirfrags" in m]
        self.assertEqual(lines, [])

    def test_export_pin_disabled(self):
        """
        mds_bal_export_pin false does not stop the drain of rank 0: the
        option gates the export pins of an operator, and the MDS sets the
        export pin of the root. Rank 0 moves the root dirfrags to the other
        ranks and is drained. After "fs clear-drain", the root dirfrags
        come back and rank 0 merges the root into one dirfrag. The export
        pin of /op, which the test sets while the option is false, stays
        ignored: no rank is the auth of a subtree /op. The cluster log has
        no line about the option.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        gid0 = self._rank_gid(0)
        self._config_set('mds', 'mds_bal_export_pin', False)
        self._wait_mds_config('mds_bal_export_pin', 'false', (0, 1, 2))
        self._make_dir("op", files=5)
        self.mount_a.setfattr("op", "ceph.dir.pin", "1")
        watcher = self._watch_cluster_log()
        self._drain_rank0()
        self._check_root_entries(names)
        self._clear_drain(0)
        self._check_rank0_active(gid0)
        self._wait_root_merged()
        self._check_root_entries(names)
        for rank in (0, 1, 2):
            self.assertNotIn("/op", self._auth_paths(rank))
        self._check_no_export_pin_warning(watcher)

    def test_clear_drain_export_pin_disabled(self):
        """
        "fs clear-drain" of rank 0 with mds_bal_export_pin false: the other
        ranks move the root dirfrags back to rank 0, and rank 0 merges the
        root into one dirfrag. The cluster log has no line about the
        option.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        gid0 = self._rank_gid(0)
        self._drain_rank0()
        self._config_set('mds', 'mds_bal_export_pin', False)
        self._wait_mds_config('mds_bal_export_pin', 'false', (0, 1, 2))
        watcher = self._watch_cluster_log()
        self._clear_drain(0)
        self._check_rank0_active(gid0)
        self._wait_root_merged()
        self._check_root_entries(names)
        self._check_no_export_pin_warning(watcher)

    def test_fs_fail_and_down_with_root_dirfrags(self):
        """
        "fs fail" and "joinable true", and "fs set down true" and "down
        false", while the other ranks own the root dirfrags: the file system
        comes back with each entry. After "fs fail" rank 0 comes back in
        up:draining and is drained again. "fs set down true" with rank 0 in
        "drained" clears the drain: rank 0 leaves "drained", and each rank
        stops with no failure.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._drain_rank0()
        self.mount_a.umount_wait()
        self.wait_until_true(
            lambda: all(self._session_list(rank=r) == []
                        for r in (0, 1, 2)), timeout=60, period=1)

        self.fs.fail()
        self.fs.set_joinable(True)
        self.fs.wait_for_daemons()
        self.assertEqual(self._rank_state(0), "up:draining")
        self._wait_root_drained()
        self._wait_rank0_drained()
        self.mount_a.mount_wait()
        self._check_root_entries(names)
        self.mount_a.umount_wait()
        self.wait_until_true(
            lambda: all(self._session_list(rank=r) == []
                        for r in (0, 1, 2)), timeout=60, period=1)

        self.assertTrue(self._is_rank0_drained())
        gids = {r: self._rank_gid(r) for r in (0, 1, 2)}
        first_epoch = self._fsmap_epoch()
        self.fs.set_down(True)
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['draining'], [])
        self.assertEqual(mdsmap['drained'], [])
        self.wait_until_true(lambda: self._mdsmap()['in'] == [],
                             timeout=DRAIN_TIMEOUT, period=1)
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['failed'], [])
        self.assertEqual(mdsmap['damaged'], [])
        # each daemon stopped its rank: no other daemon took a rank
        for r, gid in gids.items():
            held = {g for _, g, _ in self._rank_history(r, first_epoch)
                    if g is not None}
            self.assertEqual(held, {gid}, f"daemons of rank {r}")
        self.fs.set_down(False)
        self.fs.wait_for_daemons()
        self.mount_a.mount_wait()
        self._check_root_entries(names)
        self._check_create_in_root()

    def test_client_operations(self):
        """
        Client operations in the root while the other ranks own the root
        dirfrags: a new mount, readdir, create, rename, unlink, a snapshot
        of the root, and a recursive scrub with no damage.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._drain_rank0()
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()
        self._check_root_entries(names)
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 40); do echo n$i > n$i; done && "
            "for i in $(seq 1 40); do mv n$i m$i; done && "
            "for i in $(seq 1 20); do rm m$i; done && "
            "for i in $(seq 21 40); do test $(cat m$i) = n$i; done && "
            "mv rd1 rd1.moved && mv rd1.moved rd1")
        self._check_root_entries(names)

        self.mount_a.run_shell_payload("mkdir .snap/s1")
        self.assertEqual(sorted(self.mount_a.ls(".snap/s1")),
                         sorted(self.mount_a.ls()))
        self.mount_a.run_shell_payload(
            "rm rf1 && test $(cat .snap/s1/rf1) = rf1 && "
            "echo rf1 > rf1 && rmdir .snap/s1")

        out = self.fs.run_scrub(["start", "/", "recursive"], rank=0)
        self.assertEqual(out["return_code"], 0)
        self.assertTrue(self.fs.wait_until_scrub_complete(
            tag=out["scrub_tag"], rank=0, sleep=5, timeout=300))
        for rank in (0, 1, 2):
            self.assertEqual(self.fs.rank_tell(["damage", "ls"], rank=rank),
                             [])
        self._check_rank0_subtrees()


class TestDrainQuiesce(DrainTestCase):
    """
    Quiesce sets during a drain. A daemon in up:draining is a member of the
    quiesce db cluster. No rank exports or fragments a dirfrag on the path
    of a quiesce root (from / to the root) while the set is not released.
    The other subtrees of a draining rank move during the hold, and the
    drain ends after the release. A draining rank that has no metadata on
    the path of a set leaves, and the set stays QUIESCED.
    """

    # mount_b makes new client sessions
    CLIENTS_REQUIRED = 2

    # A writer that is not below a quiesce root can wait some seconds for
    # the freeze of an export. It must not wait for the complete hold.
    MAX_GAP = 10
    HOLD = 30

    @staticmethod
    def _done_in(times, start, end):
        return [t for t in times if start < t < end]

    def _set_state(self, set_id):
        status, out = self._quiesce_db("--set-id", set_id, "--query")
        self.assertEqual(status, 0, f"query of {set_id}: {out}")
        return out['sets'][set_id]['state']['name']

    def _release_state(self, set_id):
        """
        Release the set and return its state.
        """
        status, out = self._quiesce_db("--set-id", set_id, "--release",
                                       "--await")
        self.assertEqual(status, 0, f"release of {set_id}: {out}")
        self._quiesce_set_ids.remove(set_id)
        return out['sets'][set_id]['state']['name']

    def _check_held(self, rank, paths, seconds):
        """
        For `seconds`, check that the rank stays in up:draining and stays
        auth for each subtree of `paths`.
        """
        deadline = time.time() + seconds
        while time.time() < deadline:
            self.assertEqual(self._rank_state(rank), "up:draining")
            auth = self._auth_paths(rank)
            for path in paths:
                self.assertIn(path, auth, f"rank {rank} exported {path}")
            time.sleep(2)

    def _root_frag_of(self, rank, name):
        """
        Return the dirfrag of the root, from the cache of `rank`, that holds
        the dentry `name`, or None if the cache of `rank` does not have the
        dentry.
        """
        dirs = self.fs.rank_asok(['dump', 'dir', '/', 'true'], rank=rank)
        for d in dirs:
            for dn in d.get('dentries', []):
                if dn['path'].strip("/") == name:
                    log.info(f"rank {rank}: dentry {name} is in the root "
                             f"dirfrag {d['dirfrag']}")
                    return d['dirfrag']
        return None

    def _stop_writers(self, writers):
        return {path: self._stop_progress_writer(path, w)
                for path, w in writers.items()}

    def _check_writers(self, times, blocked, free, t_q, t_rel):
        """
        Check that the writers of `blocked` (below a quiesce root) made a
        create before the quiesce and no create in the hold, and that the
        writers of `free` had no long gap.
        """
        for path in blocked:
            self.assertNotEqual([t for t in times[path] if t < t_q], [],
                                f"the writer in {path} did not start")
            self.assertEqual(self._done_in(times[path], t_q + 1, t_rel), [],
                             f"the writer in {path} was not blocked")
        for path in free:
            gap = self._longest_gap(times[path], t_q, t_rel)
            log.info(f"writer in {path}: longest gap {gap:.1f}s in the hold")
            self.assertLess(gap, self.MAX_GAP, f"the writer in {path} waited")

    def test_quiesce_while_draining(self):
        """
        Rank 2 is in up:draining, and its daemon is a member of the quiesce
        db cluster. A set on a directory of rank 2 reaches QUIESCED, and a
        writer below the quiesce root is blocked. Rank 2 keeps the subtree
        that holds the quiesce root until the release; its other subtree
        leaves. Then the drain ends.
        """
        self._setup_ranks(3)
        self._make_dir("h/w", files=5)
        self._make_dir("h/other", files=5)
        self._make_dir("b", files=10)
        self._pin("b", 2)
        writers = {p: self._start_progress_writer(p)
                   for p in ("h/w", "h/other")}
        hold = self._hold_draining(2, path="h")
        mdsmap = self._mdsmap()
        self.assertIn(self._rank_gid(2, mdsmap), mdsmap['qdb_cluster'])
        self.wait_until_true(lambda: not self._is_auth("/b", 2), timeout=120,
                             period=1)

        self._quiesce("/h/w", "w")
        t_q = self._client_time()
        self._check_held(2, ["/h"], 10)
        # the second set holds the drain alone
        self._release(hold)
        self._check_held(2, ["/h"], 15)
        mdsmap = self._mdsmap()
        self.assertIn(self._rank_gid(2, mdsmap), mdsmap['qdb_cluster'])
        t_rel = self._client_time()
        self._release("w")
        # Writers in the directories of the rank make its exports fail and
        # try again at each tick: stop them before the wait.
        times = self._stop_writers(writers)
        self._wait_drained(2)

        self._check_writers(times, ["h/w"], ["h/other"], t_q, t_rel)
        self.mount_a.run_shell_payload("test $(cat b/f10) = 10")

    def _quiesce_then_drain(self, nested):
        """
        Quiesce a directory of rank 2, then drain rank 2. Rank 2 exports
        its other subtree in the hold, and keeps the subtrees on the path
        of the quiesce root. A writer below the quiesce root is blocked; a
        writer in the same subtree, but not below the root, has no long
        gap. The drain ends after the release.
        """
        self._setup_ranks(3)
        root = "a/n/q" if nested else "a/q"
        self._make_dir(f"{root}/s0", files=20)
        self._make_dir("a/other", files=10)
        self._make_dir("b", files=10)
        held = ["/a"]
        self._pin("a", 2)
        if nested:
            self._pin("a/n", 2)
            held.append("/a/n")
        self._pin("b", 2)
        writers = {p: self._start_progress_writer(p)
                   for p in (f"{root}/s0", "a/other")}
        time.sleep(3)

        self._quiesce(f"/{root}", "q")
        t_q = self._client_time()
        self._drain(2)
        self._wait_rank_state(2, "up:draining")
        self.wait_until_true(lambda: not self._is_auth("/b", 2), timeout=120,
                             period=1)
        self._check_held(2, held, self.HOLD)
        t_rel = self._client_time()
        self._release("q")
        # Writers in the directories of the rank make its exports fail and
        # try again at each tick: stop them before the wait.
        times = self._stop_writers(writers)
        self._wait_drained(2)

        self._check_writers(times, [f"{root}/s0"], ["a/other"], t_q, t_rel)
        self.mount_a.run_shell_payload(
            f"test $(cat {root}/s0/f20) = 20 && test $(cat b/f10) = 10")

    def test_quiesce_then_drain(self):
        self._quiesce_then_drain(nested=False)

    def test_quiesce_nested_subtree_then_drain(self):
        self._quiesce_then_drain(nested=True)

    def test_quiesce_root_of_other_rank_then_drain(self):
        """
        /a is on rank 2, and /a/b is on rank 1. Quiesce /a/b/q, then drain
        rank 2. The dirfrag of /a holds the dentry "b" on the path of the
        quiesce root, so rank 2 keeps /a and stays in up:draining in the
        hold, although rank 1 owns the quiesce root. The drain ends after
        the release.
        """
        self._setup_ranks(3)
        self._make_dir("a/b/q", files=10)
        self._pin("a", 2)
        self._pin("a/b", 1)
        self._quiesce("/a/b/q", "q")
        self._drain(2)
        self._wait_rank_state(2, "up:draining")
        self._check_held(2, ["/a"], self.HOLD)
        self.assertTrue(self._is_auth("/a/b", 1))
        self._release("q")
        self._wait_drained(2)
        self.mount_a.run_shell_payload("test $(cat a/b/q/f10) = 10")

    def test_quiesce_then_drain_rank0(self):
        """
        Quiesce /a/q, then drain rank 0. The dirfrag of the root that holds
        the dentry "a" is on the path of the quiesce root: rank 0 does not
        split the root and does not export it in the hold. Rank 0 is in
        up:draining and is not drained in the hold. Writers in the root and
        in /c have no long gap. After the release rank 0 moves the root
        dirfrags to the other ranks and is drained.
        """
        self._setup_ranks(3)
        names = self._make_root_entries(count=20)
        self._make_dir("a/q/s0", files=20)
        self._make_dir("c", files=5)
        writers = {p: self._start_progress_writer(p)
                   for p in (".", "c", "a/q/s0")}
        time.sleep(3)

        self._quiesce("/a/q", "q")
        t_q = self._client_time()
        self._drain(0)
        deadline = time.time() + self.HOLD
        while time.time() < deadline:
            self.assertEqual(self._root_leaves(), ["0/0"])
            self.assertEqual(self._root_frags(0), ["0x1"])
            mdsmap = self._mdsmap()
            self.assertEqual(self._rank_state(0, mdsmap), "up:draining")
            self.assertNotIn(0, mdsmap['drained'])
            time.sleep(2)
        t_rel = self._client_time()
        self._release("q")
        self._wait_root_drained()
        self._wait_rank0_drained()

        times = self._stop_writers(writers)
        self._check_writers(times, ["a/q/s0"], [".", "c"], t_q, t_rel)
        self._check_root_entries(names)

    def test_quiesce_while_rank0_drains(self):
        """
        Drain rank 0, and quiesce /a/q when rank 0 has split the root. The
        set reaches QUIESCED, and a writer below the quiesce root is
        blocked. In the hold rank 0 keeps the root dirfrag on the path of
        the quiesce root, the other root dirfrags leave, a writer in /c has
        no long gap, and rank 0 is in up:draining and is not drained. After
        the release rank 0 moves the last root dirfrag and is drained.
        """
        self._setup_ranks(3)
        names = self._make_root_entries(count=40)
        self._make_dir("a/q/s0", files=20)
        self._make_dir("c", files=5)
        writers = {p: self._start_progress_writer(p) for p in ("c", "a/q/s0")}
        time.sleep(3)

        self._drain(0)
        self.wait_until_true(lambda: self._root_frags(0) != ["0x1"],
                             timeout=120, period=0.2)
        self._quiesce("/a/q", "q")
        t_q = self._client_time()
        # If the root dirfrag that holds the dentry "a" left rank 0 before
        # the set was QUIESCED, rank 0 can export all its root dirfrags.
        if self._root_frag_of(0, "a") not in self._root_frags(0):
            self.skipTest("the root dirfrag that holds 'a' left rank 0 "
                          "before the set was QUIESCED")
        self.wait_until_true(lambda: len(self._root_frags(0)) == 1,
                             timeout=self.HOLD, period=2)
        # The root dirfrag that rank 0 keeps is the one on the path of the
        # quiesce root: the one that holds the dentry "a".
        kept = self._root_frags(0)
        self.assertEqual(kept, [self._root_frag_of(0, "a")])
        deadline = time.time() + 10
        while time.time() < deadline:
            self.assertEqual(self._root_frags(0), kept)
            mdsmap = self._mdsmap()
            self.assertEqual(self._rank_state(0, mdsmap), "up:draining")
            self.assertNotIn(0, mdsmap['drained'])
            time.sleep(2)
        t_rel = self._client_time()
        self._release("q")
        self._wait_root_drained()
        self._wait_rank0_drained()

        times = self._stop_writers(writers)
        self._check_writers(times, ["a/q/s0"], ["c"], t_q, t_rel)
        self._check_root_entries(names)

    def test_quiesce_leader_while_rank0_drains(self):
        """
        Rank 0 in up:draining has the active role and does not leave: its
        daemon stays the leader of the quiesce db cluster while rank 0
        drains, while it is drained and after "fs clear-drain". A set made
        before "fs drain 0" holds rank 0 in up:draining and stays QUIESCED.
        A set made while rank 0 is drained stays QUIESCED after "fs
        clear-drain", and its release gives RELEASED.
        """
        self._setup_ranks(3)
        names = self._make_root_entries(count=20)
        self._make_dir("h/q", files=5)
        self._make_dir("w", files=5)
        gid0 = self._rank_gid(0)
        self.assertEqual(self._mdsmap()['qdb_leader'], gid0)

        def check(set_id, state, seconds):
            deadline = time.time() + seconds
            while time.time() < deadline:
                mdsmap = self._mdsmap()
                self.assertEqual(self._rank_gid(0, mdsmap), gid0)
                self.assertEqual(self._rank_state(0, mdsmap), state)
                self.assertEqual(mdsmap['qdb_leader'], gid0)
                self.assertIn(gid0, mdsmap['qdb_cluster'])
                self.assertEqual(self._set_state(set_id), "QUIESCED")
                time.sleep(2)

        self._quiesce("/h/q", "before")
        self._drain(0)
        self._wait_rank_state(0, "up:draining")
        check("before", "up:draining", 10)
        self.assertNotIn(0, self._mdsmap()['drained'])
        self._release("before")
        self._wait_root_drained()
        self._wait_rank0_drained(gid=gid0)

        self._quiesce("/w", "drained")
        check("drained", "up:draining", 6)
        self._clear_drain(0)
        check("drained", "up:active", 10)
        self.assertEqual(self._release_state("drained"), "RELEASED")
        self._wait_root_merged()
        self._check_root_entries(names)
        self.assertEqual(self._mdsmap()['qdb_leader'], gid0)

    def test_drain_with_quiesce_on_other_rank(self):
        """
        A set is QUIESCED with its root on rank 0, then rank 2 drains. Rank
        2 has no metadata on the path of the set: it ends its drain in the
        hold, and its daemon is not replaced. The set stays QUIESCED, a
        writer below the root stays blocked, and the release gives
        RELEASED. A writer in a directory of rank 2 makes creates in the
        hold; the test stops it before the drain.
        """
        self._setup_ranks(3)
        self._make_dir("q/p0/s0", files=10)
        self._pin("q/p0", 0, wait=False)
        self._make_dir("w2", files=10)
        self._pin("w2", 2)
        writers = {p: self._start_progress_writer(p)
                   for p in ("q/p0/s0", "w2")}
        time.sleep(3)

        self._quiesce("/q/p0", "qb")
        t_q = self._client_time()
        # The set does not block a writer outside its root. Stop that writer
        # before the rank leaves: a writer in a directory of the rank makes
        # the exports fail and try again at each tick.
        time.sleep(3)
        w2_times = self._stop_writers({"w2": writers.pop("w2")})["w2"]
        self.assertNotEqual([t for t in w2_times if t > t_q], [],
                            "the writer in w2 made no create in the hold")
        gid2 = self._rank_gid(2)
        first_epoch = self._fsmap_epoch()
        self._drain(2)
        self._wait_drained(2, timeout=120)
        deadline = time.time() + 10
        while time.time() < deadline:
            self.assertEqual(self._set_state("qb"), "QUIESCED")
            time.sleep(2)
        t_rel = self._client_time()
        self.assertEqual(self._release_state("qb"), "RELEASED")

        history = self._rank_history(2, first_epoch)
        self.assertEqual({gid for _, gid, _ in history if gid is not None},
                         {gid2})
        times = self._stop_writers(writers)
        self._check_writers(times, ["q/p0/s0"], [], t_q, t_rel)
        self.mount_a.run_shell_payload("test $(cat w2/f10) = 10")

    def test_drain_with_quiescing_set(self):
        """
        Rank 2 drains and leaves while a set is QUIESCING. The set does not
        wait for the rank that left: it reaches QUIESCED, and the release
        gives RELEASED.
        """
        self._setup_ranks(3)
        for i in range(3):
            self._make_dir(f"q/p0/s{i}", files=5)
        # Each level of the tree waits for the delay on rank 0. The setUp of
        # the next test restarts the daemons, which removes the setting.
        self.fs.rank_tell(["config", "set", "mds_cache_quiesce_delay",
                           "10000"], rank=0)
        self._quiesce_set_ids.append("qs")
        status, out = self._quiesce_db("/q", "--set-id", "qs", "--timeout",
                                       "300", "--expiration", "3600")
        self.assertEqual(status, 0, f"quiesce of /q: {out}")
        self.assertEqual(self._set_state("qs"), "QUIESCING")

        self._drain(2)
        self._wait_drained(2, timeout=120)
        state = self._set_state("qs")
        if state != "QUIESCING":
            self.skipTest(f"the set was {state} before rank 2 left")
        status, out = self._quiesce_db("--set-id", "qs", "--await")
        self.assertEqual(status, 0, f"await of qs: {out}")
        self.assertEqual(out['sets']['qs']['state']['name'], "QUIESCED")
        self.assertEqual(self._release_state("qs"), "RELEASED")

    def _strays(self, rank):
        return self.fs.rank_asok(['perf', 'dump', 'mds_cache'],
                                 rank=rank)['mds_cache']['num_strays']

    def _has_root_inode(self, rank):
        """
        True if the cache of the rank holds the root inode.
        """
        try:
            out = self.fs.rank_asok(['dump', 'inode', '1'], rank=rank)
        except CommandFailedError:
            return False
        return bool(out)

    def _stray_on_rank2_without_session(self):
        """
        Make a stray on rank 2 that has a remote link on rank 0, and move
        the other metadata of rank 2 to rank 0. At the end the client has
        no session with rank 2 and is unmounted. A session would keep the
        root inode in the cache of rank 2: rank 2 gives caps on its replica
        of the root to the client.
        """
        self._make_dir("q/s0", files=10)
        self._pin("q", 0, wait=False)
        self._make_dir("w2", files=1)
        self._make_dir("l", files=1)
        self._pin("w2", 2)
        self._pin("l", 0, wait=False)
        self.mount_a.run_shell_payload("echo data > w2/orig && "
                                       "ln w2/orig l/link")
        # Empty the cache of rank 2. Else it reintegrates the stray when
        # the unlink ends.
        self.mount_a.umount_wait()
        self.fs.rank_asok(['flush', 'journal'], rank=2)
        self.fs.rank_asok(['cache', 'drop'], rank=2)
        self.mount_a.mount_wait()
        self.mount_a.run_shell(["rm", "-f", "w2/orig"])
        self.wait_until_equal(lambda: self._strays(2), expect_val=1,
                              timeout=60, reject_fn=lambda x: x > 1)

        self._pin("w2", 0)
        self.wait_until_true(
            lambda: [path for path in self._auth_paths(2)
                     if not path.startswith("~mds")] == [],
            timeout=60, period=1)
        self.mount_a.umount_wait()
        self.assertEqual(self._strays(2), 1)
        self.assertEqual(self.fs.rank_asok(['session', 'ls'], rank=2), [])
        self.fs.rank_asok(['flush', 'journal'], rank=2)

    def test_new_set_on_draining_rank_without_root(self):
        """
        Rank 2 drains. It has no client session and no auth subtree other
        than its MDS directory, and it cannot finish the migration of its
        stray: mds_log_pause stops its journal. It removes the root inode
        from its cache. A new set that starts then reaches QUIESCED: rank 2
        is a member, and it has no metadata below the quiesce root.
        """
        self._setup_ranks(3)
        self._stray_on_rank2_without_session()

        name2 = self._rank_name(2)
        self.fs.mds_asok(['config', 'set', 'mds_log_pause', 'true'],
                         mds_id=name2)
        try:
            self._drain(2)
            self._wait_rank_state(2, "up:draining", timeout=60)
            self.wait_until_true(lambda: not self._has_root_inode(2),
                                 timeout=120, period=1)
            mdsmap = self._mdsmap()
            info = self._rank_info(2, mdsmap)
            self.assertEqual(info['state'], "up:draining")
            self.assertIn(info['gid'], mdsmap['qdb_cluster'])

            self._quiesce("/q", "nr")
            self.assertEqual(self._rank_state(2), "up:draining")
            self.assertFalse(self._has_root_inode(2))
        finally:
            self.fs.mds_asok(['config', 'set', 'mds_log_pause', 'false'],
                             mds_id=name2)
        self._wait_drained(2)
        self.assertEqual(self._set_state("nr"), "QUIESCED")
        self.assertEqual(self._release_state("nr"), "RELEASED")
        self.mount_a.mount_wait()
        self.mount_a.run_shell_payload("test $(cat l/link) = data")

    def test_quiesce_sets_during_drain(self):
        """
        Sets one after the other, each held for a short time, on a root in
        a subtree of the draining rank. No daemon aborts, and the drain
        ends in a bounded time after the last set.
        """
        self._setup_ranks(3)
        self._make_dir("a/q/s0", files=20)
        self._make_dir("a/other", files=10)
        self._make_dir("b", files=10)
        self._pin("a", 2)
        self._pin("b", 2)
        writer = self._start_progress_writer("a/other")
        gids = {r: self._rank_gid(r) for r in (0, 1, 2)}
        first_epoch = self._fsmap_epoch()

        self._drain(2)
        self._wait_rank_state(2, "up:draining")
        deadline = time.time() + 60
        n = 0
        drained_during_sets = False
        while time.time() < deadline:
            self._quiesce("/a/q", f"seq{n}", timeout=60)
            time.sleep(1)
            self._release(f"seq{n}")
            drained_during_sets |= self._is_drained(2)
            n += 1
            time.sleep(1)
        t_last = time.time()
        self._wait_drained(2, timeout=120)
        log.info(f"{n} sets; rank 2 drained {time.time() - t_last:.1f}s "
                 f"after the last set; drained between two sets: "
                 f"{drained_during_sets}")

        mdsmap = self._mdsmap()
        for r in (0, 1):
            self.assertEqual(self._rank_gid(r, mdsmap), gids[r],
                             f"the daemon of rank {r} was replaced")
        history = self._rank_history(2, first_epoch)
        self.assertEqual({gid for _, gid, _ in history if gid is not None},
                         {gids[2]})
        self._stop_progress_writer("a/other", writer)
        self.mount_a.run_shell_payload(
            "test $(cat a/q/s0/f20) = 20 && test $(cat b/f10) = 10")

    # new sessions with a held draining rank

    def test_new_session_on_held_draining_rank(self):
        """
        A rank in up:draining accepts a new client session while it has a
        subtree. A quiesce set on /d1/q holds rank 1 in up:draining. A new
        mount creates a file in /d1/other. Only the auth rank of the
        directory, rank 1, can do the create: an active rank forwards the
        request to rank 1, and the client opens a session with rank 1. The
        create ends, rank 1 lists the session, and a create below the
        quiesce root waits until the release. Then the drain ends while the
        client is still mounted: the rank closes the late session at the
        end of the drain. The client then reads and writes.

        Before, rank 1 dropped the session open request, and the create
        waited until the end of the drain. A lookup is not sufficient: an
        active rank with a replica of the dentry replies to it.
        """
        self._setup_ranks(3)
        self._make_dir("d1/other", files=1)
        hold = self._hold_draining(1, path="d1")

        self._remount_b()
        # "timeout" cannot stop a create that waits in FUSE
        start = time.time()
        create = self.mount_b.run_shell_payload("touch d1/other/new",
                                                wait=False)
        self.wait_until_true(lambda: create.finished, timeout=30, period=1)
        create.wait()
        log.info(f"create took {time.time() - start:.1f}s")
        self.assertEqual(self._rank_state(1), "up:draining")
        client_id = self.mount_b.get_global_id()
        sessions = self.fs.rank_asok(['session', 'ls'], rank=1)
        self.assertIn(client_id, [s['id'] for s in sessions])

        touch = self.mount_b.run_shell_payload("touch d1/q/new", wait=False)
        time.sleep(10)
        self.assertFalse(touch.finished, "a create below the root was done")
        self.assertEqual(self._rank_state(1), "up:draining")

        self._release(hold)
        self.wait_until_true(lambda: touch.finished, timeout=60, period=1)
        touch.wait()
        self._wait_drained(1)
        self.mount_b.run_shell_payload(
            "test $(cat d1/other/f1) = 1 && test -e d1/q/new && "
            "test -e d1/other/new && "
            "echo 2 > d1/other/f2 && test $(cat d1/other/f2) = 2")

    def test_mounts_while_drain_held(self):
        """
        While a quiesce set holds rank 1 in up:draining, 8 new mounts each
        look up a file in a directory of a different rank. Each stat ends
        in 30 s.

        Only a client that selects a rank at random for its first requests
        tests the rule that a rank in up:draining accepts a new session. A
        kernel client does this, so some mounts can select the draining
        rank. A ceph-fuse client of this release gets to a draining rank
        only by a forward, and an active rank with a replica of the dentry
        replies to a lookup. With ceph-fuse, the test shows only that the
        new mounts do not wait; test_new_session_on_held_draining_rank
        tests the session open after a forward.
        """
        self._setup_ranks(3)
        dirs = ["m0", "m1/other", "m2"]
        for d in dirs:
            self._make_dir(d, files=1)
        self._pin("m0", 0)
        self._pin("m2", 2)
        hold = self._hold_draining(1, path="m1")

        for n in range(8):
            path = f"{dirs[(n + 1) % 3]}/f1"
            self._remount_b()
            took = self._stat_b(path)
            log.info(f"mount {n}: stat of {path} took {took:.1f}s")
            self.assertEqual(self._rank_state(1), "up:draining")

        self._release(hold)
        self._wait_drained(1)

    def test_mount_loop_does_not_hold_drain(self):
        """
        New mounts and unmounts in a loop, each with a lookup in a
        directory of the draining rank, from the release of the set that
        holds the rank to the end of the drain. Each stat ends in 30 s, and
        the drain ends in DRAIN_TIMEOUT: a loop of mounts and unmounts
        during the hold and after the release does not hold the drain.
        test_new_session_on_held_draining_rank shows that the rank closes a
        late session.

        Before the release, one more mount does a lookup while the quiesce
        set holds the rank in up:draining. The lookup is outside the quiesce
        root. The test asserts that the rank is still in up:draining after
        that stat ended: a lookup does not wait for the end of the drain.

        Only a client that selects a rank at random for its first requests
        opens a late session with the draining rank: a kernel client does
        this. A ceph-fuse client of this release gets to a draining rank
        only by a forward, and an active rank with a replica of the dentry
        replies to a lookup. With ceph-fuse, the test shows only that each
        lookup ends in 30 s while the rank drains. A mount has no limit of
        its own.
        """
        self._setup_ranks(3)
        self._make_dir("d1/other", files=1)
        hold = self._hold_draining(1, path="d1")

        # The set holds rank 1 in up:draining until the release, so the
        # result does not depend on the time that the stat takes.
        self._remount_b()
        took = self._stat_b("d1/other/f1")
        state = self._rank_state(1)
        log.info(f"mount before the release: stat took {took:.1f}s, "
                 f"rank 1 is {state}")
        self.assertEqual(state, "up:draining",
                         "the quiesce set did not hold the rank")

        self._release(hold)
        start = time.time()
        n = 0
        while not self._is_drained(1):
            self.assertLess(time.time() - start, DRAIN_TIMEOUT,
                            f"rank 1 is not drained after {n} mounts")
            self._remount_b()
            took = self._stat_b("d1/other/f1")
            log.info(f"mount {n}: stat took {took:.1f}s")
            n += 1
        log.info(f"rank 1 drained {time.time() - start:.1f}s after the "
                 f"release, after {n} mounts")
        self.mount_b.run_shell_payload("test $(cat d1/other/f1) = 1")


class TestDrainRedirect(DrainTestCase):
    """
    Redirect sessions. At the end of its drain, a rank other than 0 accepts
    no new client session. With mds_drain_redirect_session_open (the
    default), the rank answers the session open request with OPEN, but
    keeps the session closed and out of its SessionMap and its journal.
    The rank forwards each request of the session to rank 0, and it closes
    each such session before it requests down:drained.

    mds_inject_drain_hold keeps rank 1 in up:draining after the last pass
    of its drain. A ceph-fuse client does not send a request to a rank that
    leaves when it has no session with the rank, but a kernel client can
    choose the rank at random. client_debug_target_mds makes mount_b send
    each request to rank 1. The tests set it through the admin socket after
    the mount, so that the mount itself does not depend on rank 1.

    These cases have no test: the drop of a request after
    Server::REDIRECT_MAX_FORWARDS forwards (only a loop of forwards between
    two ranks makes it), the CLOSE after a forward when the rank already
    requested down:drained (the report must be held after the last sweep),
    and a reconnect of the messenger, which keeps the redirect session
    (ms_inject_socket_failures does not fail the connection of a given
    client at a given time).
    """

    # mount_b makes the new client sessions
    CLIENTS_REQUIRED = 2

    COUNTERS = ("redirect_session_open", "redirect_request_forward",
                "redirect_request_drop", "redirect_request_loop_drop",
                "redirect_session_close", "redirect_sessions")

    def _need_fuse_b(self):
        if not isinstance(self.mount_b, FuseMount):
            self.skipTest("client_debug_target_mds is an option of ceph-fuse")

    def _counters(self, rank=1):
        """
        Return the redirect counters of the rank. A daemon with no
        redirect sessions has no such counters: give 0, so that a test on
        such a daemon fails at its first check of the behavior.
        """
        perf = self.fs.rank_asok(['perf', 'dump', 'mds_server'],
                                 rank=rank)['mds_server']
        return {name: perf.get(name, 0) for name in self.COUNTERS}

    def _change(self, before, rank=1):
        """
        Return the change of each counter since `before`, and the value of
        the gauge redirect_sessions.
        """
        now = self._counters(rank)
        change = {name: now[name] - before[name] for name in self.COUNTERS}
        change['redirect_sessions'] = now['redirect_sessions']
        log.info(f"redirect counters of rank {rank}: {change}")
        return change

    def _hold_end_of_drain(self, hold=1):
        """
        Make r0 and r2 with files, pinned to ranks 0 and 2. Set
        mds_inject_drain_hold, drain rank 1, and wait until rank 1 has no
        subtree: its MDS directory leaves at the end of the last pass, after
        the cap of the journal. Then rank 1 drops each session open request.
        """
        self._setup_ranks(3)
        for rank in (0, 2):
            self._make_dir(f"r{rank}", files=10)
            self._pin(f"r{rank}", rank)
        self._config_set('mds', 'mds_inject_drain_hold', str(hold))
        self._drain(1)
        self._wait_rank_state(1, "up:draining")
        self.wait_until_true(
            lambda: self.fs.rank_asok(['get', 'subtrees'], rank=1) == [],
            timeout=DRAIN_TIMEOUT, period=1)
        self.assertEqual(self._rank_state(1), "up:draining")

    def _end_hold(self):
        """
        Remove mds_inject_drain_hold, so that rank 1 ends its drain. A
        request of mount_b that waits for rank 1 ends at the MDSMap with
        rank 1 drained.
        """
        self.config_rm('mds', 'mds_inject_drain_hold')

    def _target_b(self, rank):
        self.mount_b.admin_socket(['config', 'set', 'client_debug_target_mds',
                                   str(rank)])

    def _session_b(self, rank):
        """
        Return the entry of `rank` in "mds_sessions" of mount_b, or None.
        """
        for s in self.mount_b.admin_socket(['mds_sessions'])['sessions']:
            if s['mds'] == rank:
                return s
        return None

    def test_requests_of_redirect_session(self):
        """
        Rank 1 answers the session open of mount_b, and it forwards each
        request of the session to rank 0. Each stat ends in 30 s, the rank
        lists no session, and the client lists an open session with rank 1.
        The client renews its caps: the cap_ttl of the session is set. An
        unmount ends in 10 s: the rank answers REQUEST_CLOSE. Before, rank
        1 dropped the open, and each stat waited until rank 1 was drained.
        """
        self._need_fuse_b()
        self._hold_end_of_drain()
        try:
            self._remount_b()
            before = self._counters()
            self._target_b(1)
            for n in range(1, 11):
                path = f"r{0 if n % 2 else 2}/f{n}"
                took = self._stat_b(path)
                log.info(f"stat of {path} took {took:.1f}s")
            change = self._change(before)
            self.assertEqual(change['redirect_session_open'], 1)
            self.assertGreaterEqual(change['redirect_request_forward'], 10)
            self.assertEqual(change['redirect_request_drop'], 0)
            self.assertEqual(change['redirect_request_loop_drop'], 0)
            self.assertEqual(change['redirect_sessions'], 1)
            self.assertEqual(self.fs.rank_asok(['session', 'ls'], rank=1), [])
            session = self._session_b(1)
            log.info(f"session of mount_b with rank 1: {session}")
            self.assertIsNotNone(session)
            self.assertEqual(session['state'], "open")
            # utime_t prints a time near 0 as seconds, for example "0.000000"
            self.wait_until_true(
                lambda: not self._session_b(1)['cap_ttl'].startswith("0."),
                timeout=30, period=1)
            self.assertEqual(self._rank_state(1), "up:draining")

            before = self._counters()
            start = time.time()
            self.mount_b.umount_wait()
            took = time.time() - start
            log.info(f"umount took {took:.1f}s")
            self.assertLess(took, 10)
            change = self._change(before)
            self.assertEqual(change['redirect_session_close'], 1)
            self.assertEqual(change['redirect_sessions'], 0)
        finally:
            self._end_hold()
        self._wait_drained(1)

    def test_sweep_closes_redirect_sessions(self):
        """
        With mds_inject_drain_hold 2, rank 1 runs the end of its drain at
        each tick, but does not request down:drained. Each time, it closes
        its redirect sessions: the session of mount_b with rank 1 ends in
        20 s (the tick is 5 s), and rank 1 stays in up:draining.
        """
        self._need_fuse_b()
        self._hold_end_of_drain(hold=2)
        try:
            self._remount_b()
            self._target_b(1)
            before = self._counters()
            self._stat_b("r0/f1")
            self.assertGreaterEqual(
                self._change(before)['redirect_session_open'], 1)
            self._target_b(-1)
            self.wait_until_true(lambda: self._session_b(1) is None,
                                 timeout=20, period=1)
            change = self._change(before)
            self.assertGreaterEqual(change['redirect_session_close'], 1)
            self.assertEqual(change['redirect_sessions'], 0)
            self.assertEqual(self._rank_state(1), "up:draining")
        finally:
            self._end_hold()
        self._wait_drained(1)

    def test_blocklist_closes_redirect_session(self):
        """
        An eviction of mount_b on rank 0 blocklists the client. Rank 1 then
        closes the connection of the redirect session of the client and
        forgets the session.
        """
        self._need_fuse_b()
        self._hold_end_of_drain()
        try:
            self._remount_b()
            self._target_b(1)
            before = self._counters()
            self._stat_b("r0/f1")
            self.assertEqual(self._change(before)['redirect_sessions'], 1)
            client_id = self.mount_b.get_global_id()
            self.fs.rank_tell(['client', 'evict', f'id={client_id}'], rank=0)
            self.wait_until_true(
                lambda: self._counters()['redirect_sessions'] == 0,
                timeout=30, period=1)
            self.assertEqual(self._change(before)['redirect_session_close'], 0)
            self.assertEqual(self._rank_state(1), "up:draining")
        finally:
            self._end_hold()
        self._wait_drained(1)
        # the client is blocklisted: unmount it as test_volumes.py does
        self.mount_b.umount_wait()

    def test_failover_with_redirect_session(self):
        """
        The daemon of rank 1 fails while mount_b has a redirect session with
        it. One standby daemon recovers the rank: it finds no metadata and
        requests down:drained (MDSRank::rejoin_done()). It has no session
        of mount_b. Rank 1 ends drained, mount_b has no session with it,
        and a stat ends in 30 s.
        """
        self._need_fuse_b()
        self._hold_end_of_drain()
        try:
            self._remount_b()
            self._target_b(1)
            before = self._counters()
            self._stat_b("r0/f1")
            self.assertEqual(self._change(before)['redirect_sessions'], 1)
            old_gid = self._rank_gid(1)
            first_epoch = self._fsmap_epoch()
            self.fs.rank_fail(rank=1)
            self._wait_drained(1)
            # A drained rank has no daemon: read the new daemon from the
            # FSMap history.
            history = self._rank_history(1, first_epoch)
            new_gids = {gid for _, gid, _ in history
                        if gid is not None and gid != old_gid}
            self.assertEqual(len(new_gids), 1, f"daemons of rank 1: {history}")
            self.wait_until_true(lambda: self._session_b(1) is None,
                                 timeout=30, period=1)
            self._stat_b("r2/f1")
        finally:
            self._end_hold()
        self.assertTrue(self._is_drained(1))

    def test_reclaim_with_redirect_session(self):
        """
        A libcephfs client that reclaims the state of an earlier client
        opens a session with each up rank (Client::start_reclaim()). Rank 1
        answers the open and the reclaim, so the reclaim does not wait for
        the end of the drain. The test runs the program
        ceph_test_libcephfs_reclaim with the test LibCephFS.ReclaimReset,
        with a limit of 60 s. The program uses no FUSE mount.
        """
        self._hold_end_of_drain()
        try:
            before = self._counters()
            # "timeout" ends the process group: the program forks a client
            p = self.mount_a.client_remote.run(
                args=["timeout", "60", "ceph_test_libcephfs_reclaim",
                      "--gtest_filter=LibCephFS.ReclaimReset"],
                timeout=120, stdout=StringIO(), stderr=StringIO(),
                check_status=False)
            log.info(f"ceph_test_libcephfs_reclaim: {p.stdout.getvalue()}")
            self.assertEqual(p.exitstatus, 0, p.stderr.getvalue())
            change = self._change(before)
            self.assertGreaterEqual(change['redirect_session_open'], 2)
            self.assertEqual(self._rank_state(1), "up:draining")
        finally:
            self._end_hold()
        self._wait_drained(1)

    def test_no_redirect_with_option_false(self):
        """
        With mds_drain_redirect_session_open false, rank 1 drops the session
        open of mount_b: a stat does not end while rank 1 is held, and it
        ends after rank 1 is drained.
        """
        self._need_fuse_b()
        self._config_set('mds', 'mds_drain_redirect_session_open', 'false')
        self._hold_end_of_drain()
        try:
            self._remount_b()
            self._target_b(1)
            before = self._counters()
            stat = self.mount_b.run_shell(["stat", "r0/f1"], wait=False,
                                          check_status=False)
            time.sleep(10)
            self.assertFalse(stat.finished, "the stat ended")
            change = self._change(before)
            self.assertEqual(change['redirect_session_open'], 0)
            self.assertEqual(change['redirect_sessions'], 0)
            self.assertEqual(self._rank_state(1), "up:draining")
        finally:
            self._end_hold()
        self._wait_drained(1)
        self.wait_until_true(lambda: stat.finished, timeout=60, period=1)
        stat.wait()
        self.assertEqual(stat.exitstatus, 0)
