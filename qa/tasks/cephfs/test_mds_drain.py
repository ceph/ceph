"""
Tests for the drain of an MDS rank: "ceph fs drain" and "ceph fs clear-drain".

A rank other than rank 0 goes from up:active to up:draining when it drains.
In up:draining the rank continues to serve its clients, and it exports its
metadata to the other ranks. Then its daemon reports down:drained and goes
back to standby. The rank stays in the "in" set with no daemon: it is
"drained". It is not failed, and the file system is not degraded. While the
drain is requested, the rank is "held": no standby daemon takes it. After
"ceph fs clear-drain", a standby daemon starts the rank in up:starting.

Rank 0 stays up:active while it drains: it moves the dirfrags of the root
directory to the other ranks. TestDrainRank0 has the tests of rank 0.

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
import time
from io import StringIO

from teuthology.exceptions import CommandFailedError

from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.cephfs.fuse_mount import FuseMount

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

    def _wait_ranks_active(self, ranks, timeout=180):
        def all_active():
            mdsmap = self._mdsmap()
            return all(self._rank_state(r, mdsmap) == "up:active"
                       for r in ranks)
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

    ROOT_DRAINED = "mds.0 drained: all dirfrags of / are on other ranks"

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
        "fs drain" of a rank that does not exist fails with ENOENT.
        "fs clear-drain" of such a rank does nothing and succeeds.
        """
        self._setup_ranks(2)
        epoch = self._mdsmap()['epoch']
        for rank in ("5", "255"):
            self.negtest_ceph_cmd(
                args=["fs", "drain", self.fs.name, rank],
                retval=errno.ENOENT,
                errmsgs=f"rank {rank} does not exist in file system "
                        f"{self.fs.name}")
        out = self._clear_drain(255)
        self.assertIn("is not draining", out)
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
            errmsgs="rank 1 is up:stopping; retry when the rank is active")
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
        self.assertIn("will finish draining and then restart", out)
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
                 f"stays up:active and moves the dirfrags of the root "
                 f"directory to the other ranks")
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
        self._setup_ranks(2)
        epoch = self._mdsmap()['epoch']
        self.assertEqual(
            self._clear_drain(1),
            f"rank 1 of file system {self.fs.name} is not draining")
        mdsmap = self._mdsmap()
        self.assertEqual(mdsmap['draining'], [])
        self.assertEqual(mdsmap['drained'], [])
        self.assertEqual(mdsmap['epoch'], epoch)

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
            f"rank 1 of file system {self.fs.name} is no longer drained; a "
            f"standby daemon will start it")
        self.assertTrue(self._is_drained(1, held=False))
        self.assertEqual(
            self._clear_drain(1),
            f"rank 1 of file system {self.fs.name} is drained and not held; "
            f"a standby daemon will start it")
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
        it.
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
        self.assertIn(f"rank 1 of file system {self.fs.name} is draining",
                      self._drain(1))
        self._clear_drain(1)

    def test_drain_rank0_after_rmfailed(self):
        """
        A rank that "mds rmfailed" removed has no daemon and is not failed.
        It cannot take metadata, so rank 0 cannot drain. A larger max_mds
        creates the rank again.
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

        writer = self.mount_a.run_shell_payload(
            "set -e; for i in $(seq 1 2000); do echo $i > io/w$i; done; "
            "for i in $(seq 1 2000); do test $(cat io/w$i) = $i; done",
            wait=False)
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
        self.assertEqual(len(self._standby_names()), 2)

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
            f"rank 1 of file system {self.fs.name} is no longer drained; a "
            f"standby daemon will start it")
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
            f"rank 1 of file system {self.fs.name} will finish draining and "
            f"then restart")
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
        standbys = self._standby_names()
        self.assertEqual(len(standbys), 1)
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

        # Fail rank 2 with no standby, and drain it: only the next daemon of
        # the rank drains it, and that daemon goes from up:rejoin to
        # up:draining.
        self.fs.mds_stop(standby)
        self.fs.mds_fail(standby)
        self.fs.mds_stop(name2)
        self.fs.mds_fail(name2)
        self.wait_until_true(lambda: 2 in self._mdsmap()['failed'],
                             timeout=60, period=1)
        self.assertEqual(
            self._drain(2),
            f"rank 2 of file system {self.fs.name} is draining")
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

    def _mds_cache_counter(self, rank, name):
        return self.fs.rank_asok(['perf', 'dump', 'mds_cache'],
                                 rank=rank)['mds_cache'][name]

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
        """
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

    def _kill_at_end_of_drain(self, clear):
        """
        For each kill point at the end of a drain, kill the daemon of rank 2
        there. With `clear`, clear the drain before the kill. The new daemon
        of the rank finds an empty cache and requests down:drained. The rank
        never leaves "in". With the drain kept, the rank ends drained and
        held. With the drain cleared, a standby daemon starts the rank
        again.
        """
        self._setup_ranks(3)
        self._make_dir("k", files=20)
        self._pin("k", 2)
        for kill_point in range(SHUTDOWN_LOGCAP,
                                SHUTDOWN_GLOBALSNAPREALMREMOVAL + 1):
            log.info(f"kill point {kill_point}, clear {clear}")
            status = self.fs.status()
            name, gid = self._rank_name(2), self._rank_gid(2)
            self.fs.set_config("mds_kill_shutdown_at", str(kill_point),
                               rank=2, status=status)
            self._drain(2)
            if clear:
                self._clear_drain(2)

            def died():
                mdsmap = self._mdsmap()
                self.assertIn(2, mdsmap['in'])
                return self._rank_gid(2, mdsmap) != gid
            self.wait_until_true(died, timeout=180, period=0.5)
            self.delete_mds_coredump(name)
            self.fs.mds_restart(name)

            if clear:
                def started():
                    mdsmap = self._mdsmap()
                    self.assertIn(2, mdsmap['in'])
                    return (self._rank_state(2, mdsmap) == "up:active" and
                            mdsmap['drained'] == [])
                self.wait_until_true(started, timeout=DRAIN_TIMEOUT,
                                     period=0.5)
            else:
                def drained():
                    mdsmap = self._mdsmap()
                    self.assertIn(2, mdsmap['in'])
                    return self._is_drained(2, mdsmap)
                self.wait_until_true(drained, timeout=DRAIN_TIMEOUT,
                                     period=0.5)
                self._clear_drain(2)
                self._wait_rank_state(2, "up:active", timeout=120)
            # the killed daemon is back, as a standby or with a rank
            self.wait_for_daemon_start([name])
            self._wait_auth("/k", 2)
        self.mount_a.run_shell_payload("test $(cat k/f20) = 20")

    def test_kill_at_end_of_drain(self):
        self._kill_at_end_of_drain(clear=False)

    def test_kill_at_end_of_cleared_drain(self):
        self._kill_at_end_of_drain(clear=True)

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
        rank drains while another rank stops.
        """
        self._setup_ranks(4)
        self._make_dir("ra", files=40)
        # an export pin moves only a directory with an open dirfrag
        self.mount_a.run_shell_payload("mkdir rb && touch rb/keep")
        self._pin("ra", 1)
        self._pin("rb", 2)
        loops = []
        for n in range(4):
            loops.append(self.mount_a.run_shell_payload(
                f"set -e; for i in $(seq 1 150); do "
                f"for j in $(seq {n * 10 + 1} {n * 10 + 10}); do "
                f"mv ra/f$j rb/f$j; mv rb/f$j ra/f$j; done; done",
                wait=False))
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
        self.fs.set_max_mds(3)
        self._wait_drained(1)
        self.wait_until_true(lambda: 3 not in self._mdsmap()['in'],
                             timeout=DRAIN_TIMEOUT, period=1)
        self.assertTrue(self._is_drained(1))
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
        """
        self._setup_ranks(2)
        gid0 = self._rank_gid(0)
        dirs = [f"x{n}" for n in range(3)]
        for d in dirs:
            # an export pin moves only a directory with entries
            self._make_dir(d, files=1)
        script = self.mount_a.client_remote.mktemp(data=LINK_LOAD)
        for cycle in range(3):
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
            self._drain(1)
            self._wait_drained(1)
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

        # rank 0 stays up:active while it drains
        self._drain(0)
        self._wait_drain_check((
            "2 MDS ranks are draining or drained",
            [f"fs {fs} rank 0 is draining and stays up:active; run 'ceph fs "
             f"clear-drain {fs} 0' to end the drain", held]))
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
        "drained", and never as failed. Rank 0 in the draining set shows
        "active". "mds stat" counts the drained rank.
        """
        self._setup_ranks(3)
        self._drain(1)
        self._wait_drained(1)
        self._drain(0)

        def rows_of(rank):
            return [r for r in self._fs_status_rows() if r.get('rank') == rank]
        rows = self._fs_status_rows()
        log.info(f"fs status rows: {rows}")
        self.assertEqual([r['state'] for r in rows_of(1)], ["drained"])
        self.assertEqual([r['state'] for r in rows_of(0)], ["active"])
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
    The drain of rank 0. Rank 0 stays up:active while it is in the draining
    set. It splits the root directory into dirfrags with at least the bits
    of a distributed ephemeral pin, and it moves its subtrees and the
    dirfrags of the root to the other ranks. After "fs clear-drain" the
    dirfrags come back, and rank 0 merges the root into one dirfrag.
    """

    def _drain_rank0(self, watcher=None):
        """
        Drain rank 0 and wait until each root dirfrag is on another rank
        and the cluster log has the "drained" line of rank 0.
        """
        if watcher is None:
            watcher = self._watch_cluster_log()
        self._drain(0)
        self._wait_root_drained()
        self._wait_cluster_log(watcher, self.ROOT_DRAINED)
        self.assertEqual(self._rank_state(0), "up:active")

    def _wait_failover(self, rank, old_gid, timeout=180):
        self.wait_until_true(
            lambda: self._rank_state(rank) == "up:active" and
            self._rank_gid(rank) not in (None, old_gid),
            timeout=timeout, period=1)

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
        directory. Rank 0 stays up:active with the same daemon. The root is
        split into dirfrags with enough bits for the ranks, rank 0 is auth
        for no dirfrag of the root and for no other subtree with entries,
        and the cluster log has the "drained" line. After "fs clear-drain"
        the root is one dirfrag on rank 0 again.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._make_dir("sub/deep", files=10)
        gid0 = self._rank_gid(0)
        first_epoch = self._fsmap_epoch()
        writer = self.mount_a.run_shell_payload(
            "set -e; for i in $(seq 1 1000); do echo $i > io$i; "
            "echo $i > sub/io$i; done; "
            "for i in $(seq 1 1000); do test $(cat io$i) = $i; "
            "test $(cat sub/io$i) = $i; done", wait=False)
        time.sleep(2)
        self._drain_rank0()
        writer.wait()

        history = self._rank_history(0, first_epoch)
        self.assertEqual([(gid, state) for _, gid, state in history],
                         [(gid0, "up:active")])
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
        self._wait_root_merged()
        self._check_root_entries(names)

    def _split_before_export(self, failover):
        """
        Go from max_mds 1 to 3 and drain rank 0 at once. Rank 0 never sends
        the root as one dirfrag: each root dirfrag on another rank has at
        least the bits of a distributed ephemeral pin, at each poll. With
        `failover`, fail rank 0 right after the drain command.
        """
        self._setup_ranks(1)
        names = self._make_root_entries()
        watcher = self._watch_cluster_log()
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
            return self._cluster_log_has(watcher, self.ROOT_DRAINED)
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

    def test_failover_of_rank0_while_drained(self):
        """
        Fail rank 0 while it is drained. A writer in a child directory
        continues while rank 0 recovers. The root dirfrags stay on the
        other ranks, and the new daemon of rank 0 writes the "drained" line
        again. After "fs clear-drain" the root is one dirfrag on rank 0.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._drain_rank0()
        owners = self._root_owners()

        writer = self._start_progress_writer("w")
        time.sleep(3)
        watcher = self._watch_cluster_log()
        gid0 = self._rank_gid(0)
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
        # An entry of the old daemon can have a stamp from before the
        # watch, but come later: wait for an entry of the new daemon.
        self._wait_cluster_log(watcher, self.ROOT_DRAINED,
                               name=f"mds.{self._rank_name(0)}")
        time.sleep(2)
        times = self._stop_progress_writer("w", writer)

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

    def test_failover_in_middle_of_drain(self):
        """
        Fail rank 0 in the middle of the drain, when it split the root and
        still owns root dirfrags: the new daemon of rank 0 ends the drain.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        watcher = self._watch_cluster_log()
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
        self._wait_cluster_log(watcher, self.ROOT_DRAINED)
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

    def test_drain_rank0_and_rank1(self):
        """
        Rank 1 drains while rank 0 drains and rank 1 owns root dirfrags:
        rank 1 sends its root dirfrags to rank 2 and is drained. Rank 0
        stays up:active. After "fs clear-drain" of the two ranks, rank 1
        gets root dirfrags again, and then the root is one dirfrag on rank
        0.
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
        self.assertEqual(self._rank_state(0), "up:active")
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
        dirfrags of rank 2 to rank 1 and writes the "drained" line. When a
        daemon takes rank 2, rank 1 sends it the root dirfrags of its hash.
        """
        self._setup_ranks(2)
        names = self._make_root_entries()
        standbys = self._standby_names()
        self.assertEqual(len(standbys), 2)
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

    def test_export_pin_disabled(self):
        """
        With mds_bal_export_pin false, rank 0 cannot move the root dirfrags:
        the cluster log has a warning. When the option is true again, the
        drain ends.
        """
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._config_set('mds', 'mds_bal_export_pin', False)
        watcher = self._watch_cluster_log()
        self._drain(0)
        self._wait_cluster_log(
            watcher, "mds.0 cannot move the dirfrags of / while "
                     "mds_bal_export_pin is false")
        self.assertNotEqual(self._root_frags(0), [])
        self.config_set('mds', 'mds_bal_export_pin', True)
        self._wait_root_drained()
        self._wait_cluster_log(watcher, self.ROOT_DRAINED)
        self._check_root_entries(names)

    def test_fs_fail_and_down_with_root_dirfrags(self):
        """
        "fs fail" and "joinable true", and "fs set down true" and "down
        false", while the other ranks own the root dirfrags: the file system
        comes back with each entry. "fs set down true" clears the drain.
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
        self._wait_root_drained()
        self.mount_a.mount_wait()
        self._check_root_entries(names)
        self.mount_a.umount_wait()
        self.wait_until_true(
            lambda: all(self._session_list(rank=r) == []
                        for r in (0, 1, 2)), timeout=60, period=1)

        self.fs.set_down(True)
        self.assertEqual(self._mdsmap()['draining'], [])
        self.wait_until_true(lambda: self._mdsmap()['in'] == [],
                             timeout=DRAIN_TIMEOUT, period=1)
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

    def test_quiesce_then_drain_rank0(self):
        """
        Quiesce /a/q, then drain rank 0. The dirfrag of the root that holds
        the dentry "a" is on the path of the quiesce root: rank 0 does not
        split the root and does not export it in the hold. Writers in the
        root and in /c have no long gap. After the release rank 0 moves the
        root dirfrags to the other ranks.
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
        watcher = self._watch_cluster_log()
        self._drain(0)
        deadline = time.time() + self.HOLD
        while time.time() < deadline:
            self.assertEqual(self._root_leaves(), ["0/0"])
            self.assertEqual(self._root_frags(0), ["0x1"])
            self.assertEqual(self._rank_state(0), "up:active")
            time.sleep(2)
        t_rel = self._client_time()
        self._release("q")
        self._wait_root_drained()
        self._wait_cluster_log(watcher, self.ROOT_DRAINED)

        times = self._stop_writers(writers)
        self._check_writers(times, ["a/q/s0"], [".", "c"], t_q, t_rel)
        self._check_root_entries(names)

    def test_quiesce_while_rank0_drains(self):
        """
        Drain rank 0, and quiesce /a/q when rank 0 has split the root. The
        set reaches QUIESCED, and a writer below the quiesce root is
        blocked. In the hold rank 0 keeps the root dirfrag on the path of
        the quiesce root, the other root dirfrags leave, and a writer in /c
        has no long gap. After the release rank 0 moves the last root
        dirfrag, and the cluster log has the "drained" line.
        """
        self._setup_ranks(3)
        names = self._make_root_entries(count=40)
        self._make_dir("a/q/s0", files=20)
        self._make_dir("c", files=5)
        writers = {p: self._start_progress_writer(p) for p in ("c", "a/q/s0")}
        time.sleep(3)

        watcher = self._watch_cluster_log()
        self._drain(0)
        self.wait_until_true(lambda: self._root_frags(0) != ["0x1"],
                             timeout=120, period=0.2)
        self._quiesce("/a/q", "q")
        t_q = self._client_time()
        if self._root_frags(0) == []:
            self.skipTest("rank 0 moved all root dirfrags before the set "
                          "was QUIESCED")
        self.wait_until_true(lambda: len(self._root_frags(0)) == 1,
                             timeout=self.HOLD, period=2)
        # The root dirfrag that rank 0 keeps is the one on the path of the
        # quiesce root: the one that holds the dentry "a".
        kept = self._root_frags(0)
        self.assertEqual(kept, [self._root_frag_of(0, "a")])
        deadline = time.time() + 10
        while time.time() < deadline:
            self.assertEqual(self._root_frags(0), kept)
            self.assertEqual(self._rank_state(0), "up:active")
            time.sleep(2)
        self.assertFalse(self._cluster_log_has(watcher, self.ROOT_DRAINED))
        t_rel = self._client_time()
        self._release("q")
        self._wait_root_drained()
        self._wait_cluster_log(watcher, self.ROOT_DRAINED)

        times = self._stop_writers(writers)
        self._check_writers(times, ["a/q/s0"], ["c"], t_q, t_rel)
        self._check_root_entries(names)

    def test_drain_with_quiesce_on_other_rank(self):
        """
        A set is QUIESCED with its root on rank 0, then rank 2 drains. Rank
        2 has no metadata on the path of the set: it ends its drain in the
        hold, and its daemon is not replaced. The set stays QUIESCED, a
        writer below the root stays blocked, and the release gives
        RELEASED.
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
