"""
Tests for the caches of CInode::authority(), CDir::authority() and
CInode::find_snaprealm() (mds_cache_ancestry).

Each cached value is dropped by bumping a global generation wherever the
answer may change for a whole subtree.  A missed place fails silently: an
MDS keeps using a stale authority or snaprealm.  So every test here runs
with mds_cache_ancestry_verify, which checks every cached value against a
walk up the parents and aborts the MDS on a difference: warm the caches
deep below a directory, change what is above them, use them again, and
check that no MDS restarted.
"""

import logging
import os
import re
from textwrap import dedent

from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.cephfs.kernel_mount import KernelMount

log = logging.getLogger(__name__)

DEPTH = 8
NFILES = 20


class TestAncestryCache(CephFSTestCase):
    MDSS_REQUIRED = 2
    CLIENTS_REQUIRED = 2

    def setUp(self):
        super().setUp()
        self.config_set('mds', 'mds_cache_ancestry', 'true')
        self.config_set('mds', 'mds_cache_ancestry_verify', 'true')
        # no balancer moves or fragment changes but ours
        self.config_set('mds', 'mds_bal_fragment_dirs', 'false')
        self.fs.set_max_mds(2)
        self.status = self.fs.wait_for_daemons()
        self.gids = self._active_gids()

    def _active_gids(self):
        status = self.fs.status()
        return sorted(info['gid'] for info in status.get_ranks(self.fs.id))

    def _check_no_restart(self):
        self.assertEqual(self._active_gids(), self.gids,
                         "an MDS restarted: a cached ancestry value was stale")

    def _tree(self, top):
        """Make top/l0/../l<DEPTH-1>/c with NFILES files; return (deep, files)."""
        deep = top + "".join("/l%d" % i for i in range(DEPTH))
        self.mount_a.run_shell_payload(
            f"mkdir -p {deep}/c && "
            f"for i in $(seq 1 {NFILES}); do echo -n v1 > {deep}/c/f$i; done")
        return deep, ["%s/c/f%d" % (deep, i) for i in range(1, NFILES + 1)]

    def _warm(self, top, rounds=3):
        """stat() everything below top from both clients, a few times."""
        for m in (self.mount_a, self.mount_b):
            m.run_shell_payload(
                f"for r in $(seq 1 {rounds}); do "
                f"find {top} -exec stat {{}} + > /dev/null; done")

    def _wait_subtrees(self, test, **kwargs):
        # an export has to wait for the clients that use the subtree
        return super()._wait_subtrees(test, timeout=120, **kwargs)

    def _wait_frags(self, path, count):
        self.wait_until_equal(
            lambda: len(self.fs.rank_asok(["dirfrag", "ls", path], rank=0)),
            count, timeout=60)

    def _merge(self, path):
        """Merge the dirfrags of path into one."""
        def merged():
            if len(self.fs.rank_asok(["dirfrag", "ls", path], rank=0)) == 1:
                return True
            # dropped by the MDS, without an error, as long as the split
            # that made the dirfrags is not committed
            self.fs.rank_asok(["dirfrag", "merge", path, "0/0"], rank=0)
            return False
        self.wait_until_true(merged, timeout=60)

    def _read(self, path):
        return self.mount_a.run_shell(["cat", path]).stdout.getvalue().strip()

    def test_snaprealm_open_mid_path(self):
        """
        A snapshot half way down a warm path opens a realm there: files
        below must be found under it, and keep their data in the snapshot.
        """
        deep, files = self._tree("t1")
        self._warm("t1")
        mid = "t1/l0/l1/l2/l3"
        self.mount_a.run_shell(["mkdir", f"{mid}/.snap/s1"])
        self._warm("t1")
        self.mount_b.run_shell_payload(f"echo -n v2 > {files[0]}")
        rel = deep[len(mid):]
        self.assertEqual(self._read(f"{mid}/.snap/s1{rel}/c/f1"), "v1")
        self.assertEqual(self._read(files[0]), "v2")
        # the realm closes when its inode is trimmed, which needs the
        # clients gone, and opens again when the inode is loaded back
        self.mount_a.run_shell(["rmdir", f"{mid}/.snap/s1"])
        self.mount_a.umount_wait()
        self.mount_b.umount_wait()
        for rank in (0, 1):
            self.fs.rank_tell(["cache", "drop"], rank=rank)
        self.mount_a.mount_wait()
        self.mount_b.mount_wait()
        self._warm("t1")
        self.assertEqual(self._read(files[0]), "v2")
        self._check_no_restart()

    def test_rename_dir_across_realms(self):
        """
        A directory with dirfrags in cache, renamed under another realm:
        everything below it changes realm.
        """
        deep, files = self._tree("t2")
        self.mount_a.run_shell_payload("mkdir -p t2/x && mkdir t2/x/.snap/sx")
        self._warm("t2")
        self.mount_a.run_shell(["mv", f"{deep}/c", "t2/x/c"])
        self.mount_b.run_shell_payload("echo -n v3 > t2/x/c/f1")
        self.mount_a.run_shell(["mkdir", "t2/x/.snap/sy"])
        self.mount_b.run_shell_payload("echo -n v4 > t2/x/c/f1")
        self.assertEqual(self._read("t2/x/.snap/sy/c/f1"), "v3")
        self._warm("t2")
        # and back, out of that realm
        self.mount_a.run_shell(["mv", "t2/x/c", f"{deep}/c"])
        self._warm("t2")
        self._check_no_restart()

    def test_export_and_back(self):
        """
        Export a warm subtree to rank 1 and back while a client stats it,
        then drop to one rank, which exports everything to rank 0.
        """
        deep, files = self._tree("t3")
        self._warm("t3")
        load = self.mount_b.run_shell_payload(
            "touch /tmp/t3-run; "
            "while [ -e /tmp/t3-run ]; do find t3 -exec stat {} + > /dev/null; done",
            wait=False)
        try:
            for rank, sub in ((1, [('/t3', 1)]), (0, []), (1, [('/t3', 1)])):
                self.mount_a.setfattr("t3", "ceph.dir.pin", str(rank))
                self._wait_subtrees(sub, status=self.status, rank=1)
                self._warm("t3", rounds=1)
            # a subtree root below the exported one
            self.mount_a.setfattr("t3/l0/l1/l2", "ceph.dir.pin", "0")
            self._wait_subtrees([('/t3', 1), ('/t3/l0/l1/l2', 0)],
                                status=self.status, rank=1)
            self._warm("t3", rounds=1)
            # back to rank 0; dropping the inner pin merges its subtree
            self.mount_a.setfattr("t3", "ceph.dir.pin", "0")
            self.mount_a.setfattr("t3/l0/l1/l2", "ceph.dir.pin", "-1")
            self._wait_subtrees([], status=self.status, rank=1)
            self._warm("t3", rounds=1)
        finally:
            self.mount_b.run_shell(["rm", "-f", "/tmp/t3-run"])
            load.wait()
        self._check_no_restart()
        # shrink to one rank: rank 1 exports what it has
        self.mount_a.setfattr("t3", "ceph.dir.pin", "1")
        self._wait_subtrees([('/t3', 1)], status=self.status, rank=1)
        self._warm("t3")
        self.fs.set_max_mds(1)
        self.status = self.fs.wait_for_daemons()
        self._warm("t3")
        self.assertEqual(self._read(files[0]), "v1")

    def test_fragment_split_merge(self):
        """
        Split and merge a dirfrag whose dentries lead to warm caches: the
        dentries, and everything below them, move to another dirfrag.
        """
        self.mount_a.run_shell_payload(
            "mkdir -p t4/d && for i in $(seq 1 16); do "
            "mkdir -p t4/d/s$i/a/b && echo -n v1 > t4/d/s$i/a/b/f; done")
        self._warm("t4")
        self.fs.rank_asok(["dirfrag", "split", "/t4/d", "0/0", "2"], rank=0)
        self._wait_frags("/t4/d", 4)
        self._warm("t4")
        self._merge("/t4/d")
        self._warm("t4")
        self.assertEqual(self._read("t4/d/s7/a/b/f"), "v1")
        self._check_no_restart()

    def test_toggle_under_load(self):
        """
        Turning mds_cache_ancestry off and on at runtime drops every cached
        value.
        """
        self._tree("t5")
        self._warm("t5")
        for v in ("false", "true", "false", "true"):
            self.config_set('mds', 'mds_cache_ancestry', v)
            self.mount_a.setfattr("t5", "ceph.dir.pin",
                                  "1" if v == "false" else "0")
            self._wait_subtrees([('/t5', 1)] if v == "false" else [],
                                status=self.status, rank=1)
            self._warm("t5", rounds=1)
        self._check_no_restart()

    # Make a directory inside the one made before it, with relative paths, so
    # that PATH_MAX does not limit the depth; print the seconds taken for each
    # step of 1000.  Then go back up, removing them.
    CHAIN = dedent("""
        import os, sys, time
        top, depth, name, remove = {top!r}, {depth}, 'n' * {namelen}, {remove}
        os.makedirs(top, exist_ok=True)
        os.chdir(top)
        def steps(op, n):
            out = []
            t = time.time()
            for i in range(1, n + 1):
                op()
                if i % 1000 == 0:
                    out.append(round(time.time() - t, 2))
                    t = time.time()
            return out
        def down():
            os.mkdir(name)
            os.chdir(name)
        def up():
            os.chdir('..')
            os.rmdir(name)
        print('mkdir', *steps(down, depth))
        if remove:
            print('rmdir', *steps(up, depth))
        """)

    def _chain(self, mount, top, depth, namelen=60, remove=True):
        # vstart.sh turns this on: a subtree map after every event, so that
        # each event journals all the parents again
        self.run_ceph_cmd('tell', 'mds.*', 'config', 'set',
                          'mds_debug_subtrees', 'false')
        script = self.CHAIN.format(top=os.path.join(mount.hostfs_mntpt, top),
                                   depth=depth, namelen=namelen, remove=remove)
        out = mount.run_python(script, timeout=1800)
        log.info("chain of %d: %s", depth, out)
        return {line.split()[0]: [float(x) for x in line.split()[1:]]
                for line in out.splitlines()}

    def _skip_old_kernel(self):
        """
        Before Linux 6.13 the kernel client loops forever in
        ceph_mdsc_build_path() when it opens, or removes something in, a
        directory whose path is longer than PATH_MAX.
        """
        for m in (self.mount_a, self.mount_b):
            if not isinstance(m, KernelMount):
                continue
            release = m.client_remote.sh('uname -r').strip()
            version = re.match(r'(\d+)\.(\d+)', release)
            if tuple(int(x) for x in version.groups()) < (6, 13):
                self.skipTest(f"kernel {release} hangs on paths > PATH_MAX")

    def test_deep_chain(self):
        """
        Directories made each inside the one before.  Some of the cost of a
        mkdir still grows with the depth, as it locks every parent, but it
        must not grow as if every parent was visited many times.
        """
        # The suites use 20, which logs a line for every parent: that would
        # be most of the time measured here.
        self.run_ceph_cmd('tell', 'mds.*', 'config', 'set', 'debug_mds', '1')
        self.addCleanup(self.run_ceph_cmd, 'tell', 'mds.*', 'config', 'unset',
                        'debug_mds')
        self.config_set('mds', 'mds_cache_ancestry_verify', 'false')
        times = self._chain(self.mount_a, "t6", 4000, remove=False)['mkdir']
        self.assertLess(times[-1], 10 * times[0] + 1,
                        "mkdir takes too long in a deep directory")
        self._check_no_restart()

    def test_chain_failover(self):
        """
        A deep chain that goes over to the other rank half way down, still in
        cache when each of the ranks fails, and longer afterwards.
        """
        self._skip_old_kernel()
        self.config_set('mds', 'mds_cache_ancestry_verify', 'false')
        name = "n" * 60
        self._chain(self.mount_a, "t9", 1000, remove=False)
        self.mount_a.setfattr(f"t9/{name}", "ceph.dir.pin", "1")
        self._wait_subtrees([(f"/t9/{name}", 1)], status=self.status, rank=1)
        for rank in (0, 1):
            self.fs.rank_fail(rank=rank)
            self.status = self.fs.wait_for_daemons()
            self._chain(self.mount_a, f"t9/{name}/r{rank}", 1000, remove=False)
        n = self.mount_a.run_shell_payload(
            "find t9 -mindepth 1 -type d | wc -l").stdout.getvalue()
        self.assertEqual(int(n), 3002)

    def test_path_caps(self):
        """
        A client that may only write below one path: checked with the start
        of the path of an inode, also far below it, for a directory whose
        name only starts like it, and for a file already unlinked.
        """
        self._skip_old_kernel()
        self.mount_a.run_shell_payload(
            "mkdir -p t10/a t10/ab && chmod 777 t10/a t10/ab")
        keyring = self.fs.authorize('ancestry', (('/', 'r'), ('/t10/a', 'rw')))
        path = self.mount_b.client_remote.mktemp(data=keyring)
        self.mount_b.remount(client_id='ancestry', client_keyring_path=path,
                             cephfs_mntpt='/')
        script = dedent("""
            import errno, os
            def denied(op, *args):
                try:
                    op(*args)
                except OSError as e:
                    assert e.errno in (errno.EACCES, errno.EPERM), e
                else:
                    raise RuntimeError('%s%s was allowed' % (op.__name__, args))
            top = {top!r}
            denied(os.mkdir, top + '/ab/x')
            denied(os.mkdir, top + '/x')
            os.chdir(top + '/a')
            # beyond PATH_MAX
            for i in range(200):
                os.mkdir('n' * 60)
                os.chdir('n' * 60)
            fd = os.open('f', os.O_CREAT | os.O_RDWR, 0o644)
            os.unlink('f')
            os.fchmod(fd, 0o600)
            os.close(fd)
            for i in range(200):
                os.chdir('..')
                os.rmdir('n' * 60)
            """)
        self.mount_b.run_python(
            script.format(top=os.path.join(self.mount_b.hostfs_mntpt, "t10")))
        self._check_no_restart()

    def _loads(self, *paths):
        """The popularity of the dirfrags of these paths."""
        def total(v):
            if isinstance(v, dict):
                return (float(v["value"]) if "value" in v else
                        sum(total(x) for x in v.values()))
            return sum(total(x) for x in v)
        # The client has its replies before the MDS has journaled the mkdirs
        # and the rename, and only then are they in what is dumped.
        self.fs.rank_asok(["flush", "journal"], rank=0)
        dirs = self.fs.rank_asok(["dump", "loads"], rank=0)["dirfrags"]
        loads = {p: 0.0 for p in paths}
        for d in dirs:
            if d["path"] in loads:
                loads[d["path"]] += total(d["pop_nested"])
        return [loads[p] for p in paths]

    def test_popularity(self):
        """
        The popularity of a directory goes along when it is renamed, also what
        was not added to its parents yet: none of it is left behind, taken
        away twice, or added twice.
        """
        self.config_set('mds', 'mds_bal_pop_interval', '3600')
        # an MDS reads this one when it takes a rank
        self.config_set('mds', 'mds_decay_halflife', '3600')
        self.fs.rank_fail(rank=0)
        self.status = self.fs.wait_for_daemons()
        self.gids = self._active_gids()
        self.mount_a.run_shell_payload("mkdir -p t11/a/d/s t11/b")
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 200); do mkdir t11/a/d/s/$i; done")
        a, d = self._loads("/t11/a", "/t11/a/d")
        self.assertGreater(d, 100)
        self.assertGreaterEqual(a, 0.95 * d)
        # these are pending when the rename is done
        self.mount_a.run_shell_payload(
            "for i in $(seq 201 400); do mkdir t11/a/d/s/$i; done; "
            "mv t11/a/d t11/b/d")
        a, b, d = self._loads("/t11/a", "/t11/b", "/t11/b/d")
        log.info(f"popularity: a {a} b {b} d {d}")
        self.assertGreater(d, 200)
        self.assertGreater(a, -0.05 * d)
        self.assertLess(a, 0.25 * d)
        self.assertGreater(b, 0.95 * d)
        self.assertLess(b, 1.25 * d)
        self._check_no_restart()

    def test_chain_verified(self):
        """
        The same, less deep, with every cached value checked, below a
        snapshot, and with the balancer adding up popularity.
        """
        self._skip_old_kernel()
        self.mount_a.run_shell_payload("mkdir -p t7/a && mkdir t7/.snap/s1")
        self._chain(self.mount_a, "t7/a", 1000)
        self._chain(self.mount_a, "t7/a", 1000, remove=False)
        self.mount_a.run_shell(["mkdir", "t7/a/.snap/s2"])
        self.mount_a.run_shell(["mv", "t7/a", "t7/b"])
        self._chain(self.mount_a, "t7/b/" + "n" * 60 + "/c", 500)
        self.fs.rank_asok(["dump", "loads"], rank=0)
        self.mount_a.run_shell(["rmdir", "t7/b/.snap/s2"])
        self._check_no_restart()

    def test_rename_and_mkdir(self):
        """
        Rename directories while others are made below them: the journal has
        to have what replay needs, also when the rename is not committed yet.
        """
        self.mount_a.run_shell_payload(
            "mkdir -p t8/x/d/e t8/z/y/w && setfattr -n ceph.dir.pin -v 1 t8/z")
        self._wait_subtrees([('/t8/z', 1)], status=self.status, rank=1)
        self.mount_a.run_shell_payload(
            "touch t8/z/y/w/f && setfattr -n ceph.dir.pin -v 0 t8/z/y")
        # x and y are in two subtrees of rank 0, so no other rank takes part
        # in the renames, and they are replied to before they are committed
        self._wait_subtrees([('/t8/z', 1), ('/t8/z/y', 0)],
                            status=self.status, rank=1)
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 100); do "
            "mv t8/x/d t8/z/y/d; mkdir -p t8/z/y/d/e/$i/f; "
            "mv t8/z/y/d t8/x/d; mkdir -p t8/x/d/e/$i/g; done")
        self._check_no_restart()
        for rank in (0, 1):
            self.fs.rank_fail(rank=rank)
            self.status = self.fs.wait_for_daemons()
        n = self.mount_a.run_shell_payload(
            "find t8/x/d/e -mindepth 2 -type d | wc -l").stdout.getvalue()
        self.assertEqual(int(n), 200)
