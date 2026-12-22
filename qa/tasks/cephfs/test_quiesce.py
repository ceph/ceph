import errno
import json
import logging
import os
import re
import secrets
import tempfile
import time
import unittest
from io import StringIO
import os.path
from time import sleep

from teuthology.contextutil import safe_while
from teuthology.exceptions import CommandFailedError

from tasks.ceph_test_case import TestTimeoutError
from tasks.cephfs.cephfs_test_case import CephFSTestCase

log = logging.getLogger(__name__)

INODE_RE = re.compile(r'\[inode 0x([0-9a-fA-F]+)')
CAP_RE = re.compile(r'(p)?(A[sx]+)?(L[sx]+)?(X[sx]+)?(F[sxrwcbl]+)?')
FP_RE = re.compile(r'fp=#0x([0-9a-fA-F]+)(\S*)')

# MDS uses linux defines:
S_IFMT   = 0o0170000
S_IFSOCK =  0o140000
S_IFLNK  =  0o120000
S_IFREG  =  0o100000
S_IFBLK  =  0o060000
S_IFDIR  =  0o040000
S_IFCHR  =  0o020000
S_IFIFO  =  0o010000
S_ISUID  =  0o004000
S_ISGID  =  0o002000
S_ISVTX  =  0o001000

class QuiesceTestCase(CephFSTestCase):
    """
    Test case for quiescing subvolumes.
    """

    CLIENTS_REQUIRED = 2
    MDSS_REQUIRED = 1

    QUIESCE_SUBVOLUME = "subvol_quiesce"

    def setUp(self):
        super().setUp()
        self.config_set('mds', 'debug_mds', '25')
        self.config_set('mds', 'mds_cache_quiesce_splitauth', 'true')
        self.run_ceph_cmd(f'fs subvolume create {self.fs.name} {self.QUIESCE_SUBVOLUME} --mode=777')
        p = self.run_ceph_cmd(f'fs subvolume getpath {self.fs.name} {self.QUIESCE_SUBVOLUME}', stdout=StringIO())
        self.mntpnt = p.stdout.getvalue().strip()
        self.subvolume = self.mntpnt
        self.splitauth = True
        self.archive = os.path.join(self.ctx.archive, 'quiesce')

    def tearDown(self):
        # restart fs so quiesce commands clean up and commands are left unkillable
        self.fs.fail()
        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        super().tearDown()

    def _make_archive(self):
        log.info(f"making archive directory {self.archive}")
        try:
            os.mkdir(self.archive)
        except OSError as e:
            if e.errno != errno.EEXIST:
                raise

    def _configure_subvolume(self):
        for m in self.mounts:
            m.umount_wait()
        for m in self.mounts:
            m.update_attrs(cephfs_mntpt = self.mntpnt)
            m.mount()

    CLIENT_WORKLOAD = """
        set -ex
        pushd `mktemp -d -p .`
        cp -a /usr .
        popd
    """
    def _client_background_workload(self):
       for m in self.mounts:
           p = m.run_shell_payload(self.CLIENT_WORKLOAD, wait=False, stderr=StringIO(), timeout=1)
           m.background_procs.append(p)

    def _wait_for_quiesce_complete(self, reqid, rank=0, path=None, status=None, timeout=120):
        if path is None:
            path = self.subvolume
        if status is None:
            status = self.fs.status()
        op = None
        try:
            with safe_while(sleep=1, tries=timeout, action='wait for quiesce completion') as proceed:
                while proceed():
                    if self.fs.status().hadfailover(status):
                        raise RuntimeError("failover occurred")
                    op = self.fs.get_op(reqid, rank=rank)
                    log.debug(f"op:\n{op}")
                    self.assertEqual(op['type_data']['op_name'], 'quiesce_path')
                    if op['type_data']['flag_point'] in (self.FP_QUIESCE_COMPLETE, self.FP_QUIESCE_COMPLETE_NON_AUTH_TREE):
                        return op
        except:
            log.info(f"op:\n{op}")
            self._make_archive()
            cache = self.fs.read_cache(path, rank=rank, path=f"/tmp/mds.{rank}-cache", status=status)
            (fd, path) = tempfile.mkstemp(prefix=f"mds.{rank}-cache_", dir=self.archive)
            with os.fdopen(fd, "wt") as f:
                os.fchmod(fd, 0o644)
                f.write(f"{json.dumps(cache, indent=2)}")
                log.error(f"cache written to {path}")
            ops = self.fs.get_ops(locks=True, rank=rank, path=f"/tmp/mds.{rank}-ops", status=status)
            (fd, path) = tempfile.mkstemp(prefix=f"mds.{rank}-ops_", dir=self.archive)
            with os.fdopen(fd, "wt") as f:
                os.fchmod(fd, 0o644)
                f.write(f"{json.dumps(ops, indent=2)}")
                log.error(f"ops written to {path}")
            raise

    FP_QUIESCE_COMPLETE = 'quiesce complete'
    FP_QUIESCE_BLOCKED = 'quiesce blocked'
    FP_QUIESCE_COMPLETE_NON_AUTH = 'quiesce complete for non-auth inode'
    FP_QUIESCE_COMPLETE_NON_AUTH_TREE = 'quiesce complete for non-auth tree'
    def _verify_quiesce(self, rank=0, root=None, splitauth=None, status=None):
        if root is None:
            root = self.subvolume
        if splitauth is None:
            splitauth = self.splitauth
        if status is None:
            status = self.fs.status()

        root_inode = self.fs.read_cache(root, depth=0, rank=rank, status=status)[0]
        ops = self.fs.get_ops(locks=True, rank=rank, path=f"/tmp/mds.{rank}-ops", status=status)
        cache = self.fs.read_cache(root, rank=rank, path=f"/tmp/mds.{rank}-cache", status=status)
        try:
            return self._verify_quiesce_wrapped(rank, status, root, root_inode, ops, cache, splitauth)
        except:
            self._make_archive()
            (fd, path) = tempfile.mkstemp(prefix="cache", dir=self.archive)
            with os.fdopen(fd, "wt") as f:
                os.fchmod(fd, 0o644)
                f.write(f"{json.dumps(cache, indent=2)}")
                log.error(f"cache written to {path}")
            (fd, path) = tempfile.mkstemp(prefix="ops", dir=self.archive)
            with os.fdopen(fd, "wt") as f:
                f.write(f"{json.dumps(ops, indent=2)}")
                log.error(f"ops written to {path}")
            raise

    def _verify_quiesce_wrapped(self, rank, status, root, root_inode, ops, cache, splitauth):
        quiesce_inode_ops = {}

        count_qp = 0
        count_qi = 0
        count_qib = 0
        count_qina = 0

        for op in ops['ops']:
            try:
                type_data = op['type_data']
                flag_point = type_data['flag_point']
                op_type = type_data['op_type']
                if op_type == 'client_request' or op_type == 'peer_request':
                    continue
                op_name = type_data['op_name']
                op_description = op['description']
                if op_name == "quiesce_path":
                    self.assertIn(flag_point, (self.FP_QUIESCE_COMPLETE, self.FP_QUIESCE_COMPLETE_NON_AUTH_TREE))
                    if flag_point == self.FP_QUIESCE_COMPLETE_NON_AUTH_TREE:
                        self.assertFalse(splitauth)
                        m = FP_RE.search(op_description)
                        self.assertEqual(int(m.group(1)), 1)
                        fp = m.group(2)
                        if os.path.realpath(root) == os.path.realpath(fp):
                            self.assertFalse(root_inode['is_auth'])
                            log.debug("rank is not auth for tree and !splitauth")
                            return
                    count_qp += 1
                elif op_name == "quiesce_inode":
                    # get the inode number
                    m = FP_RE.search(op_description)
                    self.assertIsNotNone(m)
                    if len(m.group(2)) == 0:
                        ino = int(m.group(1), 16)
                    else:
                        self.assertEqual(int(m.group(1)), 1)
                        fp = m.group(2)
                        dump = self.fs.read_cache(fp, depth=0, rank=rank, status=status)
                        ino = dump[0]['ino']
                    self.assertNotIn(ino, quiesce_inode_ops)

                    self.assertIn(flag_point, (self.FP_QUIESCE_COMPLETE, self.FP_QUIESCE_BLOCKED, self.FP_QUIESCE_COMPLETE_NON_AUTH))

                    locks = type_data['locks']
                    if flag_point == self.FP_QUIESCE_BLOCKED:
                        count_qib += 1
                        self.assertEqual(locks, [])
                    elif flag_point == self.FP_QUIESCE_COMPLETE_NON_AUTH:
                        count_qina += 1
                        #self.assertEqual(len(locks), 1)
                        #lock = locks[0]
                        #lock_type = lock['lock']['type']
                        #self.assertEqual(lock_type, "iauth")
                        #object_string = lock['object_string']
                        #m = INODE_RE.match(object_string)
                        #self.assertIsNotNone(m)
                        #self.assertEqual(ino, int(m.group(1), 16))
                    else:
                        count_qi += 1
                        for lock in locks:
                            lock_type = lock['lock']['type']
                            if lock_type.startswith('i'):
                                object_string = lock['object_string']
                                m = INODE_RE.match(object_string)
                                self.assertIsNotNone(m)
                                self.assertEqual(ino, int(m.group(1), 16))
                        self.assertIsNotNone(ino)
                    quiesce_inode_ops[ino] = op
            except:
                log.error(f"op:\n{json.dumps(op, indent=2)}")
                raise

        log.info(f"qp = {count_qp}; qi = {count_qi}; qib = {count_qib}; qina = {count_qina}")

        # now verify all files in cache have an op
        visited = set()
        locks_expected = set([
          "iquiesce",
          "ipolicy",
        ])
        if not splitauth:
            locks_expected.add('iauth')
            locks_expected.add('ifile')
            locks_expected.add('ilink')
            locks_expected.add('ixattr')
        try:
            inos = set()
            for inode in cache:
                ino = inode['ino']
                auth = inode['is_auth']
                if not auth and not splitauth:
                    continue
                inos.add(ino)
            self.assertLessEqual(set(inos), set(quiesce_inode_ops.keys()))
            for inode in cache:
                ino = inode['ino']
                auth = inode['is_auth']
                if not auth and not splitauth:
                    continue
                visited.add(ino)
                self.assertIn(ino, quiesce_inode_ops.keys())
                op = quiesce_inode_ops[ino]
                type_data = op['type_data']
                flag_point = type_data['flag_point']
                try:
                    locks_seen = set()
                    lock_type = None
                    op_name = type_data['op_name']
                    for lock in op['type_data']['locks']:
                        lock_type = lock['lock']['type']
                        if lock_type == "iquiesce":
                            self.assertEqual(lock['flags'], 4)
                            self.assertEqual(lock['lock']['state'], 'lock')
                            self.assertEqual(lock['lock']['num_xlocks'], 1)
                        elif lock_type == "ipolicy":
                            self.assertEqual(lock['flags'], 1)
                            self.assertEqual(lock['lock']['state'][:4], 'sync')
                        elif lock_type in ("ifile", "iauth", "ilink", "ixattr"):
                            self.assertFalse(splitauth)
                            self.assertEqual(lock['flags'], 1)
                            self.assertEqual(lock['lock']['state'][:4], 'sync')
                        else:
                            # no other locks
                            self.assertFalse(lock_type.startswith("i"))
                        if flag_point == self.FP_QUIESCE_COMPLETE and lock_type.startswith("i"):
                            #if op_name == "quiesce_inode":
                            #    self.assertTrue(lock['object']['is_auth'])
                            locks_seen.add(lock_type)
                    try:
                        if flag_point == self.FP_QUIESCE_BLOCKED:
                            self.assertTrue(inode['quiesce_block'])
                            self.assertEqual(set(), locks_seen)
                        elif flag_point == self.FP_QUIESCE_COMPLETE_NON_AUTH:
                            self.assertFalse(inode['quiesce_block'])
                            self.assertEqual(set(), locks_seen)
                        elif flag_point == self.FP_QUIESCE_COMPLETE:
                            self.assertFalse(inode['quiesce_block'])
                            self.assertEqual(locks_expected, locks_seen)
                        else:
                            self.fail(f"unexpected flag_point: {flag_point}")
                    except:
                        log.error(f"{sorted(locks_expected)} != {sorted(locks_seen)}")
                        raise
                    if flag_point in (self.FP_QUIESCE_COMPLETE_NON_AUTH, self.FP_QUIESCE_COMPLETE):
                        for cap in inode['client_caps']:
                            issued = cap['issued']
                            m = CAP_RE.match(issued)
                            if m is None:
                                log.error(f"failed to parse client cap: {issued}")
                                self.assertIsNotNone(m)
                            g = m.groups()
                            if g[1] is not None:
                                # Ax?
                                self.assertNotIn('x', g[1])
                            if g[2] is not None:
                                # Lx?
                                self.assertNotIn('x', g[2])
                            if g[3] is not None:
                                # Xx?
                                self.assertNotIn('x', g[3])
                            if g[4] is not None:
                                # Fxw?
                                self.assertNotIn('x', g[4])
                                self.assertNotIn('w', g[4])
                except:
                    log.error(f"inode:\n{json.dumps(inode, indent=2)}")
                    log.error(f"op:\n{json.dumps(op, indent=2)}")
                    log.error(f"lock_type: {lock_type}")
                    raise
            if count_qp == 1:
                self.assertEqual(visited, quiesce_inode_ops.keys())
        except:
            log.error(f"cache:\n{json.dumps(cache, indent=2)}")
            log.error(f"ops:\n{json.dumps(quiesce_inode_ops, indent=2)}")
            raise

        # check request/cap count is stopped
        # count inodes under /usr and count subops!

    def quiesce_and_verify(self, path, timeout=120):
        J = self.fs.rank_tell("quiesce", "path", path)
        log.debug(f"{J}")
        reqid = self._reqid_tostr(J['op']['reqid'])
        self._wait_for_quiesce_complete(reqid, timeout=timeout)
        self._verify_quiesce(root=path)
        return reqid

    def _quiesce_in_time(self, path, timeout, rank=0):
        """
        Quiesce the path and fail if the quiesce is not complete in
        `timeout` seconds. Return the reqid of the quiesce op.

        Do not use --await: the command does not return before the quiesce
        is complete. At the timeout, save the cache and the ops of the MDS
        in the archive, then kill the quiesce op.
        """
        start = time.time()
        J = self.fs.rank_tell(["quiesce", "path", path], rank=rank)
        reqid = self._reqid_tostr(J['op']['reqid'])
        while True:
            try:
                op = self.fs.get_op(reqid, rank=rank)['type_data']
            except CommandFailedError as e:
                # A quiesce op that ends with an error leaves the op list.
                self.fail(f"quiesce of {path} is not complete: "
                          f"op get {reqid} failed: {e}")
            elapsed = time.time() - start
            if op['flag_point'] == self.FP_QUIESCE_COMPLETE:
                break
            if elapsed > timeout:
                log.info(f"op:\n{op}")
                try:
                    self._make_archive()
                    status = self.fs.status()
                    cache = self.fs.read_cache(path, rank=rank, path=f"/tmp/mds.{rank}-cache", status=status)
                    (fd, fpath) = tempfile.mkstemp(prefix=f"mds.{rank}-cache_", dir=self.archive)
                    with os.fdopen(fd, "wt") as f:
                        os.fchmod(fd, 0o644)
                        f.write(f"{json.dumps(cache, indent=2)}")
                        log.error(f"cache written to {fpath}")
                    ops = self.fs.get_ops(locks=True, rank=rank, path=f"/tmp/mds.{rank}-ops", status=status)
                    (fd, fpath) = tempfile.mkstemp(prefix=f"mds.{rank}-ops_", dir=self.archive)
                    with os.fdopen(fd, "wt") as f:
                        os.fchmod(fd, 0o644)
                        f.write(f"{json.dumps(ops, indent=2)}")
                        log.error(f"ops written to {fpath}")
                except Exception:
                    # Do not hide the timeout behind an error of the dump.
                    log.exception("cannot save the cache and the ops")
                self.fs.kill_op(reqid, rank=rank)
                self.fail(f"quiesce of {path} is not complete after "
                          f"{elapsed:.0f}s: {op['flag_point']}")
            time.sleep(0.5)
        log.info(f"quiesce of {path} took {elapsed:.1f}s")
        self.assertEqual(op['result'], 0)
        return reqid

class TestQuiesce(QuiesceTestCase):
    """
    Single rank functional tests.
    """

    def test_quiesce_path_workload(self):
        """
        That a quiesce op can be created and verified while a workload is running.
        """

        self._configure_subvolume()
        self._client_background_workload()

        sleep(secrets.randbelow(30)+10)

        J = self.fs.rank_tell(["quiesce", "path", self.subvolume])
        reqid = self._reqid_tostr(J['op']['reqid'])
        self._wait_for_quiesce_complete(reqid)

        self._verify_quiesce()

    def test_quiesce_path_snap(self):
        """
        That a snapshot can be taken on a quiesced subvolume.
        """

        self._configure_subvolume()
        self._client_background_workload()

        sleep(secrets.randbelow(30)+10)

        J = self.fs.rank_tell(["quiesce", "path", self.subvolume])
        reqid = self._reqid_tostr(J['op']['reqid'])
        self._wait_for_quiesce_complete(reqid)

        #path = os.path.normpath(os.path.join(self.mntpnt, ".."))
        #p = self.fs.run_client_payload(f"mkdir {path}/.snap/foo && ls {path}/.snap/", stdout=StringIO())
        #p = self.mount_a.run_shell_payload(f"mkdir ../.snap/foo && ls ../.snap/", stdout=StringIO())
        self.run_ceph_cmd(f'fs subvolume snapshot create {self.fs.name} {self.QUIESCE_SUBVOLUME} foo')
        p = self.run_ceph_cmd(f'fs subvolume snapshot ls {self.fs.name} {self.QUIESCE_SUBVOLUME}', stdout=StringIO())
        log.debug(f"{p.stdout.getvalue()}")

    def test_quiesce_path_create(self):
        """
        That a quiesce op can be created and verified.
        """

        J = self.fs.rank_tell(["quiesce", "path", self.subvolume])
        reqid = self._reqid_tostr(J['op']['reqid'])
        self._wait_for_quiesce_complete(reqid)
        self._verify_quiesce()

    def test_quiesce_path_kill(self):
        """
        That killing a quiesce op also kills its subops
        ("quiesce_inode").
        """

        J = self.fs.rank_tell(["quiesce", "path", self.subvolume])
        reqid = self._reqid_tostr(J['op']['reqid'])
        self._wait_for_quiesce_complete(reqid)
        self._verify_quiesce()
        ops = self.fs.get_ops()
        quiesce_inode = 0
        for op in ops['ops']:
            op_name = op['type_data'].get('op_name', None)
            if op_name == "quiesce_inode":
                quiesce_inode += 1
        log.debug(f"there are {quiesce_inode} quiesce_path_inode requests")
        self.assertLess(0, quiesce_inode)
        J = self.fs.kill_op(reqid)
        log.debug(f"{J}")
        ops = self.fs.get_ops()
        for op in ops['ops']:
            op_name = op['type_data'].get('op_name', None)
            self.assertNotIn(op_name, ('quiesce_path', 'quiesce_inode'))

    def test_quiesce_path_release(self):
        """
        That killing the quiesce op properly releases the subvolume so that
        client IO proceeds.
        """

        self._configure_subvolume()
        self._client_background_workload()

        P = self.fs.rank_tell(["ops"])
        log.debug(f"{P}")

        J = self.fs.rank_tell(["quiesce", "path", self.subvolume])
        reqid = self._reqid_tostr(J['op']['reqid'])
        self._wait_for_quiesce_complete(reqid)

        P = self.fs.rank_tell(["ops"])
        log.debug(f"{P}")

        self.fs.kill_op(reqid)

        P = self.fs.rank_tell(["perf", "dump"])
        log.debug(f"{P}")
        requests = P['mds']['request']
        replies = P['mds']['reply']
        grants = P['mds']['ceph_cap_op_grant']

        def resumed():
            P = self.fs.rank_tell(["perf", "dump"])
            log.debug(f"{P}")
            try:
                self.assertLess(requests, P['mds']['request'])
                self.assertLess(replies, P['mds']['reply'])
                self.assertLess(grants, P['mds']['ceph_cap_op_grant'])
                return True
            except AssertionError:
                return False

        self.wait_until_true(resumed, 60)

        P = self.fs.rank_tell(["ops"])
        log.debug(f"{P}")

    def test_quiesce_path_link_terminal(self):
        """
        That quiesce on path with an terminal link quiesces just the link inode
        """

        self._configure_subvolume()

        self.mount_a.run_shell_payload("mkdir -p dir/")
        self.mount_a.write_file("dir/afile", "I'm a file")
        self.mount_a.run_shell_payload("ln -s dir symlink_to_dir")
        path = self.mount_a.cephfs_mntpt + "/symlink_to_dir"

        # MDS doesn't treat symlinks differently from regular inodes,
        # so quiescing one is allowed
        self.quiesce_and_verify(path)

        # however, this also means that the directory this symlink points to isn't quiesced
        ops = self.fs.get_ops()
        quiesce_inode = 0
        for op in ops['ops']:
            op_name = op['type_data'].get('op_name', None)
            if op_name == "quiesce_inode":
                quiesce_inode += 1
        self.assertEqual(1, quiesce_inode)

    def test_quiesce_path_link_intermediate(self):
        """
        That quiesce on path with an intermediate link fails with ENOTDIR.
        """

        self._configure_subvolume()

        self.mount_a.run_shell_payload("ln -s ../../.. _nogroup")
        path = self.mount_a.cephfs_mntpt + "/_nogroup/" + self.QUIESCE_SUBVOLUME

        J = self.fs.rank_tell(["quiesce", "path", path, '--await'], check_status=False)
        log.debug(f"{J}")
        self.assertEqual(J['op']['result'], -20) # ENOTDIR: path_traverse: the intermediate link is not a directory

    def test_quiesce_path_notsubvol(self):
        """
        That quiesce on a directory under a subvolume is valid.
        """

        self._configure_subvolume()

        self.mount_a.run_shell_payload("mkdir dir")
        path = self.mount_a.cephfs_mntpt + "/dir"

        J = self.fs.rank_tell(["quiesce", "path", path, '--await'], check_status=False)
        reqid = self._reqid_tostr(J['op']['reqid'])
        self._wait_for_quiesce_complete(reqid, path=path)
        self._verify_quiesce(root=path)

    def test_quiesce_path_regfile(self):
        """
        That quiesce on a regular file is possible.
        """

        self._configure_subvolume()

        self.mount_a.run_shell_payload("touch file")
        path = self.mount_a.cephfs_mntpt + "/file"

        J = self.fs.rank_tell(["quiesce", "path", path, '--await'], check_status=False)
        log.debug(f"{J}")
        self.assertEqual(J['op']['result'], 0)

    def test_quiesce_path_dup(self):
        """
        That two identical quiesce ops will result in one failing with
        EINPROGRESS.
        """

        self._configure_subvolume()

        op1 = self.fs.rank_tell(["quiesce", "path", self.subvolume], check_status=False)['op']
        op1_reqid = self._reqid_tostr(op1['reqid'])
        op2 = self.fs.rank_tell(["quiesce", "path", self.subvolume, '--await'], check_status=False)['op']
        op1 = self.fs.get_op(op1_reqid)['type_data'] # for possible dup result
        log.debug(f"op1 = {op1}")
        log.debug(f"op2 = {op2}")
        self.assertIn(op1['flag_point'], (self.FP_QUIESCE_COMPLETE, 'cleaned up request'))
        self.assertIn(op2['flag_point'], (self.FP_QUIESCE_COMPLETE, 'cleaned up request'))
        self.assertTrue(op1['result'] == -115 or op2['result'] == -115) # EINPROGRESS

    def test_quiesce_blocked(self):
        """
        That a file with ceph.quiesce.block is not quiesced.
        """

        self._configure_subvolume()

        self.mount_a.run_shell_payload("touch file")
        self.mount_a.setfattr("file", "ceph.quiesce.block", "1")

        J = self.fs.rank_tell(["quiesce", "path", self.subvolume, '--await'], check_status=False)
        log.debug(f"{J}")
        self.assertEqual(J['op']['result'], 0)
        self.assertEqual(J['state']['inodes_blocked'], 1)
        self._verify_quiesce(root=self.subvolume)

    def test_quiesce_slow(self):
        """
        That a subvolume is quiesced when artificially slowed down.
        """

        self.config_set('mds', 'mds_cache_quiesce_delay', '2000')
        self._configure_subvolume()
        self._client_background_workload()

        J = self.fs.rank_tell(["quiesce", "path", self.subvolume], check_status=False)
        log.debug(f"{J}")
        reqid = self._reqid_tostr(J['op']['reqid'])
        self._wait_for_quiesce_complete(reqid)
        self._verify_quiesce(root=self.subvolume)

    def test_quiesce_find(self):
        """
        That a `find` can be executed on a quiesced path.
        """

        # build a tree
        self._configure_subvolume()
        self._client_background_workload()
        sleep(secrets.randbelow(20)+10)
        for m in self.mounts:
            m.kill_background()
            m.remount() # drop all caps

        # drop cache
        self.fs.rank_tell(["cache", "drop"])

        J = self.fs.rank_tell(["quiesce", "path", self.subvolume], check_status=False)
        log.debug(f"{J}")
        reqid = self._reqid_tostr(J['op']['reqid'])
        self._wait_for_quiesce_complete(reqid)
        self._verify_quiesce(root=self.subvolume)

        p = self.fs.rank_tell("perf", "dump")
        dfc1 = p['mds']['dir_fetch_complete']

        # now try `find`
        self.mount_a.run_shell_payload('find -printf ""', timeout=300)

        p = self.fs.rank_tell("perf", "dump")
        dfc2 = p['mds']['dir_fetch_complete']
        self.assertGreater(dfc2, dfc1)

        self._wait_for_quiesce_complete(reqid)
        self._verify_quiesce(root=self.subvolume)

    def test_quiesce_dir_fragment(self):
        """
        That quiesce completes with fragmentation in the background.
        """

        # the config should cause continuous merge-split wars
        self.config_set('mds', 'mds_bal_split_size', '1') # split anything larger than one item ....
        self.config_set('mds', 'mds_bal_merge_size', '2') # and then merge if only one item ]:-}
        self.config_set('mds', 'mds_bal_split_bits', '2')

        self._configure_subvolume()

        self.mount_a.run_shell_payload("mkdir -p root/sub1")
        self.mount_a.write_file("root/sub1/file1", "I'm file 1")
        self.mount_a.run_shell_payload("mkdir -p root/sub2")
        self.mount_a.write_file("root/sub2/file2", "I'm file 2")
        
        sleep_for = 30
        log.info(f"Sleeping {sleep_for} seconds to warm up the balancer")
        time.sleep(sleep_for)

        for _ in range(30):
            sub1 = f"{self.subvolume}/root/sub1"
            log.debug(f"Quiescing {sub1}")
            # with one of the subdirs quiesced, the freezing
            # of the parent dir (root) can't complete
            op1 = self.quiesce_and_verify(sub1, timeout=15)

            sub2 = f"{self.subvolume}/root/sub2"
            log.debug(f"{sub1} quiesced: {op1}. Quiescing {sub2}")
            # despite the parent dir freezing, we should be able
            # to quiesce the other subvolume
            op2 = self.quiesce_and_verify(sub2, timeout=15)

            log.debug(f"{sub2} quiesced: {op2}. Killing the ops.")
            self.fs.kill_op(op1)
            self.fs.kill_op(op2)
            time.sleep(5)

    def _dirfrag_leaves(self, path):
        return [f['str'] for f in
                self.fs.rank_tell(["dirfrag", "ls", path], rank=0)]

    def _fragment_ops(self):
        ops = self.fs.rank_tell(["ops"], rank=0)['ops']
        return [o['description'] for o in ops
                if 'fragmentdir' in o['description']]

    def _check_not_fragmented(self, path, seconds):
        """
        For `seconds`, check that the directory has one dirfrag and that no
        fragment operation runs.
        """
        deadline = time.time() + seconds
        while time.time() < deadline:
            self.assertEqual(self._dirfrag_leaves(path), ["0/0"])
            self.assertEqual(self._fragment_ops(), [])
            time.sleep(1)

    def test_quiesce_blocks_split_on_path(self):
        """
        That the MDS does not split a directory fragment on the path of a
        quiesce root while the quiesce holds, and that lookups in the
        directory do not wait. The split happens after the release.
        """

        self.config_set('mds', 'mds_bal_split_size', '10')
        self.addCleanup(self.config_rm, 'mds', 'mds_bal_split_size')
        self.config_set('mds', 'mds_bal_merge_size', '0')
        self.addCleanup(self.config_rm, 'mds', 'mds_bal_merge_size')

        reqid = self.quiesce_and_verify(self.subvolume)
        # The quiesce root is below /volumes. The mount is the root of the
        # file system.
        # Without the fix, a split of /volumes stays in the freezing state
        # and the creates wait until the release. A process that waits in
        # FUSE does not stop on a kill, so a timeout of the command does
        # not end the wait: release the quiesce at the timeout instead.
        start = time.time()
        p = self.mount_a.run_shell_payload(
            "for i in $(seq 1 30); do touch volumes/x$i; done", wait=False,
            sudo=True)
        while not p.finished and time.time() - start < 30:
            time.sleep(1)
        if not p.finished:
            self.fs.kill_op(reqid)
            try:
                self.wait_until_true(lambda: p.finished, timeout=60,
                                     period=1)
            except TestTimeoutError:
                log.error("the creates in /volumes did not end in 60s "
                          "after the release of the quiesce")
                self.fail("the creates in /volumes waited for the quiesce "
                          "and did not end after the release")
            self.fail("the creates in /volumes waited for the release of "
                      "the quiesce")
        p.wait()
        log.info(f"30 creates in /volumes took {time.time() - start:.1f}s")
        # more than the split interval of the balancer
        deadline = time.time() + 20
        while time.time() < deadline:
            start = time.time()
            self.mount_a.run_shell_payload(
                "ls volumes > /dev/null && stat volumes/x1 > /dev/null")
            self.assertLess(time.time() - start, 5, "a lookup waited")
            self.assertEqual(self._dirfrag_leaves("/volumes"), ["0/0"])
            self.assertEqual(self._fragment_ops(), [])
            time.sleep(1)

        self.fs.kill_op(reqid)
        self.mount_a.run_shell_payload("touch volumes/y", sudo=True)
        self.wait_until_true(
            lambda: len(self._dirfrag_leaves("/volumes")) > 1, timeout=60,
            period=1)

    def test_split_command_on_quiesce_path(self):
        """
        That "dirfrag split" of a directory fragment on the path of a
        quiesce root does nothing while the quiesce holds, and splits the
        directory fragment after the release. The command does not report
        the refusal.
        """

        reqid = self.quiesce_and_verify(self.subvolume)
        self.fs.rank_tell(["dirfrag", "split", "/volumes", "0/0", "1"])
        self._check_not_fragmented("/volumes", 10)

        self.fs.kill_op(reqid)
        self.fs.rank_tell(["dirfrag", "split", "/volumes", "0/0", "1"])
        self.wait_until_true(
            lambda: len(self._dirfrag_leaves("/volumes")) == 2, timeout=30,
            period=1)

    def test_quiesce_cancels_freezing_split(self):
        """
        That a quiesce cancels the split of a directory fragment on the path
        of the quiesce root when the split is not frozen yet, and completes.

        A lock on a file in the directory keeps an auth pin, so the split
        stays in the freezing state.
        """

        self.mount_a.run_shell_payload(
            "mkdir -p d/q && for i in $(seq 1 10); do echo $i > d/f$i; "
            "echo $i > d/q/f$i; done")
        op = self.fs.rank_tell(["lock", "path", "/d/f1", "xattr:x",
                                "--await"], rank=0)
        lock_op = self._reqid_tostr(op['reqid'])
        self.fs.rank_tell(["dirfrag", "split", "/d", "0/0", "1"])
        self.wait_until_true(lambda: len(self._fragment_ops()) == 1,
                             timeout=30, period=1)
        self.assertEqual(self._dirfrag_leaves("/d"), ["0/0"])

        try:
            quiesce_op = self._quiesce_in_time("/d/q", 15)
        except AssertionError:
            # let the split continue, so that the teardown does not wait
            self.fs.kill_op(lock_op, rank=0)
            raise

        # the split was canceled: it does not happen after the lock goes
        self.fs.kill_op(lock_op, rank=0)
        try:
            self._check_not_fragmented("/d", 10)
        except AssertionError:
            # let the split continue, so that the teardown does not wait
            self.fs.kill_op(quiesce_op, rank=0)
            raise
        self.fs.kill_op(quiesce_op, rank=0)
        self.mount_a.run_shell_payload("test $(cat d/f10) = 10")

    def _split_in_two(self, path):
        """
        Split the directory in two directory fragments, and keep the MDS
        from a merge or a split by size.
        """
        for key, value in (('mds_bal_merge_size', '0'),
                           ('mds_bal_split_size', '100000')):
            self.config_set('mds', key, value)
            self.addCleanup(self.config_rm, 'mds', key)
        self.fs.rank_tell(["dirfrag", "split", path, "0/0", "1"])
        self.wait_until_true(
            lambda: len(self._dirfrag_leaves(path)) == 2 and
            self._fragment_ops() == [], timeout=30, period=1)
        return self._dirfrag_leaves(path)

    def _check_not_merged(self, path, leaves, seconds):
        """
        For `seconds`, check that the directory keeps the fragments
        `leaves` and that no fragment operation runs.
        """
        deadline = time.time() + seconds
        while time.time() < deadline:
            self.assertEqual(self._dirfrag_leaves(path), leaves)
            self.assertEqual(self._fragment_ops(), [])
            time.sleep(1)

    def test_merge_command_on_quiesce_path(self):
        """
        That "dirfrag merge" of the directory fragments on the path of a
        quiesce root does nothing while the quiesce holds, and merges them
        after the release.
        """

        leaves = self._split_in_two("/volumes")
        reqid = self.quiesce_and_verify(self.subvolume)
        self.fs.rank_tell(["dirfrag", "merge", "/volumes", "0/0"])
        self._check_not_merged("/volumes", leaves, 10)

        self.fs.kill_op(reqid)
        self.fs.rank_tell(["dirfrag", "merge", "/volumes", "0/0"])
        self.wait_until_true(
            lambda: self._dirfrag_leaves("/volumes") == ["0/0"], timeout=30,
            period=1)

    def test_quiesce_cancels_freezing_merge(self):
        """
        That a quiesce cancels the merge of directory fragments on the path
        of the quiesce root when the merge is not frozen yet, and completes.
        That the merge does not start again while the quiesce holds.

        A lock on a file in the directory keeps an auth pin, so the merge
        stays in the freezing state.

        Without the fix, the path traversal of the quiesce also cancels the
        merge, but the MDS queues the merge again. The queued merge starts
        only if the dirfrags are smaller than mds_bal_merge_size.
        """

        self.mount_a.run_shell_payload(
            "mkdir -p d/q && for i in $(seq 1 10); do echo $i > d/f$i; "
            "echo $i > d/q/f$i; done")
        leaves = self._split_in_two("/d")
        op = self.fs.rank_tell(["lock", "path", "/d/f1", "xattr:x",
                                "--await"], rank=0)
        lock_op = self._reqid_tostr(op['reqid'])
        self.fs.rank_tell(["dirfrag", "merge", "/d", "0/0"])
        self.wait_until_true(lambda: len(self._fragment_ops()) == 1,
                             timeout=30, period=1)
        self.assertEqual(self._dirfrag_leaves("/d"), leaves)
        # let a queued merge of /d start
        self.config_set('mds', 'mds_bal_merge_size', '100')

        try:
            quiesce_op = self._quiesce_in_time("/d/q", 15)
        except AssertionError:
            # let the merge continue, so that the teardown does not wait
            self.fs.kill_op(lock_op, rank=0)
            raise

        # the merge was canceled: it does not happen after the lock goes
        self.fs.kill_op(lock_op, rank=0)
        try:
            self._check_not_merged("/d", leaves, 10)
        except AssertionError:
            # let the merge continue, so that the teardown does not wait
            self.fs.kill_op(quiesce_op, rank=0)
            raise
        self.fs.kill_op(quiesce_op, rank=0)
        self.mount_a.run_shell_payload("test $(cat d/f10) = 10")

class TestQuiesceMultiRank(QuiesceTestCase):
    """
    Tests for quiescing subvolumes on multiple ranks.
    """

    MDSS_REQUIRED = 2

    CLIENT_WORKLOAD = """
        set -ex
        for ((i = 0; i < 10; ++i)); do
            (
                pushd `mktemp -d -p .`
                touch file
                sleep 5 # for export
                cp -a /usr .
                popd
            ) &
        done
        wait
    """

    def setUp(self):
        super().setUp()
        self.fs.set_max_mds(2)
        status = self.fs.wait_for_daemons()
        self.mds_map = self.fs.get_mds_map(status=status)
        self.ranks = list(range(self.mds_map['max_mds']))
        # mds_cache_quiesce_splitauth is now true by default but maintain
        # manually as well.
        self.config_set('mds', 'mds_cache_quiesce_splitauth', 'true')
        self.splitauth = True

    @unittest.skip("!splitauth")
    def test_quiesce_path_splitauth(self):
        """
        That quiesce fails (by default) if auth is split on a path.
        """

        self.config_set('mds', 'mds_cache_quiesce_splitauth', 'false')
        self._configure_subvolume()
        self.mount_a.setfattr(".", "ceph.dir.pin.distributed", "1")
        self._client_background_workload()
        self._wait_distributed_subtrees(2*2, rank="all", path=self.mntpnt)

        op = self.fs.rank_tell(["quiesce", "path", self.subvolume, '--await'], rank=0, check_status=False)['op']
        self.assertEqual(op['result'], -1) # EPERM

    def test_quiesce_drops_remote_authpins_when_done(self):
        """
        That a quiesce operation drops remote authpins after marking the node as quiesced

        It's important that a remote quiesce doesn't stall freezing ops on the auth
        """
        self._configure_subvolume()

        # create two dirs for pinning
        self.mount_a.run_shell_payload("mkdir -p pin0 pin1")
        # enable export by populating the directories
        self.mount_a.run_shell_payload("touch pin0/export_dummy pin1/export_dummy")
        # pin the files to different ranks
        self.mount_a.setfattr("pin0", "ceph.dir.pin", "0")
        self.mount_a.setfattr("pin1", "ceph.dir.pin", "1")

        # prepare the patient at rank 0
        self.mount_a.write_file("pin0/thefile", "I'm ready, doc")

        # wait for the export to settle
        self._wait_subtrees([(f"{self.mntpnt}/pin0", 0), (f"{self.mntpnt}/pin1", 1)])

        def reqid(cmd):
            J = json.loads(cmd.stdout.getvalue())
            J = J.get('type_data', J)   # for op get
            J = J.get('op', J)          # for quiesce path
                                        # lock path returns the op directly
            return self._reqid_tostr(J['reqid'])
        
        def assertQuiesceOpDone(expected_done, quiesce_op, rank):
            cmd = self.fs.run_ceph_cmd(f"tell mds.{self.fs.name}:{rank} op get {quiesce_op}", stdout=StringIO())

            J = json.loads(cmd.stdout.getvalue())
            self.assertEqual(J['type_data']['result'], 0 if expected_done else None)

        # Take the policy lock on the auth to cause a quiesce operation to request the remote authpin
        # This is needed to cause the next command to block
        cmd = self.fs.run_ceph_cmd(f"tell mds.{self.fs.name}:0 lock path {self.mntpnt}/pin0/thefile policy:x --await", stdout=StringIO())
        policy_block_op = reqid(cmd)

        # Try quiescing on the replica. This should block for the policy lock
        # As a side effect, it should take the remote authpin
        cmd = self.fs.run_ceph_cmd(f"tell mds.{self.fs.name}:1 quiesce path {self.mntpnt}/pin0/thefile", stdout=StringIO())
        quiesce_op = reqid(cmd)

        # verify the quiesce is pending
        assertQuiesceOpDone(False, quiesce_op, rank=1)

        # kill the op that holds the policy lock exclusively and verify the quiesce succeeds
        self.fs.kill_op(policy_block_op, rank=0)
        assertQuiesceOpDone(True, quiesce_op, rank=1)

        # If all is good, the ap-freeze operation below should succeed
        # despite the quiesce_op that's still active.
        # We payload this with some lock that we know shouldn't block
        # The call below will block on freezing if the quiesce failed to release
        # remote authpins, and after the lifetime elapses will return ECANCELED
        cmd = self.fs.run_ceph_cmd(f"tell mds.{self.fs.name}:1 lock path {self.mntpnt}/pin0/thefile policy:r --ap-freeze --await --lifetime 5")

    def test_request_drops_remote_authpins_when_waiting_for_quiescelock(self):
        """
        That remote authpins are dropped when the request fails to acquire the quiesce lock

        When the remote authpin is freezing, not dropping it is likely to deadlock a distributed quiesce
        """
        self._configure_subvolume()

        # create two dirs for pinning
        self.mount_a.run_shell_payload("mkdir -p pin0 pin1")
        # enable export by populating the directories
        self.mount_a.run_shell_payload("touch pin0/export_dummy pin1/export_dummy")
        # pin the files to different ranks
        self.mount_a.setfattr("pin0", "ceph.dir.pin", "0")
        self.mount_a.setfattr("pin1", "ceph.dir.pin", "1")

        # prepare the patient at rank 0
        self.mount_a.write_file("pin0/thefile", "I'm ready, doc")

        # wait for the export to settle
        self._wait_subtrees([(f"{self.mntpnt}/pin0", 0), (f"{self.mntpnt}/pin1", 1)])

        # Take the quiesce lock on the replica of the src file.
        # This is needed to cause the next command to block
        cmd = self.fs.run_ceph_cmd(f"tell mds.{self.fs.name}:1 lock path {self.mntpnt}/pin0/thefile quiesce:x --await")
        self.assertEqual(cmd.exitstatus, 0)

        # Simulate a rename by remote-auth-pin-freezing the file.
        # Also try to take the quiesce lock to cause the MDR
        # to block on quiesce with the remote authpin granted
        # Don't --await this time because we expect this to block
        cmd = self.fs.run_ceph_cmd(f"tell mds.{self.fs.name}:1 lock path {self.mntpnt}/pin0/thefile quiesce:w --ap-freeze")
        self.assertEqual(cmd.exitstatus, 0)

        # At this point, if everything works well, we should be able to
        # autpin and quiesce the file on the auth side.
        # If the op above fails to release remote authpins, then the inode
        # will still be authpin frozen, and that will disallow auth pinning the file
        # We are using a combination of --ap-dont-block and --await
        # to detect whether the file is authpinnable
        cmd = self.fs.run_ceph_cmd(f"tell mds.{self.fs.name}:0 lock path {self.mntpnt}/pin0/thefile quiesce:x --ap-dont-block --await")
        self.assertEqual(cmd.exitstatus, 0)

    def test_quiesce_authpin_wait(self):
        """
        That a quiesce_inode op with outstanding remote authpin requests can be killed.
        """

        # create two dirs for pinning
        self.mount_a.run_shell_payload("mkdir -p pin0 pin1")
        # enable export by populating the directories
        self.mount_a.run_shell_payload("touch pin0/export_dummy pin1/export_dummy")
        # pin the files to different ranks
        self.mount_a.setfattr("pin0", "ceph.dir.pin", "0")
        self.mount_a.setfattr("pin1", "ceph.dir.pin", "1")

        # prepare the patient at rank 0
        self.mount_a.write_file("pin0/thefile", "I'm ready, doc")

        # wait for the export to settle
        self._wait_subtrees([("/pin0", 0), ("/pin1", 1)])

        path = "/pin0/thefile"

        # take the policy lock on the file to cause remote authpin from the replica
        # when we get to quiescing the path
        op = self.fs.rank_tell("lock", "path", path, "policy:x", "--await", rank=0)
        policy_reqid = self._reqid_tostr(op['reqid'])

        # We need to simulate a freezing inode to have quiesce block on the authpin.
        # This can be done with authpin freeze feature, but it only works when sent from the replica.
        # We'll rdlock the policy lock, but it doesn't really matter as the quiesce won't get that far
        op = self.fs.rank_tell("lock", "path", path, "policy:r", "--ap-freeze", rank=1)
        freeze_reqid = self._reqid_tostr(op['reqid'])

        # we should quiesce the same path from the replica side to cause the remote authpin (due to file xlock)
        op = self.fs.rank_tell("quiesce", "path", path, rank=1)['op']
        quiesce_reqid = self._reqid_tostr(op['reqid'])

        def has_quiesce(*, blocked_on_remote_auth_pin):
            ops = self.fs.get_ops(locks=False, rank=1, path="/tmp/mds.1-ops")['ops']
            log.debug(ops)
            for op in ops:
                type_data = op['type_data']
                flag_point = type_data['flag_point']
                if type_data['op_name'] == "quiesce_inode":
                    if blocked_on_remote_auth_pin:
                        self.assertEqual("requesting remote authpins", flag_point)
                    return True
            return False

        # The quiesce should be pending
        self.assertTrue(has_quiesce(blocked_on_remote_auth_pin=True))

        # even after killing the quiesce op, it should still stay pending
        self.fs.kill_op(quiesce_reqid, rank=1)
        self.assertTrue(has_quiesce(blocked_on_remote_auth_pin=True))

        # first, kill the policy xlock to release the freezing request
        self.fs.kill_op(policy_reqid, rank=0)
        time.sleep(1)

        # this should have let the freezing request to progress
        op = self.fs.rank_tell("op", "get", freeze_reqid, rank=1)
        log.debug(op)
        self.assertEqual(0, op['type_data']['result'])

        # now unfreeze the inode
        self.fs.kill_op(freeze_reqid, rank=1)
        time.sleep(1)

        # the quiesce op should be gone
        self.assertFalse(has_quiesce(blocked_on_remote_auth_pin=False))

    def test_quiesce_block_file_replicated(self):
        """
        That a file inode with quiesce.block is replicated.
        """

        self._configure_subvolume()

        self.mount_a.run_shell_payload("mkdir -p dir1/dir2/dir3/dir4")

        self.fs.set_max_mds(2)
        status = self.fs.wait_for_daemons()

        self.mount_a.setfattr("dir1", "ceph.dir.pin", "1")
        self.mount_a.setfattr("dir1/dir2/dir3", "ceph.dir.pin", "0") # force dir2 to be replicated
        status = self._wait_subtrees([(self.mntpnt+"/dir1", 1), (self.mntpnt+"/dir1/dir2/dir3", 0)], status=status, rank=1)

        self.mount_a.setfattr("dir1/dir2", "ceph.quiesce.block", "1")

        ino1 = self.fs.read_cache(self.mntpnt+"/dir1/dir2", depth=0, rank=1)[0]
        self.assertTrue(ino1['quiesce_block'])
        self.assertTrue(ino1['is_auth'])
        replicas = ino1['auth_state']['replicas']
        self.assertIn("0", replicas)

        ino0 = self.fs.read_cache(self.mntpnt+"/dir1/dir2", depth=0, rank=0)[0]
        self.assertFalse(ino0['is_auth'])
        self.assertTrue(ino0['quiesce_block'])

    def test_quiesce_path_multirank(self):
        """
        That quiesce may complete with two ranks and a basic workload.
        """

        self._configure_subvolume()
        self.mount_a.setfattr(".", "ceph.dir.pin.distributed", "1")
        self._client_background_workload()
        self._wait_distributed_subtrees(2*2, rank="all", path=self.mntpnt)
        status = self.fs.status()

        sleep(secrets.randbelow(30)+10)

        p = self.mount_a.run_shell_payload("ls", stdout=StringIO())
        dirs = p.stdout.getvalue().strip().split()

        ops = []
        for d in dirs:
            path = os.path.join(self.mntpnt, d)
            for r in self.ranks:
                op = self.fs.rank_tell(["quiesce", "path", path], rank=r)['op']
                reqid = self._reqid_tostr(op['reqid'])
                log.info(f"created {reqid}")
                ops.append((r, op, path))
        for rank, op, path in ops:
            reqid = self._reqid_tostr(op['reqid'])
            log.debug(f"waiting for ({rank}, {reqid})")
            op = self._wait_for_quiesce_complete(reqid, rank=rank, path=path, status=status)
        for rank, op, path in ops:
            self._verify_quiesce(root=path, rank=rank, status=status)

    def test_quiesce_block_replicated(self):
        """
        That an inode with quiesce.block is replicated.
        """

        self._configure_subvolume()

        self.mount_a.run_shell_payload("mkdir -p dir1/dir2/dir3/dir4")

        self.fs.set_max_mds(2)
        status = self.fs.wait_for_daemons()

        self.mount_a.setfattr("dir1", "ceph.dir.pin", "1")
        self.mount_a.setfattr("dir1/dir2/dir3", "ceph.dir.pin", "0") # force dir2 to be replicated
        status = self._wait_subtrees([(self.mntpnt+"/dir1", 1), (self.mntpnt+"/dir1/dir2/dir3", 0)], status=status, rank=1)

        op = self.fs.rank_tell("lock", "path", self.mntpnt+"/dir1/dir2", "policy:r", rank=1)
        p = self.mount_a.setfattr("dir1/dir2", "ceph.quiesce.block", "1", wait=False)
        sleep(2) # for req to block waiting for xlock on policylock
        reqid = self._reqid_tostr(op['reqid'])
        self.fs.kill_op(reqid, rank=1)
        p.wait()

        ino1 = self.fs.read_cache(self.mntpnt+"/dir1/dir2", depth=0, rank=1)[0]
        self.assertTrue(ino1['quiesce_block'])
        self.assertTrue(ino1['is_auth'])
        replicas = ino1['auth_state']['replicas']
        self.assertIn("0", replicas)

        ino0 = self.fs.read_cache(self.mntpnt+"/dir1/dir2", depth=0, rank=0)[0]
        self.assertFalse(ino0['is_auth'])
        self.assertTrue(ino0['quiesce_block'])

    def test_quiesce_cancels_freezing_export(self):
        """
        That a quiesce cancels the export of a directory on the path of the
        quiesce root when the export is not frozen yet, and completes.

        A lock on a file in the directory keeps an auth pin, so the export
        stays in the freezing state.
        """

        self._configure_subvolume()
        self.mount_a.run_shell_payload(
            "mkdir -p a/q a/other && for i in $(seq 1 10); do "
            "echo $i > a/q/f$i; echo $i > a/other/f$i; done")
        a = f"{self.subvolume}/a"

        def export_states():
            states = self.fs.rank_tell(["dump_export_states"], rank=0)
            log.info(f"export states of rank 0: {states}")
            return [s['state'] for s in states if s['path'] == a]

        op = self.fs.rank_tell(["lock", "path", f"{a}/other/f1", "xattr:x",
                                "--await"], rank=0)
        lock_op = self._reqid_tostr(op['reqid'])
        self.fs.rank_tell(["export", "dir", a, "1"], rank=0)
        self.wait_until_true(lambda: export_states() == ["freezing"],
                             timeout=30, period=1)

        try:
            quiesce_op = self._quiesce_in_time(f"{a}/q", 15)
        except AssertionError:
            # let the export continue, so that the teardown does not wait
            self.fs.kill_op(lock_op, rank=0)
            raise

        # rank 0 canceled the export and keeps the directory
        self.wait_until_true(lambda: export_states() == [], timeout=30,
                             period=1)
        self.assertNotIn(a, [s['dir']['path'] for s in
                             self._get_subtrees(rank=1)
                             if s['auth_first'] == 1])
        self.fs.kill_op(lock_op, rank=0)
        self.fs.kill_op(quiesce_op, rank=0)
        self.mount_a.run_shell_payload("test $(cat a/other/f10) = 10")

    def test_quiesce_refuses_export_above_root(self):
        """
        That a rank does not start an export of a directory on the path of
        the quiesce root while a quiesce of the path is complete, and
        exports it after the quiesce op ends. The quiesce keeps an auth pin
        on each dentry of its path, so such an export cannot freeze, and
        the freeze blocks the requests in its tree.

        The test asks for the export with the "export dir" command and with
        an export pin. The balancer tries the export pin again on each
        tick, so the directory moves after the test kills the quiesce op.
        """

        self._configure_subvolume()
        self.mount_a.run_shell_payload(
            "mkdir -p a/q a/other && for i in $(seq 1 10); do "
            "echo $i > a/q/f$i; echo $i > a/other/f$i; done")
        a = f"{self.subvolume}/a"

        def export_states():
            states = self.fs.rank_tell(["dump_export_states"], rank=0)
            log.info(f"export states of rank 0: {states}")
            return [s['state'] for s in states if s['path'] == a]

        def on_rank1():
            return a in [s['dir']['path'] for s in
                         self._get_subtrees(rank=1)
                         if s['auth_first'] == 1]

        quiesce_op = self._quiesce_in_time(f"{a}/q", 15)
        try:
            self.fs.rank_tell(["export", "dir", a, "1"], rank=0)
            self.mount_a.setfattr("a", "ceph.dir.pin", "1")
            # each MDS tick tries the export pin again
            end = time.time() + 15
            while time.time() < end:
                self.assertEqual(export_states(), [])
                self.assertFalse(on_rank1())
                time.sleep(1)
            # no freeze blocks a request in the directory
            start = time.time()
            self.mount_a.run_shell_payload("touch a/other/new", timeout=30)
            self.assertLess(time.time() - start, 5)
        finally:
            self.fs.kill_op(quiesce_op, rank=0)

        self.wait_until_true(on_rank1, timeout=60, period=2)
        self.mount_a.run_shell_payload("test $(cat a/other/f10) = 10")

    # TODO: test for quiesce_counter

class TestQuiesceSplitAuth(QuiesceTestCase):
    """
    Tests for quiescing subvolumes on multiple ranks with split auth.
    """

    MDSS_REQUIRED = 2

    CLIENT_WORKLOAD = """
        set -ex
        for ((i = 0; i < 10; ++i)); do
            (
                pushd `mktemp -d -p .`
                touch file
                sleep 5 # for export
                cp -a /usr .
                popd
            ) &
        done
        wait
    """

    def setUp(self):
        super().setUp()
        self.config_set('mds', 'mds_export_ephemeral_random_max', '0.75')
        self.config_set('mds', 'mds_cache_quiesce_splitauth', 'true')
        self.splitauth = True
        self.fs.set_max_mds(2)
        status = self.fs.wait_for_daemons()
        self.mds_map = self.fs.get_mds_map(status=status)
        self.ranks = list(range(self.mds_map['max_mds']))

    def test_quiesce_path_multirank_exports(self):
        """
        That quiesce may complete with two ranks and a basic workload.
        """

        self.config_set('mds', 'mds_cache_quiesce_delay', '4000')
        self._configure_subvolume()
        self.mount_a.setfattr(".", "ceph.dir.pin.random", "0.5")
        self._client_background_workload()

        sleep(2)

        op0 = self.fs.rank_tell(["quiesce", "path", self.subvolume], rank=0, check_status=False)['op']
        op1 = self.fs.rank_tell(["quiesce", "path", self.subvolume], rank=1, check_status=False)['op']
        reqid0 = self._reqid_tostr(op0['reqid'])
        reqid1 = self._reqid_tostr(op1['reqid'])
        op0 = self._wait_for_quiesce_complete(reqid0, rank=0, timeout=300)
        op1 = self._wait_for_quiesce_complete(reqid1, rank=1, timeout=300)
        log.debug(f"op0 = {op0}")
        log.debug(f"op1 = {op1}")
        self._verify_quiesce(rank=0, splitauth=True)
        self._verify_quiesce(rank=1, splitauth=True)
