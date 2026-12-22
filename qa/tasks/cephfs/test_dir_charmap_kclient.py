"""
Charmap tests for the kernel client.

The kernel client does not apply charmaps (case folding, normalization or
encoding checks), so the MDS must refuse it new names in a directory that has
a charmap, and refuse it a session when charmap is a required client feature.
Linux 7.1 and later set CephFS feature bit 22, which the MDS reads as
CEPHFS_FEATURE_CHARMAP, so these tests also check that the MDS ignores that
bit from kernel clients.

test_dir_charmap covers ceph-fuse. These tests run only with a kernel mount.
"""

import logging

from teuthology.exceptions import CommandFailedError
from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.cephfs.kernel_mount import KernelMount

log = logging.getLogger(__name__)

CEPHFS_FEATURE_CHARMAP = 22


class TestCharMapKernel(CephFSTestCase):
    CLIENTS_REQUIRED = 1
    MDSS_REQUIRED = 1

    def setUp(self):
        super().setUp()
        if not isinstance(self.mount_a, KernelMount):
            self.skipTest("requires a kernel mount")

    def _log_kernel_sessions(self):
        for s in self.fs.rank_tell(["session", "ls"]):
            md = s.get("client_metadata", {})
            if "kernel_version" not in md:
                continue
            bits = md.get("client_features", {}).get("feature_bits", "0x0")
            charmap = (int(bits, 16) >> CEPHFS_FEATURE_CHARMAP) & 1
            log.info("kernel session %s: kernel_version=%s features=%s "
                     "(bit %d %s)", s["id"], md["kernel_version"], bits,
                     CEPHFS_FEATURE_CHARMAP, "set" if charmap else "clear")

    def _expect_eperm(self, cmd):
        p = self.mount_a.run_shell_payload(cmd, wait=False)
        try:
            p.wait()
        except CommandFailedError:
            self.assertIn("Operation not permitted", p.stderr.getvalue())
        else:
            self.fail(f"should fail with EPERM: {cmd}")

    def test_kclient_charmap_eperm(self):
        """
        That a kernel client cannot add names to a directory with a charmap.
        """

        # With async dirops (nowsync, the kernel's default) a create can
        # return before the MDS has refused it. Mount with wsync, so that
        # each command gets the MDS's EPERM.
        self.mount_a.umount_wait()
        self.mount_a.mount_wait(mntopts=["wsync"])

        self.mount_a.run_shell_payload("mkdir ci utf8 plain && touch plain/f1")
        self.mount_a.setfattr("ci/", "ceph.dir.casesensitive", "0")
        self.mount_a.setfattr("utf8/", "ceph.dir.encoding", "utf8")
        self._log_kernel_sessions()

        # dd and not touch: touch(1) can hide an EPERM from open(2) behind
        # the error of its utimensat(2)
        cmds = [
          "dd if=/dev/zero of=ci/README bs=4k count=1",
          "mkdir ci/READMEDIR",
          "ln -s . ci/link",
          "ln plain/f1 ci/f1",
          "mv plain/f1 ci/f1",
          "mkfifo ci/FIFO",
          # a regular file made with mknod(2), not open(2). No single quotes:
          # run_shell_payload() puts the command in them
          'python3 -c "import os, sys; os.mknod(sys.argv[1])" ci/REG',
          "dd if=/dev/zero of=utf8/name bs=4k count=1",
        ]
        for cmd in cmds:
            self._expect_eperm(cmd)

        # nothing was added, and the directory without a charmap still works
        self.assertEqual(self.mount_a.ls("ci"), [])
        self.assertEqual(self.mount_a.ls("utf8"), [])
        self.mount_a.run_shell_payload("touch plain/README && mv plain/f1 plain/f2")
        self.assertEqual(sorted(self.mount_a.ls("plain")), ["README", "f2"])

    def test_kclient_required_charmap(self):
        """
        That a kernel client cannot mount when charmap is a required client
        feature.
        """

        self.mount_a.umount_wait()
        self.fs.required_client_features("add", "charmap")
        try:
            mount_err = self.mount_a.mount(check_status=False)
            mounted = self.mount_a.is_mounted()
            if mounted:
                self._log_kernel_sessions()
                self.mount_a.umount_wait()
        finally:
            self.fs.required_client_features("rm", "charmap")
        self.assertIsNotNone(mount_err, "kernel mount should fail")
        self.assertFalse(mounted, "kernel mount should fail")
        self.mount_a.mount_wait()
