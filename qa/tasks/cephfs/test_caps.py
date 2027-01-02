import time

from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.cephfs.fuse_mount import FuseMount

# Cap bit values from src/include/ceph_fs.h (FILE_* shifted by CEPH_CAP_SFILE=8)
CEPH_CAP_FILE_SHARED = 1 << 8   # Fs = 256
CEPH_CAP_FILE_RD = 8 << 8       # Fr = 2048
CEPH_CAP_FILE_LAZYIO = 128 << 8 # Fl = 32768


class TestCaps(CephFSTestCase):
    CLIENTS_REQUIRED = 2

    def _require_fuse(self):
        if not isinstance(self.mount_a, FuseMount):
            self.skipTest("requires ceph-fuse admin socket")
        if not isinstance(self.mount_b, FuseMount):
            self.skipTest("requires ceph-fuse admin socket on both clients")

    def _wait_satisfied(self, mount, path, mask, timeout=30):
        """Request caps via asok and wait until issued mask is satisfied."""
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            last = mount.admin_socket(['getattr', path, str(mask)])
            if last.get('return_code', -1) == 0 and last.get('satisfied'):
                return last
            time.sleep(0.5)
        self.fail(f"caps {mask:#x} not satisfied for {path}: {last}")

    def test_asok_getattr_requests_file_shared(self):
        """
        asok getattr should request Fs on a path without using a Linux getattr.
        """
        self._require_fuse()

        filename = "file_fs"
        self.mount_a.run_shell(["touch", filename])

        # Fs via asok on client A
        out = self._wait_satisfied(self.mount_a, f"/{filename}",
                                   CEPH_CAP_FILE_SHARED)
        self.assertIn("Fs", out["issued_caps"])
        self.assertTrue(out["issued_caps_hex"] & CEPH_CAP_FILE_SHARED)

        # Same shared cap can also be held by client B
        out_b = self._wait_satisfied(self.mount_b, f"/{filename}",
                                     CEPH_CAP_FILE_SHARED)
        self.assertIn("Fs", out_b["issued_caps"])
        self.assertTrue(out_b["issued_caps_hex"] & CEPH_CAP_FILE_SHARED)

    def test_asok_getattr_requests_file_rd(self):
        """
        asok getattr should request Fr (FILE_RD) on a path.
        """
        self._require_fuse()

        filename = "file_fr"
        self.mount_a.run_shell(["touch", filename])
        # Ensure path is visible on mount_b
        self.mount_b.run_shell(["ls", filename])

        out = self._wait_satisfied(self.mount_a, f"/{filename}",
                                   CEPH_CAP_FILE_RD)
        self.assertTrue(out["issued_caps_hex"] & CEPH_CAP_FILE_RD)
        # ceph.caps xattr should also reflect Fr
        caps = self.mount_a.getfattr(filename, "ceph.caps")
        self.assertIn("r", caps)

    def test_asok_getattr_lazyio_two_clients(self):
        """
        Both clients can request Fl (LAZYIO) via asok without Linux ioctl.
        """
        self._require_fuse()

        filename = "file_fl"
        self.mount_a.run_shell(["touch", filename])
        self.mount_b.run_shell(["ls", filename])

        out_a = self._wait_satisfied(self.mount_a, f"/{filename}",
                                     CEPH_CAP_FILE_LAZYIO)
        self.assertTrue(out_a["issued_caps_hex"] & CEPH_CAP_FILE_LAZYIO)

        out_b = self._wait_satisfied(self.mount_b, f"/{filename}",
                                     CEPH_CAP_FILE_LAZYIO)
        self.assertTrue(out_b["issued_caps_hex"] & CEPH_CAP_FILE_LAZYIO)

        # A should still retain Fl
        caps_a = self.mount_a.getfattr(filename, "ceph.caps")
        self.assertIn("l", caps_a)
