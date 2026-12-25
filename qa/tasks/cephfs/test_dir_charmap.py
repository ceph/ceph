import base64
import json
import unicodedata
from logging import getLogger

from teuthology.exceptions import CommandFailedError
from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.cephfs.mount import (
    NoSuchAttributeError,
    InvalidArgumentError,
    DirectoryNotEmptyError,
    OperationNotPermittedError,
)

log = getLogger(__name__)

class CharMapMixin:
    def check_cs(self, path, **kwargs):
        what = kwargs
        what.setdefault("casesensitive", True)
        what.setdefault("normalization", "nfd")
        what.setdefault("encoding", "utf8")
        v = self.mount_a.getfattr(path, "ceph.dir.charmap", helpfulexception=True)
        J = json.loads(v)
        log.debug("cs = %s", v)
        self.assertEqual(what, J)

class TestCharMapVxattr(CephFSTestCase, CharMapMixin):
    CLIENTS_REQUIRED = 1
    MDSS_REQUIRED = 1

    def test_cs_get_charmap_none(self):
        """
        That getvxattr for a charmap fails if not present in Inode.
        """
        self.mount_a.run_shell_payload("mkdir foo/")
        try:
            self.check_cs("foo")
        except NoSuchAttributeError:
            pass
        else:
            self.fail("should raise error")

    def test_cs_get_charmap_set(self):
        """
        That setvxattr fails for charmap.
        """
        self.mount_a.run_shell_payload("mkdir foo/")
        try:
            self.mount_a.setfattr("foo/", "ceph.dir.charmap", "0", helpfulexception=True)
        except InvalidArgumentError:
            pass
        else:
            self.fail("should raise error")

    def test_cs_set_charmap_inherited(self):
        """
        That charmap is inherited.
        """
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")
        self.mount_a.run_shell_payload("mkdir foo/bar")
        self.check_cs("foo/bar/", casesensitive=False)

    def test_cs_get_charmap_none_rm(self):
        """
        That rmvxattr actually removes the metadata from the Inode.
        """
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")
        self.mount_a.removexattr("foo/", "ceph.dir.charmap")
        try:
            self.check_cs("foo")
        except NoSuchAttributeError:
            pass
        else:
            self.fail("should raise error")

    def test_cs_get_charmap_none_dup(self):
        """
        That rmvxattr is idempotent.
        """
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")
        self.mount_a.removexattr("foo/", "ceph.dir.charmap")
        self.mount_a.removexattr("foo/", "ceph.dir.charmap")

    def test_cs_set_encoding_valid(self):
        """
        That we can set ceph.dir.encoding and check it.
        """
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.encoding", "utf16")
        self.check_cs("foo", encoding="utf16")
        self.mount_a.setfattr("foo/", "ceph.dir.encoding", "utf8")
        self.check_cs("foo", encoding="utf8")

    def test_cs_set_encoding_garbage(self):
        """
        That a garbage encoding is accepted but prevents creating any dentries.
        """
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.encoding", "garbage")
        self.check_cs("foo", encoding="garbage")
        try:
            p = self.mount_a.run_shell_payload("mkdir foo/test", wait=False)
            p.wait()
        except CommandFailedError:
            stderr = p.stderr.getvalue()
            self.assertIn("Permission denied", stderr)
        else:
            self.fail("should fail")

    def test_cs_rm_encoding(self):
        """
        That removing the encoding without any other charmappings will restore access.
        """
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.encoding", "garbage")
        self.mount_a.removexattr("foo/", "ceph.dir.encoding")
        self.check_cs("foo")
        self.mount_a.run_shell_payload("mkdir foo/test")

    def test_cs_set_insensitive_valid(self):
        """
        That we can set ceph.dir.casesensitive and check it.
        """
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")
        self.check_cs("foo", casesensitive=False)
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "1")
        self.check_cs("foo")

    def test_cs_set_insensitive_garbage(self):
        """
        That setting ceph.dir.casesensitive to garbage is rejected (should be bool).
        """
        self.mount_a.run_shell_payload("mkdir foo/")
        try:
            self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "abc", helpfulexception=True)
        except InvalidArgumentError:
            pass
        else:
            self.fail("should fail")
        try:
            self.check_cs("foo")
        except NoSuchAttributeError:
            pass
        else:
            self.fail("should raise error")

    def test_cs_rm_insensitive(self):
        """
        That we can remove ceph.dir.casesensitive and restore the default.
        """
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")
        self.mount_a.removexattr("foo/", "ceph.dir.casesensitive")
        self.check_cs("foo")

    def test_cs_set_normalization(self):
        """
        That we can set ceph.dir.normalization and check it.
        """
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.normalization", "nfc")
        self.check_cs("foo", normalization="nfc")
        self.mount_a.setfattr("foo/", "ceph.dir.normalization", "nfd")
        self.check_cs("foo", normalization="nfd")

    def test_cs_set_normalization_garbage(self):
        """
        That a garbage normalization is accepted but prevents creating any dentries.
        """
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.normalization", "abc")
        self.check_cs("foo", normalization="abc")
        try:
            p = self.mount_a.run_shell_payload("mkdir foo/test", wait=False)
            p.wait()
        except CommandFailedError:
            stderr = p.stderr.getvalue()
            self.assertIn("Permission denied", stderr)
        else:
            self.fail("should fail")

    def test_cs_feature_bit(self):
        """
        That the CEPHFS_FEATURE_CHARMAP feature bit enforces access.
        """

        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")
        self.check_cs("foo", casesensitive=False)

        self.mount_a.run_shell_payload("dd if=/dev/urandom of=foo/Test1 bs=4k count=1")

        CEPHFS_FEATURE_CHARMAP = 22
        # all but CEPHFS_FEATURE_CHARMAP
        features = ",".join([str(i) for i in range(CEPHFS_FEATURE_CHARMAP)])
        mntargs = [f"--client_debug_inject_features={features}"]

        self.mount_a.remount(mntargs=mntargs)

        self.check_cs("foo", casesensitive=False)

        cmds = [
          "mkdir foo/test2",
          "ln -s . foo/test2",
          "ln foo/Test1 foo/test2",
          "dd if=/dev/urandom of=foo/test2 bs=4k count=1",
          "mv foo/Test1 foo/Test2",
        ]
        for cmd in cmds:
            try:
                p = self.mount_a.run_shell_payload(cmd, wait=False)
                p.wait()
            except CommandFailedError:
                stderr = p.stderr.getvalue()
                self.assertIn("Operation not permitted", stderr)
            else:
                self.fail("should fail")

        okay_cmds = [
          "ls foo/",
          "stat foo/test1",
          "rm foo/test1",
        ]
        for cmd in okay_cmds:
            try:
                p = self.mount_a.run_shell_payload(cmd, wait=False)
                p.wait()
            except CommandFailedError:
                stderr = p.stderr.getvalue()
                self.fail("command failed:\n%s", stderr)

    def test_cs_snaps_set_insensitive(self):
        """
        That setting a charmap fails for an empty directory with snaps.
        """

        attrs = {
          "ceph.dir.casesensitive": False,
          "ceph.dir.normalization": "nfc",
          "ceph.dir.encoding": "utf8",
        }

        self.mount_a.run_shell_payload("mkdir -p foo/dir; mkdir foo/.snap/one; rmdir foo/dir")
        for attr, v in attrs.items():
            try:
                self.mount_a.setfattr("foo/", attr, v, helpfulexception=True)
            except DirectoryNotEmptyError:
                pass
            else:
                self.fail("should fail")
            try:
                self.check_cs("foo")
            except NoSuchAttributeError:
                pass
            else:
                self.fail("should fail")

    def test_cs_parent_snaps_set_insensitive(self):
        """
        That setting a charmap fails for an empty directory with parent snaps.
        """

        attrs = {
          "ceph.dir.casesensitive": False,
          "ceph.dir.normalization": "nfc",
          "ceph.dir.encoding": "utf8",
        }

        self.mount_a.run_shell_payload("mkdir -p foo/bar; mkdir foo/.snap/one;")
        for attr, v in attrs.items():
            try:
                self.mount_a.setfattr("foo/bar", attr, v, helpfulexception=True)
            except DirectoryNotEmptyError:
                pass
            else:
                self.fail("should fail")
            try:
                self.check_cs("foo/bar")
            except NoSuchAttributeError:
                pass
            else:
                self.fail("should fail")

    def test_cs_no_parent_snaps_set_insensitive(self):
        """
        That setting a charmap succeeds for an empty directory with first beyond parent snaps.
        """

        attrs = {
          "ceph.dir.casesensitive": False,
          "ceph.dir.normalization": "nfc",
          "ceph.dir.encoding": "utf8",
        }

        self.mount_a.run_shell_payload("mkdir -p foo/bar; mkdir foo/.snap/one; rmdir foo/bar; mkdir foo/bar")
        for attr, v in attrs.items():
            try:
                self.mount_a.setfattr("foo/bar", attr, v, helpfulexception=True)
            except DirectoryNotEmptyError:
                self.fail("should not fail")
        try:
            self.check_cs("foo/bar", casesensitive=False, normalization="nfc")
        except DirectoryNotEmptyError:
            self.fail("should not fail")

    def test_cs_remount(self):
        """
        That a remount continues to see the charmap.
        """

        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")
        self.check_cs("foo", casesensitive=False)

        self.mount_a.umount_wait()
        self.mount_a.mount()

        self.check_cs("foo", casesensitive=False)

    def test_cs_not_empty_set_insensitive(self):
        """
        That setting a charmap fails for a non-empty directory.
        """

        attrs = {
          "ceph.dir.casesensitive": "0",
          "ceph.dir.normalization": "nfc",
          "ceph.dir.encoding": "utf8",
        }

        self.mount_a.run_shell_payload("mkdir -p foo/dir")
        for attr, v in attrs.items():
            try:
                self.mount_a.setfattr("foo/", attr, v, helpfulexception=True)
            except DirectoryNotEmptyError:
                pass
            else:
                self.fail("should fail")
            try:
                self.check_cs("foo")
            except NoSuchAttributeError:
                pass
            else:
                self.fail("should fail")

    def test_charmap_to_stray(self):
        """
        That internal renames for reintegration works with charmap.
        """

        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")
        self.check_cs("foo", casesensitive=False)

        self.mount_a.run_shell_payload("touch foo/a; ln foo/a foo/b; rm foo/a; sync foo")
        self.fs.flush()

        self.mount_a.run_shell_payload("stat foo/b")


class TestAlternateNameVisible(CephFSTestCase, CharMapMixin):
    """
    client_alternate_name_visible=true (fscrypt/cptree backup) interactions
    with charmap parents.
    """
    CLIENTS_REQUIRED = 1
    MDSS_REQUIRED = 1

    def test_set_alternate_name_under_casesensitive_charmap(self):
        """
        Creating under a case-sensitive charmap parent with
        client_alternate_name_visible=true must not mint alternate_name, so a
        nested fscrypt restore can set ciphertext alternate_name via vxattr.

        Setting ceph.dir.normalization (even to "") enables charmap with the
        default normalization while casesensitive remains true. MDS rejects
        overwriting a non-empty alternate_name with EPERM, so a premature
        mint on create would break backup.
        """
        self.mount_a.remount(mntargs=[
            "--client_alternate_name_visible=true",
            "--client_fscrypt_as=false",
        ])

        self.mount_a.run_shell_payload("mkdir foo")
        # empty value installs the default normalization (nfd); casesensitive
        # stays true — Chris Hoffman's fscrypt-under-charmap backup scenario
        self.mount_a.setfattr("foo", "ceph.dir.normalization", "")
        self.check_cs("foo", casesensitive=True, normalization="nfd")

        self.mount_a.run_shell_payload("mkdir foo/enc1 && touch foo/enc1/filea")

        # Must succeed: create must have left alternate_name empty
        self.mount_a.setfattr("foo/enc1/filea", "ceph.alternate_name", "ciphertext")
        self.assertEqual(
            self.mount_a.getfattr("foo/enc1/filea", "ceph.alternate_name"),
            "ciphertext")

        # Overwrite of a different value remains forbidden
        try:
            self.mount_a.setfattr(
                "foo/enc1/filea", "ceph.alternate_name", "other",
                helpfulexception=True)
        except OperationNotPermittedError:
            pass
        else:
            self.fail("overwrite of alternate_name should fail with EPERM")


class TestCharMapRecovery(CephFSTestCase, CharMapMixin):
    CLIENTS_REQUIRED = 1
    MDSS_REQUIRED = 1

    def test_primary_altname_recovery(self):
        """
        That the MDS can recovery the alternate_name from the primary link
        encoded in the fullbit.
        """

        dname = "Grüßen"
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")
        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of=foo/{dname} conv=fsync bs=1 count=1")
        self.mount_a.umount_wait()

        self.fs.fail()
        self.fs.set_joinable()
        self.fs.wait_for_daemons()

        self.mount_a.mount()
        self.mount_a.run_shell_payload("ls -l foo")

    def test_remote_altname_recovery(self):
        """
        That the MDS can recovery the alternate_name from the remote link
        encoded in the fullbit.
        """

        dname = "Grüßen"
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")
        self.mount_a.run_shell_payload("dd if=/dev/urandom of=foo/file conv=fsync bs=1 count=1")
        self.mount_a.run_shell_payload(f"ln -T foo/file foo/{dname}")
        self.mount_a.umount_wait()

        self.fs.fail()
        self.fs.set_joinable()
        self.fs.wait_for_daemons()

        self.mount_a.mount()
        self.mount_a.run_shell_payload("ls -l foo")

    def _get_altnames(self, path):
        """
        Get the alternate_name of each dentry in path from the MDS cache.
        """

        altnames = {}
        for frag in self.fs.read_cache(path, depth=0)[0]['dirfrags']:
            for dentry in frag['dentries']:
                if not dentry['is_null']:
                    altnames[dentry['path']] = base64.b64decode(dentry['alternate_name'])
        return altnames

    def _replay_and_check(self, path, names):
        """
        Fail the file system so that an MDS replays the journal, then check
        the names in path and that their alternate_names did not change.
        """

        # The MDS replies before it journals an operation and changes the
        # dentry only once the journal entry is safe. The unmount waits for
        # that, so read the cache after it.
        self.mount_a.umount_wait()

        altnames = self._get_altnames(path)
        self.assertEqual(len(altnames), len(names))

        self.fs.fail()
        self.fs.set_joinable()
        self.fs.wait_for_daemons()

        self.mount_a.mount()
        self.mount_a.run_shell_payload(f"ls -l {path}")
        ls = self.mount_a.ls(path)
        self.assertEqual(sorted(ls), sorted(names))
        self.assertEqual(self._get_altnames(path), altnames)

    def test_recreate_after_unlink_altname_recovery(self):
        """
        That the MDS can replay an unlink and a create of the same name when
        the journal no longer has the first create.
        """

        dname = "Grüßen"
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")
        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of=foo/{dname} conv=fsync bs=1 count=1")
        # replay should not see the create
        self.fs.flush()

        self.mount_a.run_shell_payload(f"rm foo/{dname}")
        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of=foo/{dname} conv=fsync bs=1 count=1")

        self._replay_and_check("foo", [dname])

    def test_rename_onto_unlinked_altname_recovery(self):
        """
        That the MDS can replay a rename onto a name that was just unlinked,
        the way editors save a file, when the journal no longer has the
        first create.
        """

        dname = "Grüßen"
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")
        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of=foo/{dname} conv=fsync bs=1 count=1")
        # replay should not see the create
        self.fs.flush()

        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of=foo/{dname}.tmp conv=fsync bs=1 count=1")
        self.mount_a.run_shell_payload(f"rm foo/{dname}")
        self.mount_a.run_shell_payload(f"mv foo/{dname}.tmp foo/{dname}")

        self._replay_and_check("foo", [dname])

    def test_recreate_other_case_altname_recovery(self):
        """
        That the MDS can replay "rm Foo; touch FOO" in a case-insensitive
        directory.
        """

        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")
        self.mount_a.run_shell_payload("dd if=/dev/urandom of=foo/Foo conv=fsync bs=1 count=1")
        self.mount_a.run_shell_payload("rm foo/Foo")
        self.mount_a.run_shell_payload("dd if=/dev/urandom of=foo/FOO conv=fsync bs=1 count=1")

        self._replay_and_check("foo", ["FOO"])

    def test_recreate_other_normal_form_altname_recovery(self):
        """
        That the MDS can replay an unlink of the NFC form of a name and a
        create of its NFD form. Both are the same dentry in a directory with
        a normalization, even a case-sensitive one.
        """

        nfc = unicodedata.normalize("NFC", "Grüßen")
        nfd = unicodedata.normalize("NFD", "Grüßen")
        self.assertNotEqual(nfc, nfd)

        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.normalization", "nfd")
        self.check_cs("foo", casesensitive=True, normalization="nfd")
        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of=foo/{nfc} conv=fsync bs=1 count=1")
        self.assertEqual(list(self._get_altnames("foo").values()), [nfc.encode()])
        self.mount_a.run_shell_payload(f"rm foo/{nfc}")
        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of=foo/{nfd} conv=fsync bs=1 count=1")
        self.assertEqual(list(self._get_altnames("foo").values()), [nfd.encode()])

        # a case-sensitive directory lists the normalized name
        self._replay_and_check("foo", [nfd])

    def test_recreate_after_charmap_removal_altname_recovery(self):
        """
        That the MDS can replay an unlink and a create of the same dentry
        when the charmap was removed in between. The new dentry has no
        alternate_name.
        """

        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")
        self.mount_a.run_shell_payload("dd if=/dev/urandom of=foo/Foo conv=fsync bs=1 count=1")
        self.assertEqual(self._get_altnames("foo"), {"foo/foo": b"Foo"})
        self.mount_a.run_shell_payload("rm foo/Foo")
        self.mount_a.removexattr("foo/", "ceph.dir.charmap")
        self.mount_a.run_shell_payload("dd if=/dev/urandom of=foo/foo conv=fsync bs=1 count=1")
        self.assertEqual(self._get_altnames("foo"), {"foo/foo": b""})

        self._replay_and_check("foo", ["foo"])

    def test_recreate_after_unlink_normalization_only(self):
        """
        Same as test_recreate_after_unlink_altname_recovery, in a
        case-sensitive directory with only a normalization set. Its dentries
        have an alternate_name too.
        """

        dname = "file"
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.normalization", "nfd")
        self.check_cs("foo", casesensitive=True, normalization="nfd")
        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of=foo/{dname} conv=fsync bs=1 count=1")
        # replay should not see the create
        self.fs.flush()

        self.mount_a.run_shell_payload(f"rm foo/{dname}")
        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of=foo/{dname} conv=fsync bs=1 count=1")

        self._replay_and_check("foo", [dname])

    def test_recreate_after_unlink_no_charmap(self):
        """
        Same as test_recreate_after_unlink_altname_recovery, without a
        charmap.
        """

        dname = "file"
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of=foo/{dname} conv=fsync bs=1 count=1")
        self.fs.flush()

        self.mount_a.run_shell_payload(f"rm foo/{dname}")
        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of=foo/{dname} conv=fsync bs=1 count=1")

        self._replay_and_check("foo", [dname])


class TestNormalization(CephFSTestCase, CharMapMixin):
    """
    Test charmap normalization.
    """

    def test_normalization(self):
        """
        That a normalization works for a conventional example.
        """

        dname = "Grüßen"
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.normalization", "nfd") # default

        self.mount_a.run_shell_payload(f"mkdir foo/{dname}")
        c = self.fs.read_cache("foo", depth=0)

        self.assertEqual(len(c), 1)
        frags = c[0]['dirfrags']
        self.assertEqual(len(frags), 1)
        frag = frags[0]
        dentries = frag['dentries']
        self.assertEqual(len(dentries), 1)
        dentry = dentries[0]
        # ü to u + u0308
        self.assertEqual(dentry['path'], "foo/Gru\u0308\u00dfen")
        altn = dentry['alternate_name']
        altn_bin = base64.b64decode(altn)
        expected = bytes([0x47, 0x72, 0xc3, 0xbc, 0xc3, 0x9f, 0x65, 0x6e]) # 8 not 9 chars
        self.assertIn(expected, altn_bin)

class TestEncoding(CephFSTestCase, CharMapMixin):
    """
    Test charmap encoding.
    """

    def test_encoding(self):
        """
        That an encoding-only charmap still normalizes.
        """

        # N.B.: you cannot disable normalization. Setting to empty string
        # restores default.

        dname = "Grüßen"
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.encoding", "utf8")

        self.mount_a.run_shell_payload(f"mkdir foo/{dname}")
        c = self.fs.read_cache("foo", depth=0)

        self.assertEqual(len(c), 1)
        frags = c[0]['dirfrags']
        self.assertEqual(len(frags), 1)
        frag = frags[0]
        dentries = frag['dentries']
        self.assertEqual(len(dentries), 1)
        dentry = dentries[0]
        self.assertEqual(dentry['path'], "foo/Gru\u0308\u00dfen")
        altn = dentry['alternate_name']
        altn_bin = base64.b64decode(altn)
        expected = bytes([0x47, 0x72, 0xc3, 0xbc, 0xc3, 0x9f, 0x65, 0x6e]) # 8 not 9 chars
        self.assertIn(expected, altn_bin)


class TestCaseFolding(CephFSTestCase, CharMapMixin):
    """
    Test charmap case folding.
    """

    def test_casefolding(self):
        """
        That a case folding works for a conventional example.
        """

        dname = "Grüßen"
        self.mount_a.run_shell_payload("mkdir foo/")
        self.mount_a.setfattr("foo/", "ceph.dir.casesensitive", "0")

        self.mount_a.run_shell_payload(f"mkdir foo/{dname}")
        c = self.fs.read_cache("foo", depth=0)

        self.assertEqual(len(c), 1)
        frags = c[0]['dirfrags']
        self.assertEqual(len(frags), 1)
        frag = frags[0]
        dentries = frag['dentries']
        self.assertEqual(len(dentries), 1)
        dentry = dentries[0]
        path = dentry['path'].encode('utf-8')
        # Grüßen to Gru \u0308 ssen
        # foo/gru\u0308ssen
        expected = bytes([0x66, 0x6f, 0x6f, 0x2f, 0x67, 0x72, 0x75, 0xcc, 0x88, 0x73, 0x73, 0x65, 0x6e])
        self.assertEqual(path, expected)
        # Grüßen
        altn = dentry['alternate_name']
        altn_bin = base64.b64decode(altn)
        expected = base64.b64decode("R3LDvMOfZW4=") # 8 chars, not 9
        self.assertIn(expected, altn_bin)
