"""
A workload in a fragmented root directory, for the tests of the recovery
tools.

When the root directory is fragmented, its entries are in the leaf dirfrag
objects "1.<frag>" of the metadata pool. The object 1.00000000 holds no
entries, and only the root inode object 1.00000000.inode holds the fragment
tree of the root.
"""

from io import BytesIO
import json
import logging
import re
import struct

from teuthology.contextutil import safe_while

from tasks.cephfs.filesystem import ObjectNotFound, ROOT_INO

log = logging.getLogger(__name__)


class FragmentedRoot(object):
    """
    Split the root directory into 2**bits dirfrags, and write files and
    directories directly in the root. Each file and each directory has data
    objects, so that cephfs-data-scan can recover it from the data pool.
    """

    def __init__(self, fs, mount, bits=3, file_count=32, dir_count=16,
                 prefix="fr"):
        self.fs = fs
        self.mount = mount
        self.bits = bits
        self.files = [f"{prefix}_file_{n}" for n in range(file_count)]
        self.dirs = [f"{prefix}_dir_{n}" for n in range(dir_count)]
        # The leaves of the fragment tree of the root after split()
        self.leaves = None

    @staticmethod
    def configure(test):
        """
        Stop the MDS from merging or splitting the dirfrags of the root by
        size: the tests need a known fragment tree.
        """
        for key, value in (("mds_bal_merge_size", 0),
                           ("mds_bal_split_size", 100000)):
            test.config_set("mds", key, value)
            test.addCleanup(test.config_rm, "mds", key)

    @property
    def names(self):
        return self.files + self.dirs

    def split(self, rank=0, timeout=30):
        """
        Split the dirfrag 0/0 of the root on `rank`, the auth of the root,
        and wait until the split ends. "dirfrag split" returns before the
        fragment tree changes, and the fragment tree changes before the end
        of the operation (the counter dir_split).
        """
        def splits():
            return self.fs.rank_asok(['perf', 'dump', 'mds'],
                                     rank=rank)['mds']['dir_split']
        before = splits()
        self.fs.rank_tell(["dirfrag", "split", "/", "0/0", str(self.bits)],
                          rank=rank)
        with safe_while(sleep=1, tries=timeout,
                        action="split of the root") as proceed:
            while proceed():
                self.leaves = self.fs.dirfrag_leaves("/", rank=rank)
                if len(self.leaves) == 2 ** self.bits and splits() > before:
                    break
        log.info(f"leaves of the root: {[f['str'] for f in self.leaves]}")

    def inode_object_leaves(self):
        """
        Read the root inode object 1.00000000.inode from the metadata pool,
        and return the leaves of its fragment tree in the format of
        "dirfrag ls", for example ["0/0"] or ["0/3", "200000/3", ...].
        """
        # Give a new buffer: the default buffer of radosmo() keeps the
        # output of earlier calls.
        blob = self.fs.radosmo(["get", "1.00000000.inode", "-"],
                               stdout=BytesIO())
        # The object starts with the magic string of the on-disk format.
        (length,) = struct.unpack("<I", blob[:4])
        inode = json.loads(self.fs.dencoder("InodeStore", blob[4 + length:]))
        # The keys are the frags as bits, for example "*" or "010*".
        splits = {s['frag']: s['children']
                  for s in inode['dirfragtree']['splits']}
        leaves = []

        def walk(prefix):
            children = splits.get(prefix + "*", 0)
            if children == 0:
                value = int(prefix, 2) << (24 - len(prefix)) if prefix else 0
                leaves.append(f"{value:x}/{len(prefix)}")
                return
            for n in range(2 ** children):
                walk(prefix + format(n, f"0{children}b"))
        walk("")
        return leaves

    @staticmethod
    def check_compat(test, fs):
        """
        Check that the MDSMap has the incompat feature "fragmented root
        directory" (13): without it, the MDS does not open a fragmented
        root.
        """
        incompat = fs.get_mds_map()['compat']['incompat']
        test.assertIn("feature_13", incompat)

    def wait_dirfrags_on_rank(self, test, rank, timeout=120):
        """
        Wait until `rank` is the auth of each leaf of the root, for example
        after "fs drain <fs> 0".
        """
        def all_on_rank():
            # The path of a dirfrag of the root is ""
            subtrees = test._get_subtrees(rank=rank, path="")
            frags = [s['dir']['dirfrag'] for s in subtrees
                     if re.match(r"^0x1(\.|$)", s['dir']['dirfrag']) and
                     s['auth_first'] == rank]
            log.info(f"dirfrags of the root on rank {rank}: {frags}")
            return len(frags) == len(self.leaves)
        test.wait_until_true(all_on_rank, timeout=timeout, period=2)

    def write(self):
        """
        Write each file with its name as content, and each directory with a
        file "file" that holds the name of the directory.

        "dd conv=fsync" calls fsync() before it closes each file. Then
        ceph-fuse flushes the dirty caps of the file, and waits until the
        MDS has them safe in its journal. Thus the journal has the size of
        each file before a test fails the file system. A "sync" after the
        close does not do this, for two causes. "sync" with no arguments
        calls no fsync() in ceph-fuse, because ceph-fuse has no syncfs
        operation. "sync" with file arguments calls fsync() after the
        close: the close starts the cap flush, and the fsync() of
        ceph-fuse waits only for caps that are still dirty.
        """
        lines = []
        for f in self.files:
            lines.append(f"echo {f} | dd of={f} conv=fsync status=none")
        for d in self.dirs:
            lines.append(f"mkdir {d} && "
                         f"echo {d} | dd of={d}/file conv=fsync status=none")
        self.mount.run_shell_payload("\n".join(lines))

    def leaf_entries(self, leaves=None):
        """
        Read the dirfrag objects of the root from the metadata pool.

        :return a dict {leaf string: [dentry names]}. A leaf without an
                object has the value None.
        """
        if leaves is None:
            leaves = self.leaves
        result = {}
        for leaf in leaves:
            try:
                keys = self.fs.list_dirfrag(ROOT_INO, leaf)
            except ObjectNotFound:
                result[leaf['str']] = None
                continue
            result[leaf['str']] = sorted(k[:-len("_head")] for k in keys
                                         if k.endswith("_head"))
        return result

    def leaf_of(self, entries=None):
        """
        Return {name: leaf string} for the names of the workload, from the
        dirfrag objects of the root.
        """
        if entries is None:
            entries = self.leaf_entries()
        result = {}
        for leaf, names in entries.items():
            for name in names or []:
                if name in self.names:
                    result[name] = leaf
        return result

    def check_spread(self, test):
        """
        Check that the names of the workload are on disk in the leaf objects
        of the root, and that the names are in more than one leaf. Flush the
        journal first.
        """
        leaf_of = self.leaf_of()
        test.assertEqual(sorted(leaf_of.keys()), sorted(self.names))
        used = set(leaf_of.values())
        log.info(f"names of the workload are in the leaves {sorted(used)}")
        test.assertGreater(len(used), 1)
        test.assertEqual(self.fs.list_dirfrag(ROOT_INO), [])
        return leaf_of

    def validate(self, test, mount=None):
        """
        Check that each file and each directory of the workload is in the
        root, with the right content.
        """
        if mount is None:
            mount = self.mount
        ls = mount.ls(sudo=True)
        missing = sorted(set(self.names) - set(ls))
        test.assertEqual(missing, [])
        out = mount.run_shell(["sudo", "cat"] + self.files)
        test.assertEqual(out.stdout.getvalue(),
                         "".join(f"{f}\n" for f in self.files))
        out = mount.run_shell(["sudo", "cat"] +
                              [f"{d}/file" for d in self.dirs])
        test.assertEqual(out.stdout.getvalue(),
                         "".join(f"{d}\n" for d in self.dirs))

    def check_new_files(self, test, mount=None, rank=0, count=64):
        """
        Create new files in the root until each leaf of the fragment tree of
        the root has a new file. Flush the journal of `rank` and check the
        dirfrag objects of the root.
        """
        if mount is None:
            mount = self.mount
        leaves = self.fs.dirfrag_leaves("/", rank=rank)
        names = [f"new_{n}" for n in range(count)]
        mount.run_shell(["sudo", "touch"] + names)
        self.fs.rank_tell(["flush", "journal"], rank=rank)
        entries = self.leaf_entries(leaves)
        for leaf, dnames in entries.items():
            test.assertIsNotNone(dnames, f"no object for leaf {leaf}")
            new = [n for n in dnames if n in names]
            log.info(f"leaf {leaf} has the new files {new}")
            test.assertNotEqual(new, [], f"no new file in leaf {leaf}")
        mount.run_shell(["sudo", "rm", "-f"] + names)

    def scrub(self, test, rank=0):
        """
        Scrub the file system with repair, and check that no damage stays.
        """
        out_json = self.fs.run_scrub(["start", "/", "recursive,repair"],
                                     rank=rank)
        test.assertNotEqual(out_json, None)
        test.assertEqual(out_json["return_code"], 0)
        test.assertEqual(self.fs.wait_until_scrub_complete(
            tag=out_json["scrub_tag"], rank=rank, sleep=5), True)
        damage = self.fs.rank_tell(["damage", "ls"], rank=rank)
        log.info(f"damage after scrub: {damage}")
        test.assertEqual(damage, [])
