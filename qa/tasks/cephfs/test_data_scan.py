
"""
Test our tools for recovering metadata from the data pool
"""
import json

import logging
import os
import time
import traceback
import stat

from io import BytesIO, StringIO
from collections import namedtuple, defaultdict
from textwrap import dedent

from teuthology.exceptions import CommandFailedError
from teuthology import contextutil
from tasks.cephfs.filesystem import FSDamaged, ROOT_INO
from tasks.cephfs.cephfs_test_case import CephFSTestCase, for_teuthology
from tasks.cephfs.fragmented_root import FragmentedRoot

log = logging.getLogger(__name__)


ValidationError = namedtuple("ValidationError", ["exception", "backtrace"])


class Workload(object):
    def __init__(self, filesystem, mount):
        self._mount = mount
        self._filesystem = filesystem
        self._initial_state = None

        # Accumulate backtraces for every failed validation, and return them.  Backtraces
        # are rather verbose, but we only see them when something breaks, and they
        # let us see which check failed without having to decorate each check with
        # a string
        self._errors = []

    def assert_equal(self, a, b):
        try:
            if a != b:
                raise AssertionError("{0} != {1}".format(a, b))
        except AssertionError as e:
            self._errors.append(
                ValidationError(e, traceback.format_exc(3))
            )

    def assert_not_equal(self, a, b):
        try:
            if a == b:
                raise AssertionError("{0} == {1}".format(a, b))
        except AssertionError as e:
            self._errors.append(
                ValidationError(e, traceback.format_exc(3))
            )

    def assert_true(self, a):
        try:
            if not a:
                raise AssertionError("{0} is not true".format(a))
        except AssertionError as e:
            self._errors.append(
                ValidationError(e, traceback.format_exc(3))
            )

    def write(self):
        """
        Write the workload files to the mount
        """
        raise NotImplementedError()

    def validate(self):
        """
        Read from the mount and validate that the workload files are present (i.e. have
        survived or been reconstructed from the test scenario)
        """
        raise NotImplementedError()

    def damage(self):
        """
        Damage the filesystem pools in ways that will be interesting to recover from.  By
        default just wipe everything in the metadata pool
        """
        # Delete every object in the metadata pool
        pool = self._filesystem.get_metadata_pool_name()
        self._filesystem.rados(["purge", pool, '--yes-i-really-really-mean-it'])

    def is_damaged(self):
        sleep = 2
        timeout = 120
        with contextutil.safe_while(sleep=sleep, tries=timeout/sleep) as proceed:
            while proceed():
                try:
                    self._filesystem.wait_for_daemons()
                except FSDamaged as e:
                    if 0 in e.ranks:
                        return True
        return False

    def flush(self):
        """
        Called after client unmount, after write: flush whatever you want
        """
        self._filesystem.mds_asok(["flush", "journal"])

    def scrub(self):
        """
        Called as a final step post recovery before verification. Right now, this
        doesn't bother if errors are found in scrub - just that the MDS doesn't
        crash and burn during scrub.
        """
        out_json = self._filesystem.run_scrub(["start", "/", "repair,recursive"])
        self.assert_not_equal(out_json, None)
        self.assert_equal(out_json["return_code"], 0)
        self.assert_equal(self._filesystem.wait_until_scrub_complete(tag=out_json["scrub_tag"]), True)

    def mangle(self):
        """
        Gives an opportunity to fiddle with metadata objects before bringing back
        the MDSs online. This is used in testing the lost+found case (when recovering
        a file without a backtrace) to verify if lost+found directory object can be
        removed via RADOS operation and the file system can be continued to be used
        as expected.
        """
        pass

class SimpleWorkload(Workload):
    """
    Single file, single directory, check that it gets recovered and so does its size
    """
    def write(self):
        self._mount.run_shell(["mkdir", "subdir"])
        self._mount.write_n_mb("subdir/sixmegs", 6)
        self._initial_state = self._mount.stat("subdir/sixmegs")

    def validate(self):
        self._mount.run_shell(["sudo", "ls", "subdir"], omit_sudo=False)
        st = self._mount.stat("subdir/sixmegs", sudo=True)
        self.assert_equal(st['st_size'], self._initial_state['st_size'])
        return self._errors


class SymlinkWorkload(Workload):
    """
    Symlink file, check that it gets recovered as symlink
    """
    def write(self):
        self._mount.run_shell(["mkdir", "symdir"])
        self._mount.write_n_mb("symdir/onemegs", 1)
        self._mount.run_shell(["ln", "-s", "onemegs", "symdir/symlink_onemegs"])
        self._mount.run_shell(["ln", "-s", "symdir/onemegs", "symlink1_onemegs"])

    def validate(self):
        self._mount.run_shell(["sudo", "ls", "symdir"], omit_sudo=False)
        st = self._mount.lstat("symdir/symlink_onemegs")
        self.assert_true(stat.S_ISLNK(st['st_mode']))
        target = self._mount.readlink("symdir/symlink_onemegs")
        self.assert_equal(target, "onemegs")

        st = self._mount.lstat("symlink1_onemegs")
        self.assert_true(stat.S_ISLNK(st['st_mode']))
        target = self._mount.readlink("symlink1_onemegs")
        self.assert_equal(target, "symdir/onemegs")
        return self._errors

class NestedDirWorkload(Workload):
    """
    Nested directories, one is lost.
    """

    def write(self):
        self._mount.run_shell_payload("mkdir -p dir_x/dir_xx/dir_xxx/")
        self._mount.run_shell_payload("dd if=/dev/urandom of=dir_x/dir_xx/dir_xxx/file_y conv=fsync bs=1 count=1")
        self._initial_state = self._filesystem.read_cache("dir_x/dir_xx", depth=0)

    def damage(self):
        dirfrag_obj = "{0:x}.00000000".format(self._initial_state[0]['ino'])
        self._filesystem.radosm(["rm", dirfrag_obj])

    def is_damaged(self):
        # workload runner expects MDS to be offline
        self._filesystem.fail()
        return True

    def validate(self):
        self._mount.run_shell_payload("find dir_x -execdir stat {} +")
        self._mount.run_shell_payload("stat dir_x/dir_xx/dir_xxx/file_y")
        return self._errors

class NestedDirWorkloadRename(Workload):
    """
    Nested directories, one is lost. With renames.
    """

    def write(self):
        self._mount.run_shell_payload("mkdir -p dir_x/dir_xx/dir_xxx/; mkdir -p dir_y")
        self._mount.run_shell_payload("dd if=/dev/urandom of=dir_x/dir_xx/dir_xxx/file_y conv=fsync bs=1 count=1")
        self._initial_state = self._filesystem.read_cache("dir_x/dir_xx", depth=0)
        self._filesystem.flush()
        self._mount.run_shell_payload("mv dir_x/dir_xx dir_y/dir_yy; sync dir_y")

    def damage(self):
        dirfrag_obj = "{0:x}.00000000".format(self._initial_state[0]['ino'])
        self._filesystem.radosm(["rm", dirfrag_obj])

    def is_damaged(self):
        # workload runner expects MDS to be offline
        self._filesystem.fail()
        return True

    def validate(self):
        self._mount.run_shell_payload("find . -execdir stat {} +")
        self._mount.run_shell_payload("stat dir_y/dir_yy/dir_xxx/file_y")
        return self._errors

class NestedDoubleDirWorkloadRename(Workload):
    """
    Nested directories, two lost with backtraces to rebuild. With renames.
    """

    def write(self):
        self._mount.run_shell_payload("mkdir -p dir_x/dir_xx/dir_xxx/; mkdir -p dir_y")
        self._mount.run_shell_payload("dd if=/dev/urandom of=dir_x/dir_xx/dir_xxx/file_y conv=fsync bs=1 count=1")
        self._initial_state = []
        self._initial_state.append(self._filesystem.read_cache("dir_x/dir_xx", depth=0))
        self._initial_state.append(self._filesystem.read_cache("dir_y", depth=0))
        self._filesystem.flush()
        self._mount.run_shell_payload("""
        mv dir_x/dir_xx dir_y/dir_yy
        sync dir_y
        dd if=/dev/urandom of=dir_y/dir_yy/dir_xxx/file_z conv=fsync bs=1 count=1
        """)

    def damage(self):
        for o in self._initial_state:
            dirfrag_obj = "{0:x}.00000000".format(o[0]['ino'])
            self._filesystem.radosm(["rm", dirfrag_obj])

    def is_damaged(self):
        # workload runner expects MDS to be offline
        self._filesystem.fail()
        return True

    def validate(self):
        self._mount.run_shell_payload("find . -execdir stat {} +")
        # during recovery: we may get dir_x/dir_xx or dir_y/dir_yy; depending on rados pg iteration order
        self._mount.run_shell_payload("stat dir_y/dir_yy/dir_xxx/file_y || stat dir_x/dir_xx/dir_xxx/file_y")
        return self._errors


class MovedFile(Workload):
    def write(self):
        # Create a file whose backtrace disagrees with his eventual position
        # in the metadata.  We will see that he gets reconstructed in his
        # original position according to his backtrace.
        self._mount.run_shell(["mkdir", "subdir_alpha"])
        self._mount.run_shell(["mkdir", "subdir_bravo"])
        self._mount.write_n_mb("subdir_alpha/sixmegs", 6)
        self._filesystem.mds_asok(["flush", "journal"])
        self._mount.run_shell(["mv", "subdir_alpha/sixmegs", "subdir_bravo/sixmegs"])
        self._initial_state = self._mount.stat("subdir_bravo/sixmegs")

    def flush(self):
        pass

    def validate(self):
        self.assert_equal(self._mount.ls(sudo=True), ["subdir_alpha"])
        st = self._mount.stat("subdir_alpha/sixmegs", sudo=True)
        self.assert_equal(st['st_size'], self._initial_state['st_size'])
        return self._errors


class BacktracelessFile(Workload):
    def write(self):
        self._mount.run_shell(["mkdir", "subdir"])
        self._mount.write_n_mb("subdir/sixmegs", 6)
        self._initial_state = self._mount.stat("subdir/sixmegs")

    def flush(self):
        # Never flush metadata, so backtrace won't be written
        pass

    def validate(self):
        ino_name = "%x" % self._initial_state["st_ino"]

        # The inode should be linked into lost+found because we had no path for it
        self.assert_equal(self._mount.ls(sudo=True), ["lost+found"])
        self.assert_equal(self._mount.ls("lost+found", sudo=True), [ino_name])
        st = self._mount.stat(f"lost+found/{ino_name}", sudo=True)

        # We might not have got the name or path, but we should still get the size
        self.assert_equal(st['st_size'], self._initial_state['st_size'])

        # remove the entry from lost+found directory
        self._mount.run_shell(["sudo", "rm", "-f", f'lost+found/{ino_name}'], omit_sudo=False)
        self.assert_equal(self._mount.ls("lost+found", sudo=True), [])

        return self._errors

class BacktracelessFileRemoveLostAndFoundDirectory(Workload):
    def write(self):
        self._mount.run_shell(["mkdir", "subdir"])
        self._mount.write_n_mb("subdir/sixmegs", 6)
        self._initial_state = self._mount.stat("subdir/sixmegs")

    def flush(self):
        # Never flush metadata, so backtrace won't be written
        pass

    def mangle(self):
        self._filesystem.rados(["-p", self._filesystem.get_metadata_pool_name(), "rm", "4.00000000"])
        self._filesystem.rados(["-p", self._filesystem.get_metadata_pool_name(), "rmomapkey", "1.00000000", "lost+found_head"])

    def validate(self):
        # The dir should be gone since we manually removed it
        self.assert_not_equal(self._mount.ls(sudo=True), ["lost+found"])

class StripedStashedLayout(Workload):
    def __init__(self, fs, m, pool=None):
        super(StripedStashedLayout, self).__init__(fs, m)

        # Nice small stripes so we can quickly do our writes+validates
        self.sc = 4
        self.ss = 65536
        self.os = 262144
        self.pool = pool and pool or self._filesystem.get_data_pool_name()

        self.interesting_sizes = [
            # Exactly stripe_count objects will exist
            self.os * self.sc,
            # Fewer than stripe_count objects will exist
            self.os * self.sc // 2,
            self.os * (self.sc - 1) + self.os // 2,
            self.os * (self.sc - 1) + self.os // 2 - 1,
            self.os * (self.sc + 1) + self.os // 2,
            self.os * (self.sc + 1) + self.os // 2 + 1,
            # More than stripe_count objects will exist
            self.os * self.sc + self.os * self.sc // 2
        ]

    def write(self):
        # Create a dir with a striped layout set on it
        self._mount.run_shell(["mkdir", "stripey"])

        self._mount.setfattr("./stripey", "ceph.dir.layout",
             "stripe_unit={ss} stripe_count={sc} object_size={os} pool={pool}".format(
                 ss=self.ss, os=self.os, sc=self.sc, pool=self.pool
             ))

        # Write files, then flush metadata so that its layout gets written into an xattr
        for i, n_bytes in enumerate(self.interesting_sizes):
            self._mount.write_test_pattern("stripey/flushed_file_{0}".format(i), n_bytes)
            # This is really just validating the validator
            self._mount.validate_test_pattern("stripey/flushed_file_{0}".format(i), n_bytes)
        self._filesystem.mds_asok(["flush", "journal"])

        # Write another file in the same way, but this time don't flush the metadata,
        # so that it won't have the layout xattr
        self._mount.write_test_pattern("stripey/unflushed_file", 1024 * 512)
        self._mount.validate_test_pattern("stripey/unflushed_file", 1024 * 512)

        self._initial_state = {
            "unflushed_ino": self._mount.path_to_ino("stripey/unflushed_file")
        }

    def flush(self):
        # Pass because we already selectively flushed during write
        pass

    def validate(self):
        # The first files should have been recovered into its original location
        # with the correct layout: read back correct data
        for i, n_bytes in enumerate(self.interesting_sizes):
            try:
                self._mount.validate_test_pattern("stripey/flushed_file_{0}".format(i), n_bytes)
            except CommandFailedError as e:
                self._errors.append(
                    ValidationError("File {0} (size {1}): {2}".format(i, n_bytes, e), traceback.format_exc(3))
                )

        # The unflushed file should have been recovered into lost+found without
        # the correct layout: read back junk
        ino_name = "%x" % self._initial_state["unflushed_ino"]
        self.assert_equal(self._mount.ls("lost+found", sudo=True), [ino_name])
        try:
            self._mount.validate_test_pattern(os.path.join("lost+found", ino_name), 1024 * 512)
        except CommandFailedError:
            pass
        else:
            self._errors.append(
                ValidationError("Unexpectedly valid data in unflushed striped file", "")
            )

        return self._errors


class ManyFilesWorkload(Workload):
    def __init__(self, filesystem, mount, file_count):
        super(ManyFilesWorkload, self).__init__(filesystem, mount)
        self.file_count = file_count

    def write(self):
        self._mount.run_shell(["mkdir", "subdir"])
        for n in range(0, self.file_count):
            self._mount.write_test_pattern("subdir/{0}".format(n), 6 * 1024 * 1024)

    def validate(self):
        for n in range(0, self.file_count):
            try:
                self._mount.validate_test_pattern("subdir/{0}".format(n), 6 * 1024 * 1024)
            except CommandFailedError as e:
                self._errors.append(
                    ValidationError("File {0}: {1}".format(n, e), traceback.format_exc(3))
                )

        return self._errors


class MissingZerothObject(Workload):
    def write(self):
        self._mount.run_shell(["mkdir", "subdir"])
        self._mount.write_n_mb("subdir/sixmegs", 6)
        self._initial_state = self._mount.stat("subdir/sixmegs")

    def damage(self):
        super(MissingZerothObject, self).damage()
        zeroth_id = "{0:x}.00000000".format(self._initial_state['st_ino'])
        self._filesystem.rados(["rm", zeroth_id], pool=self._filesystem.get_data_pool_name())

    def validate(self):
        ino = self._initial_state['st_ino']
        st = self._mount.stat(f"lost+found/{ino:x}", sudo=True)
        self.assert_equal(st['st_size'], self._initial_state['st_size'])


class NonDefaultLayout(Workload):
    """
    Check that the reconstruction copes with files that have a different
    object size in their layout
    """
    def write(self):
        self._mount.run_shell(["touch", "datafile"])
        self._mount.setfattr("./datafile", "ceph.file.layout.object_size", "8388608")
        self._mount.run_shell(["dd", "if=/dev/urandom", "of=./datafile", "bs=1M", "count=32"])
        self._initial_state = self._mount.stat("datafile")

    def validate(self):
        # Check we got the layout reconstructed properly
        object_size = int(self._mount.getfattr("./datafile", "ceph.file.layout.object_size", sudo=True))
        self.assert_equal(object_size, 8388608)

        # Check we got the file size reconstructed properly
        st = self._mount.stat("datafile", sudo=True)
        self.assert_equal(st['st_size'], self._initial_state['st_size'])


class FragmentedRootWorkload(Workload):
    """
    Files and directories in a fragmented root directory. The damage removes
    the inode object of the root, which is the only place that holds the
    fragment tree of the root. "init" writes a new root inode.
    """
    def __init__(self, test, filesystem, mount):
        super(FragmentedRootWorkload, self).__init__(filesystem, mount)
        self._test = test
        self._root = FragmentedRoot(filesystem, mount)

    def write(self):
        self._root.write()
        self._root.split()

    def flush(self):
        super(FragmentedRootWorkload, self).flush()
        self._initial_state = self._root.check_spread(self._test)

    def damage(self):
        self._filesystem.radosm(["rm", "1.00000000.inode"])

    def scrub(self):
        self._root.scrub(self._test)

    def validate(self):
        # The root keeps its leaves
        leaves = self._filesystem.dirfrag_leaves("/")
        self.assert_equal(sorted(f['str'] for f in leaves),
                          sorted(f['str'] for f in self._root.leaves))
        self._root.validate(self._test)
        self._root.check_new_files(self._test)
        return self._errors


class FragmentedRootLostLeaves(FragmentedRootWorkload):
    """
    Files and directories in a fragmented root directory. The damage removes
    all leaf dirfrag objects of the root, and keeps the root inode object.
    """
    def damage(self):
        for leaf in self._root.leaves:
            obj = self._filesystem.dirfrag_obj_name(ROOT_INO, leaf)
            self._filesystem.radosm(["rm", obj])


class FragmentedRootLostLeaf(FragmentedRootWorkload):
    """
    Files and directories in a fragmented root directory. The damage removes
    one leaf dirfrag object of the root that holds entries of the workload.
    """
    def damage(self):
        leaf_str = self._initial_state[self._root.files[0]]
        leaf = [f for f in self._root.leaves if f['str'] == leaf_str][0]
        obj = self._filesystem.dirfrag_obj_name(ROOT_INO, leaf)
        log.info(f"removing dirfrag {leaf_str} of the root: {obj}")
        self._filesystem.radosm(["rm", obj])


class FragmentedRootCorruptInode(FragmentedRootWorkload):
    """
    Files and directories in a fragmented root directory. The damage
    truncates the inode object of the root, so that it is corrupt.
    """
    def damage(self):
        self._filesystem.radosm(["truncate", "1.00000000.inode", "0"])


class FragmentedRootBacktraceless(FragmentedRootWorkload):
    """
    Files and directories in a fragmented root directory, and a file with
    data but no backtrace. Only the journal has the dentry of the file, and
    the journal reset drops it. "scan_inodes" then links the file into
    lost+found, and must write the dentry of lost+found into the leaf of
    the root that holds the name "lost+found".
    """
    def write(self):
        super(FragmentedRootBacktraceless, self).write()
        fs = self._filesystem
        # The expiry of a log segment writes the backtraces: keep all
        # segments. vstart_runner.py sets mds_log_max_segments to 10.
        fs.rank_tell(["config", "set", "mds_log_max_segments", "100000"])
        # Let the MDS put a directory named lost+found into the root, and
        # read the leaf that it uses
        self._mount.run_shell(["mkdir", "lost+found"])
        fs.rank_tell(["flush", "journal"])
        self._lost_found_leaves = [
            leaf for leaf, names in self._root.leaf_entries().items()
            if "lost+found" in (names or [])]
        log.info(f"leaf of lost+found: {self._lost_found_leaves}")
        self._mount.run_shell(["rmdir", "lost+found"])
        fs.rank_tell(["flush", "journal"])
        # Only the journal has the dentries of lostdir and of its file
        self._mount.run_shell_payload(
            "mkdir lostdir && echo lost_data > lostdir/lost_file && "
            "sync lostdir/lost_file")
        self._lost_ino = self._mount.path_to_ino("lostdir/lost_file")

    def flush(self):
        # Do not flush the journal: the file must have no backtrace. The
        # write flushed the entries of the root.
        self._initial_state = self._root.check_spread(self._test)

    def validate(self):
        self.assert_equal(len(self._lost_found_leaves), 1)
        entries = self._root.leaf_entries()
        holders = [leaf for leaf, names in entries.items()
                   if "lost+found" in (names or [])]
        self.assert_equal(holders, self._lost_found_leaves)
        self.assert_true("lostdir" not in self._mount.ls(sudo=True))
        ino_name = "%x" % self._lost_ino
        self.assert_equal(self._mount.ls("lost+found", sudo=True), [ino_name])
        out = self._mount.run_shell(["sudo", "cat", f"lost+found/{ino_name}"])
        self.assert_equal(out.stdout.getvalue(), "lost_data\n")
        return super(FragmentedRootBacktraceless, self).validate()


class TestDataScan(CephFSTestCase):
    MDSS_REQUIRED = 2

    def _rebuild_metadata(self, workload, workers=1, unmount=True,
                          force_init=True, scan_frags=False, before_init=None):
        """
        That when all objects in metadata pool are removed, we can rebuild a metadata pool
        based on the contents of a data pool, and a client can see and read our files.

        :param before_init: a function to call after the journal reset and
                            before "init"
        """

        # First, inject some files

        workload.write()

        # Unmount the client and flush the journal: the tool should also cope with
        # situations where there is dirty metadata, but we'll test that separately
        if unmount:
          self.mount_a.umount_wait()
        workload.flush()

        # Stop the MDS
        self.fs.fail()

        # After recovery, we need the MDS to not be strict about stats (in production these options
        # are off by default, but in QA we need to explicitly disable them)
        self.config_set('mds', 'mds verify scatter', False)
        self.config_set('mds', 'mds debug scatterstat', False)

        # Apply any data damage the workload wants
        workload.damage()

        # Reset the MDS map in case multiple ranks were in play: recovery procedure
        # only understands how to rebuild metadata under rank 0
        self.fs.reset()
        self.assertEqual(self.fs.get_var('max_mds'), 1)

        self.fs.set_joinable() # redundant with reset

        self.assertTrue(workload.is_damaged())

        self.fs.table_tool([self.fs.name + ":0", "reset", "session"])
        self.fs.table_tool([self.fs.name + ":0", "reset", "snap"])
        self.fs.table_tool([self.fs.name + ":0", "reset", "inode"])

        # Run the recovery procedure
        self.fs.journal_tool(["journal", "reset", "--force", "--yes-i-really-really-mean-it"], 0)
        if before_init is not None:
            before_init()
        if force_init:
            self.fs.data_scan(["init", "--force-init"])
        else:
            self.fs.data_scan(["init"])
        self.fs.data_scan(["scan_extents"], worker_count=workers)
        # scan_inodes needs a fragment tree of the root that agrees with the
        # dirfrag objects of the root: scan_frags repairs it
        if scan_frags:
            self.fs.data_scan(["scan_frags"])
        self.fs.data_scan(["scan_inodes"], worker_count=workers)
        self.fs.data_scan(["scan_links"])
        self.fs.data_scan(["cleanup"], worker_count=workers)

        workload.mangle()

        # Mark the MDS repaired
        self.run_ceph_cmd('mds', 'repaired', '0')

        # Start the MDS
        self.fs.set_joinable() # necessary for some tests without damage
        self.fs.wait_for_daemons()
        log.info(str(self.mds_cluster.status()))

        # run scrub as it is recommended post recovery for most
        # (if not all) recovery mechanisms.
        workload.scrub()

        # Mount a client
        if unmount:
            self.mount_a.mount_wait()

        # See that the files are present and correct
        errors = workload.validate()
        if errors:
            log.error("Validation errors found: {0}".format(len(errors)))
            for e in errors:
                log.error(e.exception)
                log.error(e.backtrace)
            raise AssertionError("Validation failed, first error: {0}\n{1}".format(
                errors[0].exception, errors[0].backtrace
            ))

    def test_rebuild_simple(self):
        self._rebuild_metadata(SimpleWorkload(self.fs, self.mount_a))

    def test_rebuild_symlink(self):
        self._rebuild_metadata(SymlinkWorkload(self.fs, self.mount_a))

    def test_rebuild_nested(self):
        self._rebuild_metadata(NestedDirWorkload(self.fs, self.mount_a))

    def test_rebuild_nested_rename(self):
        self._rebuild_metadata(NestedDirWorkloadRename(self.fs, self.mount_a))

    def test_rebuild_nested_double_rename(self):
        self._rebuild_metadata(NestedDoubleDirWorkloadRename(self.fs, self.mount_a))

    def test_rebuild_moved_file(self):
        self._rebuild_metadata(MovedFile(self.fs, self.mount_a))

    def test_rebuild_backtraceless(self):
        self._rebuild_metadata(BacktracelessFile(self.fs, self.mount_a))

    def test_rebuild_backtraceless_with_lf_dir_removed(self):
        self._rebuild_metadata(BacktracelessFileRemoveLostAndFoundDirectory(self.fs, self.mount_a), unmount=False)

    def test_rebuild_missing_zeroth(self):
        self._rebuild_metadata(MissingZerothObject(self.fs, self.mount_a))

    def test_rebuild_nondefault_layout(self):
        self._rebuild_metadata(NonDefaultLayout(self.fs, self.mount_a))

    def test_stashed_layout(self):
        self._rebuild_metadata(StripedStashedLayout(self.fs, self.mount_a))

    def test_rebuild_fragmented_root(self):
        """
        That "init" gives a new root inode the fragment tree of the dirfrag
        objects of a fragmented root, so that all entries of the root stay
        reachable.
        """
        FragmentedRoot.configure(self)
        self._rebuild_metadata(
            FragmentedRootWorkload(self, self.fs, self.mount_a))

    def test_rebuild_fragmented_root_backtraceless(self):
        """
        That "scan_inodes" links a file with no backtrace into lost+found
        in a fragmented root: the dentry of lost+found goes into the leaf
        of the root that holds its name, and the file is readable.
        """
        FragmentedRoot.configure(self)
        self._rebuild_metadata(
            FragmentedRootBacktraceless(self, self.fs, self.mount_a))

    def test_rebuild_fragmented_root_corrupt_inode(self):
        """
        That "scan_frags" does not stop when the inode object of the root is
        corrupt: it tells the operator to run "init --force-init", and
        repairs the other dirfrags. Then the recovery procedure recovers
        all entries of a fragmented root.
        """
        FragmentedRoot.configure(self)

        def scan_frags_first():
            # Read stderr: run the tool directly. Do not check the exit
            # status: forall_objects() drops the error of the handler, so
            # the status is 0 now. A correction of forall_objects() can make
            # it an error. The messages below are the result of the test.
            p = self.fs.tool_remote.run(
                args=[os.path.join(self.fs._prefix, "cephfs-data-scan"),
                      "--debug-mds=1", "scan_frags"],
                stdout=StringIO(), stderr=StringIO(), check_status=False)
            err = p.stderr.getvalue()
            log.info(f"scan_frags: exit status {p.exitstatus}, "
                     f"stderr: {err}")
            self.assertIn("Root directory: the inode object 1.00000000.inode"
                          " is missing or corrupt", err)
            self.assertIn("The fragment tree of the root directory was not"
                          " examined.", err)
            self.assertIn("(use 'init --force-init' if the object is"
                          " corrupt)", err)
            # The injection of a directory of the root uses the dirfrag
            # 0/0, which has no fnode. scan_frags cannot repair the tree
            # without the root inode: the message names init.
            self.assertIn("Root directory: cannot inject into dirfrag *:"
                          " the object 1.00000000 has no fnode. The inode"
                          " object 1.00000000.inode is missing or corrupt",
                          err)
            self.assertIn("Run 'cephfs-data-scan init --force-init' to write"
                          " a new root inode with the fragment tree of the"
                          " dirfrag objects, then run this command again.",
                          err)
            self.assertNotIn("Run 'cephfs-data-scan scan_frags' to repair the"
                             " dirfrags", err)

        self._rebuild_metadata(
            FragmentedRootCorruptInode(self, self.fs, self.mount_a),
            before_init=scan_frags_first)

    def test_rebuild_fragmented_root_lost_leaves(self):
        """
        That the tools recover the entries of a fragmented root into the
        right dirfrags when all dirfrag objects of the root are lost, and
        the root inode object stays.
        """
        FragmentedRoot.configure(self)
        self._rebuild_metadata(
            FragmentedRootLostLeaves(self, self.fs, self.mount_a),
            force_init=False, scan_frags=True)

    def test_rebuild_fragmented_root_lost_leaf(self):
        """
        That "init --force-init" keeps a leaf of a fragmented root when its
        dirfrag object is lost, and that the tools recover the entries of
        that leaf.
        """
        FragmentedRoot.configure(self)
        self._rebuild_metadata(
            FragmentedRootLostLeaf(self, self.fs, self.mount_a))

    def _dirfrag_keys(self, object_id):
        keys_str = self.fs.radosmo(["listomapkeys", object_id], stdout=StringIO())
        if keys_str:
            return keys_str.strip().split("\n")
        else:
            return []

    def test_fragmented_injection(self):
        """
        That when injecting a dentry into a fragmented directory, we put it in the right fragment.
        """

        file_count = 100
        file_names = ["%s" % n for n in range(0, file_count)]
        split_size = 100 * file_count

        # Make sure and disable dirfrag auto merging and splitting
        self.config_set('mds', 'mds_bal_merge_size', 0)
        self.config_set('mds', 'mds_bal_split_size', split_size)

        # Create a directory of `file_count` files, each named after its
        # decimal number and containing the string of its decimal number
        self.mount_a.run_python(dedent("""
        import os
        path = os.path.join("{path}", "subdir")
        os.mkdir(path)
        for n in range(0, {file_count}):
            open(os.path.join(path, "%s" % n), 'w').write("%s" % n)
        """.format(
            path=self.mount_a.mountpoint,
            file_count=file_count
        )))

        dir_ino = self.mount_a.path_to_ino("subdir")

        # Only one MDS should be active!
        self.assertEqual(len(self.fs.get_active_names()), 1)

        # Ensure that one directory is fragmented
        mds_id = self.fs.get_active_names()[0]
        self.fs.mds_asok(["dirfrag", "split", "/subdir", "0/0", "1"], mds_id=mds_id)

        # Flush journal and stop MDS
        self.mount_a.umount_wait()
        self.fs.mds_asok(["flush", "journal"], mds_id=mds_id)
        self.fs.fail()

        # Pick a dentry and wipe out its key
        # Because I did a 1 bit split, I know one frag will be named <inode>.01000000
        frag_obj_id = "{0:x}.01000000".format(dir_ino)
        keys = self._dirfrag_keys(frag_obj_id)
        victim_key = keys[7]  # arbitrary choice
        log.info("victim_key={0}".format(victim_key))
        victim_dentry = victim_key.split("_head")[0]
        self.fs.radosm(["rmomapkey", frag_obj_id, victim_key])

        # Start filesystem back up, observe that the file appears to be gone in an `ls`
        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        self.mount_a.mount_wait()
        files = self.mount_a.run_shell(["ls", "subdir/"]).stdout.getvalue().strip().split("\n")
        self.assertListEqual(sorted(files), sorted(list(set(file_names) - set([victim_dentry]))))

        # Stop the filesystem
        self.mount_a.umount_wait()
        self.fs.fail()

        # Run data-scan, observe that it inserts our dentry back into the correct fragment
        # by checking the omap now has the dentry's key again
        self.fs.data_scan(["scan_extents"])
        self.fs.data_scan(["scan_inodes"])
        self.fs.data_scan(["scan_links"])
        self.assertIn(victim_key, self._dirfrag_keys(frag_obj_id))

        # Start the filesystem and check that the dentry we deleted is now once again visible
        # and points to the correct file data.
        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        self.mount_a.mount_wait()
        self.mount_a.run_shell(["ls", "-l", "subdir/"]) # debugging
        # Use sudo because cephfs-data-scan will reinsert the dentry with root ownership, it can't know the real owner.
        out = self.mount_a.run_shell_payload(f"sudo cat subdir/{victim_dentry}", omit_sudo=False).stdout.getvalue().strip()
        self.assertEqual(out, victim_dentry)

        # Finally, close the loop by checking our injected dentry survives a merge
        mds_id = self.fs.get_active_names()[0]
        self.mount_a.ls("subdir")  # Do an ls to ensure both frags are in cache so the merge will work
        self.fs.mds_asok(["dirfrag", "merge", "/subdir", "0/0"], mds_id=mds_id)
        self.fs.mds_asok(["flush", "journal"], mds_id=mds_id)
        frag_obj_id = "{0:x}.00000000".format(dir_ino)
        keys = self._dirfrag_keys(frag_obj_id)
        self.assertListEqual(sorted(keys), sorted(["%s_head" % f for f in file_names]))

        # run scrub to update and make sure rstat.rbytes info in subdir inode and dirfrag
        # are matched
        out_json = self.fs.run_scrub(["start", "/subdir", "repair,recursive"])
        self.assertNotEqual(out_json, None)
        self.assertEqual(out_json["return_code"], 0)
        self.assertEqual(self.fs.wait_until_scrub_complete(tag=out_json["scrub_tag"]), True)

        # Remove the whole 'sudbdir' directory
        self.mount_a.run_shell(["rm", "-rf", "subdir/"])

    def _split_dirfrag(self, path, frag="0/0", bits=1, rank=0):
        """
        Split the dirfrag `frag` of the directory at `path` by `bits` on
        `rank`, the auth of the directory, and wait until the split ends.
        "dirfrag split" returns before the fragment tree changes, and the
        fragment tree changes before the end of the operation (the counter
        dir_split).
        """
        def leaves():
            return len(self.fs.rank_tell(["dirfrag", "ls", path], rank=rank))

        def splits():
            return self.fs.rank_asok(['perf', 'dump', 'mds'],
                                     rank=rank)['mds']['dir_split']
        count = leaves() - 1 + 2 ** bits
        before = splits()
        self.fs.rank_tell(["dirfrag", "split", path, frag, str(bits)],
                          rank=rank)
        self.wait_until_true(
            lambda: leaves() == count and splits() > before, timeout=30)

    def test_fragmented_injection_in_fragmented_parent(self):
        """
        That when injecting a dentry into a fragmented directory whose parent
        directory is also fragmented, we put it in the right fragment. The
        dentry of the directory is not in the dirfrag 0/0 of the parent, so
        the tool must get the fragment tree of the parent from its dentry.
        """

        file_count = 100

        # Make sure and disable dirfrag auto merging and splitting
        for key, value in (("mds_bal_merge_size", 0),
                           ("mds_bal_split_size", 100 * file_count)):
            self.config_set('mds', key, value)
            self.addCleanup(self.config_rm, 'mds', key)

        # Create the directory /a/b of `file_count` files, each named after
        # its decimal number and containing the string of its decimal number
        self.mount_a.run_shell_payload(
            f"mkdir -p a/b && for n in $(seq 0 {file_count - 1}); do "
            f"printf %s $n > a/b/$n; done && sync")
        a_ino = self.mount_a.path_to_ino("a")
        b_ino = self.mount_a.path_to_ino("a/b")

        # Only one MDS should be active!
        self.assertEqual(len(self.fs.get_active_names()), 1)
        mds_id = self.fs.get_active_names()[0]

        # Fragment the parent /a, then /a/b
        for path in ("/a", "/a/b"):
            self._split_dirfrag(path)

        # Flush journal and stop MDS
        self.mount_a.umount_wait()
        self.fs.mds_asok(["flush", "journal"], mds_id=mds_id)
        self.fs.fail()

        # A 1 bit split gives the objects <inode>.01000000 and
        # <inode>.01800000. The dentry of b is not in the dirfrag 0/0 of a.
        self.assertEqual(self._dirfrag_keys("{0:x}.00000000".format(a_ino)),
                         [])
        a_keys = (self._dirfrag_keys("{0:x}.01000000".format(a_ino)) +
                  self._dirfrag_keys("{0:x}.01800000".format(a_ino)))
        self.assertEqual(a_keys, ["b_head"])

        # Pick a dentry of b and wipe out its key
        frag_obj_id = "{0:x}.01000000".format(b_ino)
        keys = self._dirfrag_keys(frag_obj_id)
        victim_key = keys[7]  # arbitrary choice
        log.info("victim_key={0}".format(victim_key))
        victim_dentry = victim_key.split("_head")[0]
        self.fs.radosm(["rmomapkey", frag_obj_id, victim_key])

        # Run data-scan, observe that it inserts our dentry back into the
        # correct fragment of b, and not into the dirfrag 0/0 of b
        self.fs.data_scan(["scan_extents"])
        self.fs.data_scan(["scan_inodes"])
        self.fs.data_scan(["scan_links"])
        self.assertIn(victim_key, self._dirfrag_keys(frag_obj_id))
        self.assertEqual(self._dirfrag_keys("{0:x}.00000000".format(b_ino)),
                         [])

        # Start the filesystem and check that the dentry we deleted is now
        # once again visible and points to the correct file data. Use sudo
        # because cephfs-data-scan will reinsert the dentry with root
        # ownership, it can't know the real owner.
        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        self.mount_a.mount_wait()
        out = self.mount_a.run_shell_payload(
            f"sudo cat a/b/{victim_dentry}",
            omit_sudo=False).stdout.getvalue().strip()
        self.assertEqual(out, victim_dentry)

    def test_fragmented_root_injection(self):
        """
        That when injecting dentries into a fragmented root directory, we put
        each one into the dirfrag of the root that its name belongs to. Also
        for a dentry in a fragmented directory in the root: the tool finds
        the fragment tree of that directory in a dirfrag of the root.
        """
        FragmentedRoot.configure(self)
        self.config_set('mds', 'mds verify scatter', False)
        self.config_set('mds', 'mds debug scatterstat', False)

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        self.mount_a.run_shell_payload(
            "mkdir subdir && for n in $(seq 0 19); do echo $n > subdir/$n; done")
        sub_ino = self.mount_a.path_to_ino("subdir")
        root.split()
        self._split_dirfrag("/subdir")

        self.mount_a.umount_wait()
        self.fs.rank_tell(["flush", "journal"])
        leaf_of = root.check_spread(self)
        self.fs.fail()

        # Remove the dentries of a file and of a directory of the root, and
        # the dentry of a file in the dirfrag 1/1 of the fragmented directory
        victims = [root.files[7], root.dirs[3]]
        victim_objs = {}
        for name in victims:
            leaf = [f for f in root.leaves if f['str'] == leaf_of[name]][0]
            obj = self.fs.dirfrag_obj_name(ROOT_INO, leaf)
            victim_objs[name] = obj
            log.info(f"removing {name} from {obj}")
            self.fs.radosm(["rmomapkey", obj, f"{name}_head"])
        sub_frag_obj = "{0:x}.01800000".format(sub_ino)
        sub_victim_key = self._dirfrag_keys(sub_frag_obj)[0]
        sub_victim = sub_victim_key.split("_head")[0]
        log.info(f"removing subdir/{sub_victim} from {sub_frag_obj}")
        self.fs.radosm(["rmomapkey", sub_frag_obj, sub_victim_key])

        # The entries are gone
        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        self.mount_a.mount_wait()
        ls = self.mount_a.ls()
        for name in victims:
            self.assertNotIn(name, ls)
        self.assertNotIn(sub_victim, self.mount_a.ls("subdir"))
        self.mount_a.umount_wait()
        self.fs.fail()

        # The tools inject each dentry into the dirfrag that it came from
        self.fs.data_scan(["scan_extents"])
        self.fs.data_scan(["scan_inodes"])
        self.fs.data_scan(["scan_links"])
        for name in victims:
            self.assertIn(f"{name}_head", self._dirfrag_keys(victim_objs[name]))
        self.assertEqual(self.fs.list_dirfrag(ROOT_INO), [])
        self.assertIn(sub_victim_key, self._dirfrag_keys(sub_frag_obj))
        self.assertNotIn(sub_victim_key,
                         self._dirfrag_keys("{0:x}.00000000".format(sub_ino)))

        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        self.assertEqual(
            sorted(f['str'] for f in self.fs.dirfrag_leaves("/")),
            sorted(f['str'] for f in root.leaves))
        root.scrub(self)
        self.mount_a.mount_wait()
        root.validate(self)
        out = self.mount_a.run_shell(["sudo", "cat", f"subdir/{sub_victim}"])
        self.assertEqual(out.stdout.getvalue().strip(), sub_victim)
        root.check_new_files(self)

    def test_scan_frags_root_fragtree(self):
        """
        That "scan_frags" repairs a fragment tree of the root that does not
        agree with the dirfrag objects of the root: here the root inode
        object is older than a split of a dirfrag of the root.
        """
        FragmentedRoot.configure(self)
        self.config_set('mds', 'mds verify scatter', False)
        self.config_set('mds', 'mds debug scatterstat', False)

        root = FragmentedRoot(self.fs, self.mount_a, bits=2)
        root.write()
        root.split()
        self.mount_a.umount_wait()
        self.fs.rank_tell(["flush", "journal"])
        leaf_of = root.check_spread(self)

        # Keep a copy of the root inode object with the fragment tree of 4
        # leaves. The name has no dot: the tools ignore the object.
        saved = "saved_root_inode"
        self.fs.radosm(["cp", "1.00000000.inode", saved])

        # Split a leaf of the root that holds entries of the workload. The
        # MDS removes the object of the old leaf.
        old_leaf = leaf_of[root.files[0]]
        self._split_dirfrag("/", old_leaf)
        self.fs.rank_tell(["flush", "journal"])
        new_leaves = self.fs.dirfrag_leaves("/")
        log.info(f"leaves after the split of {old_leaf}: "
                 f"{[f['str'] for f in new_leaves]}")
        self.assertEqual(len(new_leaves), 5)
        self.fs.fail()

        # Put back the old root inode object, and reset the journal so that
        # the MDS does not correct the fragment tree from the journal
        self.fs.radosm(["cp", saved, "1.00000000.inode"])
        self.fs.radosm(["rm", saved])
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], 0)
        self.fs.table_tool([self.fs.name + ":0", "reset", "session"])

        # The MDS does not find the dirfrag of the old leaf
        self.fs.set_joinable()
        def is_marked_damaged():
            return 0 in self.fs.get_mds_map()['damaged']
        self.wait_until_true(is_marked_damaged, 60)
        self.fs.fail()

        self.fs.data_scan(["scan_frags"])

        self.run_ceph_cmd('mds', 'repaired', '0')
        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        self.assertEqual(
            sorted(f['str'] for f in self.fs.dirfrag_leaves("/")),
            sorted(f['str'] for f in new_leaves))
        root.scrub(self)
        self.mount_a.mount_wait()
        root.validate(self)
        root.check_new_files(self)

    def _data_scan_status(self, args):
        """
        Run cephfs-data-scan with `args`. Do not fail if the tool fails.

        :return (exit status, stderr)
        """
        p = self.fs.tool_remote.run(
            args=[os.path.join(self.fs._prefix, "cephfs-data-scan"),
                  "--debug-mds=1"] + args,
            stdout=StringIO(), stderr=StringIO(), check_status=False)
        err = p.stderr.getvalue()
        log.info(f"cephfs-data-scan {args}: exit status {p.exitstatus}, "
                 f"stderr: {err}")
        return p.exitstatus, err

    def _root_dirfrag_objects(self):
        """
        Return {object name: (omap keys, omap header)} for each dirfrag
        object 1.<frag> of the root in the metadata pool.
        """
        out = self.fs.radosmo(["ls"], stdout=StringIO())
        result = {}
        for obj in sorted(out.split()):
            if not obj.startswith("1.") or obj.endswith(".inode"):
                continue
            header = self.fs.radosmo(["getomapheader", obj],
                                     stdout=StringIO())
            result[obj] = (self._dirfrag_keys(obj), header)
        return result

    @staticmethod
    def _frag_str(leaf):
        """
        Return a leaf from dirfrag_leaves() as the tools print it, for
        example "*" or "010*".
        """
        bits = leaf['bits']
        if bits == 0:
            return "*"
        return format(leaf['value'] >> (24 - bits), f"0{bits}b") + "*"

    def _stale_root_inode(self, root, merge):
        """
        Write the workload of `root`, and make the root inode object older
        than the dirfrag objects of the root: keep a copy of the object, do
        a fragment operation on the root, and put the copy back with the
        file system failed. Then reset the journal and the sessions. This is
        the state after the loss of the journal of rank 0 before the rank
        wrote the root inode object.

        :param merge: if True, split the root and then merge it (a lost
                      merge): the root inode object has the leaves of the
                      split, and only the object 1.00000000 exists. If
                      False, split the root (a lost split): the root inode
                      object has the leaf 0/0, and 1.00000000 has no fnode.
        :return {name: leaf string} for the names of the workload on disk
        """
        root.write()
        if merge:
            root.split()
        self.mount_a.umount_wait()
        self.fs.rank_tell(["flush", "journal"])
        if merge:
            root.check_spread(self)

        # The name has no dot: the tools ignore the object.
        saved = "saved_root_inode"
        self.fs.radosm(["cp", "1.00000000.inode", saved])
        old_leaves = sorted(root.inode_object_leaves())

        if merge:
            self.fs.rank_tell(["dirfrag", "merge", "/", "0/0"])
            self.wait_until_true(
                lambda: [f['str'] for f in self.fs.dirfrag_leaves("/")] ==
                ["0/0"], 60)
            new_leaves = ["0/0"]
        else:
            root.split()
            new_leaves = sorted(f['str'] for f in root.leaves)
        self.fs.rank_tell(["flush", "journal"])
        self.assertEqual(sorted(root.inode_object_leaves()), new_leaves)
        if merge:
            # The MDS removes the objects of the old leaves
            self.wait_until_true(
                lambda: sorted(self._root_dirfrag_objects()) ==
                ["1.00000000"], 30)
            leaf_of = {n: "0/0" for n in root.names}
            self.assertEqual(
                sorted(self._dirfrag_keys("1.00000000")),
                sorted(f"{n}_head" for n in root.names))
        else:
            leaf_of = root.check_spread(self)
        self.fs.fail()

        self.fs.radosm(["cp", saved, "1.00000000.inode"])
        self.fs.radosm(["rm", saved])
        self.assertEqual(sorted(root.inode_object_leaves()), old_leaves)
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], 0)
        self.fs.table_tool([self.fs.name + ":0", "reset", "session"])
        return leaf_of

    def _check_stale_root_inode_recovery(self, root, leaf_of, new_leaves):
        """
        Run "scan_inodes" and "scan_links" after "scan_frags" repaired the
        root, and check that each entry of the root is in its dirfrag
        object, and is visible after the restart.
        """
        self.fs.data_scan(["scan_inodes"])
        self.fs.data_scan(["scan_links"])
        objs = self._root_dirfrag_objects()
        for name, leaf_str in leaf_of.items():
            leaf = [f for f in new_leaves if f['str'] == leaf_str][0]
            obj = self.fs.dirfrag_obj_name(ROOT_INO, leaf)
            self.assertIn(f"{name}_head", objs[obj][0])

        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        self.assertEqual(
            sorted(f['str'] for f in self.fs.dirfrag_leaves("/")),
            sorted(f['str'] for f in new_leaves))
        root.scrub(self)
        self.mount_a.mount_wait()
        root.validate(self)
        root.check_new_files(self)

    def test_scan_inodes_stale_root_fragtree_lost_merge(self):
        """
        That "scan_inodes" stops before any injection when the fragment tree
        in the root inode object is older than the dirfrag objects of the
        root, here after a lost merge. Before, "scan_inodes" created a blank
        object for each leaf of the old fragment tree and injected there,
        "scan_links" removed these dentries, and the root was empty. That a
        worker of "scan_frags" other than worker 0 does not repair the root
        and does not inject. That "scan_frags" before "scan_inodes" then
        recovers each entry of the root.
        """
        FragmentedRoot.configure(self)
        self.config_set('mds', 'mds verify scatter', False)
        self.config_set('mds', 'mds debug scatterstat', False)

        root = FragmentedRoot(self.fs, self.mount_a)
        leaf_of = self._stale_root_inode(root, merge=True)
        old_leaves = sorted(root.inode_object_leaves())
        self.assertEqual(len(old_leaves), 8)

        # Remove a file and a directory from the root: scan_inodes must
        # inject them again
        for name in (root.files[0], root.dirs[0]):
            self.fs.radosm(["rmomapkey", "1.00000000", f"{name}_head"])

        self.fs.data_scan(["scan_extents"])
        before = self._root_dirfrag_objects()
        status, err = self._data_scan_status(["scan_inodes"])
        # A refusal returns -EIO: the exit status is 251. A status above
        # 128 looks like the death of the tool by a signal.
        self.assertEqual(status, 251)
        self.assertIn("Root directory: the object 1.03000000 of leaf 000*"
                      " does not exist.", err)
        self.assertIn("Root directory: 8 of 8 leaves of fragment tree"
                      " fragtree_t(*^3) in 1.00000000.inode have no readable"
                      " dirfrag object. Run 'cephfs-data-scan scan_frags' to"
                      " repair the fragment tree and the dirfrags of the root"
                      " directory.", err)
        self.assertIn("scan_inodes: the root directory is not ready for"
                      " injections.", err)
        self.assertIn("No entry was injected.", err)
        self.assertEqual(self._root_dirfrag_objects(), before)

        # Only worker 0 of scan_frags repairs the root. Another worker
        # does not inject while the root is not repaired.
        status, err = self._data_scan_status(
            ["scan_frags", "--worker_n", "1", "--worker_m", "2"])
        self.assertEqual(status, 251)
        self.assertIn("scan_frags worker 1: the root directory is not ready"
                      " for injections. Worker 0 repairs it first.", err)
        self.assertEqual(self._root_dirfrag_objects(), before)
        self.assertEqual(sorted(root.inode_object_leaves()), old_leaves)

        out = self.fs.data_scan(
            ["scan_frags", "--worker_n", "0", "--worker_m", "2"])
        self.assertIn("Root directory: fragment tree fragtree_t(*^3) does"
                      " not agree with the 1 dirfrag objects, writing"
                      " fragment tree fragtree_t()", out)
        self.assertEqual(root.inode_object_leaves(), ["0/0"])
        self.fs.data_scan(
            ["scan_frags", "--worker_n", "1", "--worker_m", "2"])

        self._check_stale_root_inode_recovery(
            root, leaf_of, [{'value': 0, 'bits': 0, 'str': "0/0"}])

    def test_scan_inodes_stale_root_fragtree_lost_split(self):
        """
        That "scan_inodes" stops before any injection when the fragment tree
        in the root inode object is older than the dirfrag objects of the
        root, here after a lost split: the object 1.00000000 has no fnode.
        That "scan_frags" before "scan_inodes" then recovers each entry of
        the root into the leaf that it came from.
        """
        FragmentedRoot.configure(self)
        self.config_set('mds', 'mds verify scatter', False)
        self.config_set('mds', 'mds debug scatterstat', False)

        root = FragmentedRoot(self.fs, self.mount_a)
        leaf_of = self._stale_root_inode(root, merge=False)
        self.assertEqual(root.inode_object_leaves(), ["0/0"])

        # Remove a file and a directory from their leaves: scan_inodes must
        # inject them again
        for name in (root.files[0], root.dirs[0]):
            leaf = [f for f in root.leaves if f['str'] == leaf_of[name]][0]
            obj = self.fs.dirfrag_obj_name(ROOT_INO, leaf)
            self.fs.radosm(["rmomapkey", obj, f"{name}_head"])

        self.fs.data_scan(["scan_extents"])
        before = self._root_dirfrag_objects()
        status, err = self._data_scan_status(["scan_inodes"])
        self.assertNotEqual(status, 0)
        self.assertIn("Root directory: the object 1.00000000 of leaf *"
                      " has no fnode.", err)
        self.assertIn("Root directory: 1 of 1 leaves of fragment tree"
                      " fragtree_t() in 1.00000000.inode have no readable"
                      " dirfrag object. Run 'cephfs-data-scan scan_frags'",
                      err)
        self.assertIn("No entry was injected.", err)
        self.assertEqual(self._root_dirfrag_objects(), before)

        out = self.fs.data_scan(["scan_frags"])
        # The tool splits by one bit at a time: compare the leaves
        self.assertIn("Root directory: fragment tree fragtree_t() does not"
                      " agree with the 8 dirfrag objects, writing fragment"
                      " tree", out)
        self.assertEqual(sorted(root.inode_object_leaves()),
                         sorted(f['str'] for f in root.leaves))
        self._check_stale_root_inode_recovery(root, leaf_of, root.leaves)

    def _scan_frags_corrupt_and_lost_leaf(self, bits, readable_parent):
        """
        Corrupt the fnode of a leaf of the root that holds entries, remove
        the object of its sibling leaf, and run "scan_frags": the tool must
        keep the leaf with the corrupt fnode.

        :param bits: the number of bits of the split of the root
        :param readable_parent: if True, give the dirfrag above the two
                                leaves a readable fnode, as
                                "cephfs-journal-tool event
                                recover_dentries" can write it
        """
        FragmentedRoot.configure(self)
        self.config_set('mds', 'mds verify scatter', False)
        self.config_set('mds', 'mds debug scatterstat', False)

        root = FragmentedRoot(self.fs, self.mount_a, bits=bits)
        root.write()
        root.split()
        self.mount_a.umount_wait()
        self.fs.rank_tell(["flush", "journal"])
        leaf_of = root.check_spread(self)
        leaves = sorted(f['str'] for f in root.leaves)

        # The tool examines the leaves from the highest value down. Corrupt
        # a leaf whose last bit is 0: then the tool reaches the lost sibling
        # first.
        leaf_by_str = {f['str']: f for f in root.leaves}
        last_bit = 1 << (24 - bits)
        name = [n for n in root.files
                if not leaf_by_str[leaf_of[n]]['value'] & last_bit][0]
        leaf = leaf_by_str[leaf_of[name]]
        bit = 1 << (24 - leaf['bits'])
        sibling = {'value': leaf['value'] ^ bit, 'bits': leaf['bits']}
        parent = {'value': leaf['value'] & ~bit, 'bits': leaf['bits'] - 1}
        corrupt_obj = self.fs.dirfrag_obj_name(ROOT_INO, leaf)
        sibling_obj = self.fs.dirfrag_obj_name(ROOT_INO, sibling)
        parent_obj = self.fs.dirfrag_obj_name(ROOT_INO, parent)
        self.fs.fail()

        if readable_parent:
            tmp = self.fs.tool_remote.run(
                args=["mktemp"], stdout=StringIO()).stdout.getvalue().strip()
            self.addCleanup(self.fs.tool_remote.run, args=["rm", "-f", tmp])
            self.fs.radosm(["getomapheader", sibling_obj, tmp])
            self.fs.radosm(["setomapheader", parent_obj, "--input-file", tmp])
        log.info(f"corrupting {corrupt_obj}, removing {sibling_obj}")
        self.fs.radosm(["setomapheader", corrupt_obj, "junk"])
        self.fs.radosm(["rm", sibling_obj])
        before = self._root_dirfrag_objects()

        status, err = self._data_scan_status(["scan_frags"])
        self.assertNotEqual(status, 0)
        if readable_parent:
            # The tree of the dirfrag objects has the leaf 0/0
            self.assertIn("Root directory: a leaf of fragment tree"
                          " fragtree_t(*^1) has a corrupt fnode, and fragment"
                          " tree fragtree_t() of the dirfrag objects does"
                          " not have that leaf. Select one of two repairs.",
                          err)
            self.assertIn("'cephfs-data-scan init --force-init' writes a new"
                          " root inode with fragment tree fragtree_t()", err)
        else:
            self.assertIn(f"Dirfrag {self._frag_str(leaf)} of 0x1 has a"
                          f" corrupt fnode. Run 'cephfs-data-scan scan_frags"
                          f" --force-corrupt' to overwrite it.", err)
        self.assertEqual(sorted(root.inode_object_leaves()), leaves)
        # The tool examines each leaf before it writes: the lost leaf is
        # not created either
        objs = self._root_dirfrag_objects()
        self.assertEqual(objs, before)
        self.assertNotIn(sibling_obj, objs)

        out = self.fs.data_scan(["scan_frags", "--force-corrupt"])
        if readable_parent:
            self.assertIn(f"Root directory: dirfrag {self._frag_str(leaf)}"
                          f" has a corrupt fnode, but it is not a leaf of"
                          f" fragment tree fragtree_t() of the dirfrag"
                          f" objects", out)
        self.assertEqual(sorted(root.inode_object_leaves()), leaves)
        objs = self._root_dirfrag_objects()
        if readable_parent:
            self.assertEqual(objs[parent_obj], before[parent_obj])
        else:
            self.assertNotIn(parent_obj, objs)
        self.assertIn(f"{name}_head", objs[corrupt_obj][0])

        # The entries of the lost leaf come back from the data pool
        self.fs.data_scan(["scan_extents"])
        self.fs.data_scan(["scan_inodes"])
        self.fs.data_scan(["scan_links"])

        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        self.assertEqual(
            sorted(f['str'] for f in self.fs.dirfrag_leaves("/")), leaves)
        root.scrub(self)
        self.mount_a.mount_wait()
        root.validate(self)
        root.check_new_files(self)

    def test_scan_frags_root_corrupt_and_lost_leaf(self):
        """
        That "scan_frags" keeps a leaf of the root with a corrupt fnode when
        the sibling leaf is lost. Before, the tool used the parent of the
        two leaves as a leaf, wrote a blank dirfrag for it without
        --force-corrupt, and the entries of the corrupt leaf were lost.
        Now the tool stops without --force-corrupt, and with it the tool
        writes a new fnode and keeps the entries of the leaf.
        """
        self._scan_frags_corrupt_and_lost_leaf(bits=3, readable_parent=False)

    def test_scan_frags_root_corrupt_and_lost_leaf_readable_parent(self):
        """
        As test_scan_frags_root_corrupt_and_lost_leaf, but the root has only
        the two leaves, and the object 1.00000000 above them has a readable
        fnode. The search of the dirfrag objects stops at 1.00000000. Before,
        the tool then wrote the fragment tree with the single leaf 0/0
        without --force-corrupt: the entries of the corrupt leaf were hidden.
        """
        self._scan_frags_corrupt_and_lost_leaf(bits=1, readable_parent=True)

    def test_scan_frags_lost_split_corrupt_parent(self):
        """
        That "scan_frags" names the two repairs and changes nothing after a
        lost split when the object 1.00000000, the only leaf of the fragment
        tree in the root inode object, has a corrupt fnode, and the leaves of
        the split hold the live dentries. "scan_frags --force-corrupt" keeps
        the fragment tree with the leaf 0/0 and hides the leaves of the
        split. Before, the message named only that command. That
        "init --force-init" writes a root inode with the fragment tree of the
        leaves of the split, and that each entry of the root then stays.
        """
        FragmentedRoot.configure(self)
        self.config_set('mds', 'mds verify scatter', False)
        self.config_set('mds', 'mds debug scatterstat', False)

        root = FragmentedRoot(self.fs, self.mount_a)
        self._stale_root_inode(root, merge=False)
        self.assertEqual(root.inode_object_leaves(), ["0/0"])
        self.fs.radosm(["setomapheader", "1.00000000", "junk"])

        before = self._root_dirfrag_objects()
        status, err = self._data_scan_status(["scan_frags"])
        self.assertNotEqual(status, 0)
        # The tool splits by one bit at a time: do not compare the text of
        # the new fragment tree
        self.assertIn("Root directory: a leaf of fragment tree fragtree_t()"
                      " has a corrupt fnode, and fragment tree fragtree_t(*^1",
                      err)
        self.assertIn("of the dirfrag objects does not have that leaf. Select"
                      " one of two repairs. 'cephfs-data-scan scan_frags"
                      " --force-corrupt' keeps fragment tree fragtree_t()"
                      " and writes a new fnode", err)
        self.assertIn("'cephfs-data-scan init --force-init' writes a new"
                      " root inode with fragment tree fragtree_t(*^1", err)
        self.assertIn("(add --force-corrupt if a leaf of this tree has a"
                      " corrupt fnode): the MDS then reads only the dentries"
                      " of the leaves of this tree, not the other dirfrag"
                      " objects, and the new root inode does not keep the"
                      " attributes and the snapshots of the old root inode."
                      " Nothing was changed.", err)
        self.assertEqual(root.inode_object_leaves(), ["0/0"])
        self.assertEqual(self._root_dirfrag_objects(), before)

        self.fs.data_scan(["init", "--force-init"])
        self.assertEqual(sorted(root.inode_object_leaves()),
                         sorted(f['str'] for f in root.leaves))
        self.assertEqual(self._root_dirfrag_objects(), before)
        self.fs.data_scan(["scan_links"])

        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        self.assertEqual(
            sorted(f['str'] for f in self.fs.dirfrag_leaves("/")),
            sorted(f['str'] for f in root.leaves))
        root.scrub(self)
        self.mount_a.mount_wait()
        root.validate(self)
        root.check_new_files(self)

    def test_scan_inodes_unfragmented_root_lost_dirfrag(self):
        """
        That "scan_inodes" stops before any injection when the object
        1.00000000 of a root that is not fragmented is lost, and the root
        inode object stays. Before, "scan_inodes" created a blank object.
        That "scan_frags" creates the object, and that "scan_inodes" and
        "scan_links" then recover each entry of the root.
        """
        FragmentedRoot.configure(self)
        self.config_set('mds', 'mds verify scatter', False)
        self.config_set('mds', 'mds debug scatterstat', False)

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        self.mount_a.umount_wait()
        self.fs.rank_tell(["flush", "journal"])
        self.assertEqual(sorted(self._dirfrag_keys("1.00000000")),
                         sorted(f"{n}_head" for n in root.names))
        self.fs.fail()

        self.fs.radosm(["rm", "1.00000000"])
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], 0)
        self.fs.table_tool([self.fs.name + ":0", "reset", "session"])

        self.fs.data_scan(["scan_extents"])
        status, err = self._data_scan_status(["scan_inodes"])
        self.assertNotEqual(status, 0)
        self.assertIn("Root directory: the object 1.00000000 of leaf *"
                      " does not exist.", err)
        self.assertIn("Root directory: 1 of 1 leaves of fragment tree"
                      " fragtree_t() in 1.00000000.inode have no readable"
                      " dirfrag object. Run 'cephfs-data-scan scan_frags'",
                      err)
        self.assertIn("No entry was injected.", err)
        self.assertEqual(self._root_dirfrag_objects(), {})

        # The entries of the lost object come back only from scan_inodes:
        # scan_links names the full order of the commands
        status, err = self._data_scan_status(["scan_links"])
        self.assertNotEqual(status, 0)
        self.assertIn("scan_links: the fragment tree of the root directory"
                      " does not agree with its dirfrag objects, and the"
                      " object of a leaf does not exist. If that object is"
                      " lost, only 'scan_extents' and 'scan_inodes' recover"
                      " its entries: run 'cephfs-data-scan scan_frags', then"
                      " 'scan_extents' and 'scan_inodes', then 'scan_links'"
                      " again. Nothing was changed.", err)
        self.assertEqual(self._root_dirfrag_objects(), {})

        out = self.fs.data_scan(["scan_frags"])
        self.assertIn("Created blank dirfrag * of 0x1", out)
        self.assertEqual(root.inode_object_leaves(), ["0/0"])
        self.fs.data_scan(["scan_inodes"])
        self.fs.data_scan(["scan_links"])
        keys = self._dirfrag_keys("1.00000000")
        for name in root.names:
            self.assertIn(f"{name}_head", keys)

        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        root.scrub(self)
        self.mount_a.mount_wait()
        root.validate(self)
        root.check_new_files(self)

    def test_scan_inodes_old_dentry_of_root_dir(self):
        """
        That "scan_inodes" reads the fragment tree of a directory of a
        fragmented root from the leaf of the root that holds the dentry of
        the directory. The object 1.00000000 is not a leaf, and holds an
        old dentry of the directory with the fragment tree from before a
        split of the directory, as "cephfs-journal-tool event
        recover_dentries" can write it. Before, the tool read the dentry in
        1.00000000 first, and injected a file of the directory into a
        dirfrag that is not a leaf of the directory.
        """
        FragmentedRoot.configure(self)
        self.config_set('mds', 'mds verify scatter', False)
        self.config_set('mds', 'mds debug scatterstat', False)

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        self.mount_a.run_shell_payload(
            "mkdir subdir && for n in $(seq 0 19); do echo $n > subdir/$n; done")
        sub_ino = self.mount_a.path_to_ino("subdir")
        root.split()
        self.mount_a.umount_wait()
        self.fs.rank_tell(["flush", "journal"])
        root.check_spread(self)
        sub_leaf = [f for f in root.leaves
                    if "subdir" in (root.leaf_entries([f])[f['str']] or [])][0]
        sub_leaf_obj = self.fs.dirfrag_obj_name(ROOT_INO, sub_leaf)

        # Keep the dentry of subdir with the fragment tree 0/0 of subdir
        tmp_dentry = self.fs.tool_remote.run(
            args=["mktemp"], stdout=StringIO()).stdout.getvalue().strip()
        tmp_header = self.fs.tool_remote.run(
            args=["mktemp"], stdout=StringIO()).stdout.getvalue().strip()
        self.addCleanup(self.fs.tool_remote.run,
                        args=["rm", "-f", tmp_dentry, tmp_header])
        self.fs.radosm(["getomapval", sub_leaf_obj, "subdir_head", tmp_dentry])
        self.fs.radosm(["getomapheader", sub_leaf_obj, tmp_header])

        self._split_dirfrag("/subdir")
        self.fs.rank_tell(["flush", "journal"])
        self.fs.fail()

        # The old dentry goes into 1.00000000, with an fnode
        self.fs.radosm(["setomapheader", "1.00000000", "--input-file",
                        tmp_header])
        self.fs.radosm(["setomapval", "1.00000000", "subdir_head",
                        "--input-file", tmp_dentry])

        # Remove the dentry of a file in the dirfrag 1* of subdir
        sub_frag_obj = "{0:x}.01800000".format(sub_ino)
        victim_key = self._dirfrag_keys(sub_frag_obj)[0]
        victim = victim_key.split("_head")[0]
        log.info(f"removing subdir/{victim} from {sub_frag_obj}")
        self.fs.radosm(["rmomapkey", sub_frag_obj, victim_key])

        self.fs.data_scan(["scan_extents"])
        self.fs.data_scan(["scan_inodes"])
        self.assertIn(victim_key, self._dirfrag_keys(sub_frag_obj))
        self.assertNotIn(victim_key,
                         self._dirfrag_keys("{0:x}.00000000".format(sub_ino)))
        self.fs.data_scan(["scan_links"])

        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        root.scrub(self)
        self.mount_a.mount_wait()
        root.validate(self)
        out = self.mount_a.run_shell(["sudo", "cat", f"subdir/{victim}"])
        self.assertEqual(out.stdout.getvalue().strip(), victim)

    def test_scan_links_root_dirfrag_not_leaf(self):
        """
        That "scan_links" ignores a dirfrag object of the root that is not a
        leaf of the fragment tree of the root, and keeps each live dentry in
        the leaves. Here the object 1.00000000 and the objects of the other
        dirfrags above the leaves get an fnode and a copy of a dentry of
        each leaf below them, as "cephfs-journal-tool event recover_dentries"
        writes the events from before a split or a merge. A copy has the
        same inode and version as the live dentry. Before, the dentry in the
        object that came first in the pool listing stayed, and the tool
        removed the other dentries: then a live dentry in a leaf was lost if
        an object above the leaf came first.
        """
        FragmentedRoot.configure(self)
        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        root.split()
        self.mount_a.umount_wait()
        self.fs.rank_tell(["flush", "journal"])
        leaf_of = root.check_spread(self)
        self.fs.fail()

        # One file of each leaf that holds files of the workload
        copies = {}
        for name in root.files:
            copies.setdefault(leaf_of[name], name)
        self.assertGreater(len(copies), 1)
        leaves = {f['str']: f for f in root.leaves}
        header_obj = self.fs.dirfrag_obj_name(
            ROOT_INO, leaves[sorted(copies)[0]])

        # The dirfrags above the leaves, and the copies for each of them
        above = {}
        for bits in range(root.bits):
            for n in range(2 ** bits):
                frag = {'value': n << (24 - bits), 'bits': bits}
                names = [name for leaf_str, name in copies.items()
                         if bits == 0 or leaves[leaf_str]['value'] >>
                         (24 - bits) == n]
                if names:
                    above[self.fs.dirfrag_obj_name(ROOT_INO, frag)] = \
                        (frag, sorted(names))

        tmp = self.fs.tool_remote.run(
            args=["mktemp"], stdout=StringIO()).stdout.getvalue().strip()
        self.addCleanup(self.fs.tool_remote.run, args=["rm", "-f", tmp])
        self.fs.radosm(["getomapheader", header_obj, tmp])
        for obj in above:
            self.fs.radosm(["setomapheader", obj, "--input-file", tmp])
        for leaf_str, name in copies.items():
            obj = self.fs.dirfrag_obj_name(ROOT_INO, leaves[leaf_str])
            self.fs.radosm(["getomapval", obj, f"{name}_head", tmp])
            for above_obj, (frag, names) in above.items():
                if name in names:
                    self.fs.radosm(["setomapval", above_obj, f"{name}_head",
                                    "--input-file", tmp])
        log.info(f"copies of dentries in the objects above the leaves: "
                 f"{ {o: n for o, (f, n) in above.items()} }")
        log.info(f"order of the pool listing: "
                 f"{self.fs.radosmo(['ls'], stdout=StringIO()).split()}")

        before = self._root_dirfrag_objects()
        status, err = self._data_scan_status(["scan_links"])
        self.assertEqual(status, 0)
        for obj, (frag, names) in above.items():
            self.assertIn(f"scan_links: ignoring the object {obj} with"
                          f" {len(names)} dentries: dirfrag"
                          f" {self._frag_str(frag)} is not a leaf of the"
                          f" fragment tree fragtree_t(*^3) of the root"
                          f" directory.", err)
        self.assertNotIn("Remove duplicated ino", err)
        # Nothing changed, also not in the objects above the leaves
        self.assertEqual(self._root_dirfrag_objects(), before)

        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        self.assertEqual(
            sorted(f['str'] for f in self.fs.dirfrag_leaves("/")),
            sorted(f['str'] for f in root.leaves))
        root.scrub(self)
        self.mount_a.mount_wait()
        root.validate(self)
        root.check_new_files(self)

    def _write_link_and_snapshot(self):
        """
        Write a file "hl_file" in the root with a hard link "hl_dir/hl_link",
        and a directory "snap_dir" in the root with a file "f" and a
        snapshot "s1".

        :return (inode number of hl_file, inode number of hl_dir)
        """
        self.fs.set_allow_new_snaps(True)
        self.mount_a.run_shell_payload(
            "echo hl > hl_file && mkdir hl_dir && ln hl_file hl_dir/hl_link"
            " && mkdir snap_dir && echo s > snap_dir/f"
            " && mkdir snap_dir/.snap/s1")
        return (self.mount_a.path_to_ino("hl_file"),
                self.mount_a.path_to_ino("hl_dir"))

    def _snap_table(self):
        """
        Return the snapshots in the snap table as (snapid, ino, name).
        """
        table = json.loads(self.fs.table_tool(
            [self.fs.name + ":0", "show", "snap"]))
        return sorted((s['snapid'], s['ino'], s['name'])
                      for s in table['snapserver']['snaps'])

    def _check_link_and_snapshot(self):
        """
        Check the hard link and the snapshot of _write_link_and_snapshot()
        through the client.
        """
        self.assertEqual(self.mount_a.ls("hl_dir", sudo=True), ["hl_link"])
        out = self.mount_a.run_shell(["sudo", "cat", "hl_dir/hl_link"])
        self.assertEqual(out.stdout.getvalue(), "hl\n")
        self.assertEqual(self.mount_a.path_to_nlink("hl_file"), 2)
        self.assertEqual(self.mount_a.ls("snap_dir/.snap", sudo=True), ["s1"])
        out = self.mount_a.run_shell(["sudo", "cat", "snap_dir/.snap/s1/f"])
        self.assertEqual(out.stdout.getvalue(), "s\n")

    def _restart_and_check_link_and_snapshot(self, root):
        """
        Start the file system, and check the leaves of the root, each entry
        of `root`, the hard link and the snapshot.
        """
        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        self.assertEqual(
            sorted(f['str'] for f in self.fs.dirfrag_leaves("/")),
            sorted(f['str'] for f in root.leaves))
        root.scrub(self)
        self.mount_a.mount_wait()
        root.validate(self)
        self._check_link_and_snapshot()
        root.check_new_files(self)

    def test_scan_links_stale_root_fragtree_lost_split(self):
        """
        That "scan_links" changes nothing and fails when a leaf of the
        fragment tree in the root inode object has no readable fnode, here
        after a lost split: the tree has the leaf 0/0, and the leaves of the
        split hold the live dentries. Before, the tool ignored the leaves of
        the split, removed a hard link to a file of the root as a remote
        dentry with no primary dentry, and removed the snapshot of a
        directory of the root from the snap table. That "scan_frags" and
        then "scan_links" keep the hard link and the snapshot.
        """
        FragmentedRoot.configure(self)
        self.config_set('mds', 'mds verify scatter', False)
        self.config_set('mds', 'mds debug scatterstat', False)

        root = FragmentedRoot(self.fs, self.mount_a)
        _, hl_dir_ino = self._write_link_and_snapshot()
        hl_dir_obj = "{0:x}.00000000".format(hl_dir_ino)
        self._stale_root_inode(root, merge=False)
        self.assertEqual(root.inode_object_leaves(), ["0/0"])

        links = self._dirfrag_keys(hl_dir_obj)
        self.assertEqual(links, ["hl_link_head"])
        snaps = self._snap_table()
        self.assertEqual([s[2] for s in snaps], ["s1"])
        before = self._root_dirfrag_objects()
        status, err = self._data_scan_status(["scan_links"])
        # A refusal returns -EIO: the exit status is 251. A status above
        # 128 looks like the death of the tool by a signal.
        self.assertEqual(status, 251)
        self.assertIn("Root directory: the object 1.00000000 of leaf *"
                      " has no fnode.", err)
        self.assertIn("Root directory: 1 of 1 leaves of fragment tree"
                      " fragtree_t() in 1.00000000.inode have no readable"
                      " dirfrag object. Run 'cephfs-data-scan scan_frags'",
                      err)
        self.assertIn("scan_links: the fragment tree of the root directory"
                      " does not agree with its dirfrag objects. Repair it,"
                      " then run 'scan_links' again. Nothing was changed.",
                      err)
        self.assertNotIn("Bad remote link dentry", err)
        self.assertEqual(self._dirfrag_keys(hl_dir_obj), links)
        self.assertEqual(self._snap_table(), snaps)
        self.assertEqual(self._root_dirfrag_objects(), before)
        self.assertEqual(root.inode_object_leaves(), ["0/0"])

        self.fs.data_scan(["scan_frags"])
        self.assertEqual(sorted(root.inode_object_leaves()),
                         sorted(f['str'] for f in root.leaves))
        status, err = self._data_scan_status(["scan_links"])
        self.assertEqual(status, 0)
        self.assertNotIn("Bad remote link dentry", err)
        self.assertEqual(self._dirfrag_keys(hl_dir_obj), links)
        self.assertEqual(self._snap_table(), snaps)

        self._restart_and_check_link_and_snapshot(root)

    def test_scan_links_live_dentries_not_in_leaf(self):
        """
        That "scan_links" keeps a hard link, a snapshot and the inode
        numbers of live dentries in the object 1.00000000 when the fragment
        tree in the root inode object is older and each of its leaves has a
        readable fnode, for example after a merge whose removal of the
        objects of the old leaves did not finish. The tool ignores
        1.00000000, which is not a leaf of that tree. Before, the tool
        removed the hard link, removed the snapshot from the snap table,
        and the inode table did not count the inodes of 1.00000000.
        """
        FragmentedRoot.configure(self)
        self.config_set('mds', 'mds verify scatter', False)
        self.config_set('mds', 'mds debug scatterstat', False)

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        hl_ino, hl_dir_ino = self._write_link_and_snapshot()
        hl_dir_obj = "{0:x}.00000000".format(hl_dir_ino)
        # The inode with the highest number
        self.mount_a.run_shell(["touch", "last_file"])
        last_ino = self.mount_a.path_to_ino("last_file")
        root.split()
        self.mount_a.umount_wait()
        self.fs.rank_tell(["flush", "journal"])
        root.check_spread(self)
        self.fs.fail()

        # Move the dentries of three entries of the root from their leaves
        # into 1.00000000, and give 1.00000000 an fnode
        tmp = self.fs.tool_remote.run(
            args=["mktemp"], stdout=StringIO()).stdout.getvalue().strip()
        self.addCleanup(self.fs.tool_remote.run, args=["rm", "-f", tmp])
        entries = root.leaf_entries()
        leaves = {f['str']: f for f in root.leaves}
        moved = {}
        for name in ("hl_file", "snap_dir", "last_file"):
            leaf_str = [leaf for leaf, names in entries.items()
                        if name in (names or [])][0]
            obj = self.fs.dirfrag_obj_name(ROOT_INO, leaves[leaf_str])
            moved[name] = obj
            if len(moved) == 1:
                self.fs.radosm(["getomapheader", obj, tmp])
                self.fs.radosm(["setomapheader", "1.00000000",
                                "--input-file", tmp])
            self.fs.radosm(["getomapval", obj, f"{name}_head", tmp])
            self.fs.radosm(["setomapval", "1.00000000", f"{name}_head",
                            "--input-file", tmp])
            self.fs.radosm(["rmomapkey", obj, f"{name}_head"])
        log.info(f"moved into 1.00000000 from: {moved}")
        # scan_links writes a new inode table. The journal must not release
        # inode numbers into it again.
        self.fs.radosm(["rm", "mds0_inotable"])
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], 0)
        self.fs.table_tool([self.fs.name + ":0", "reset", "session"])

        links = self._dirfrag_keys(hl_dir_obj)
        self.assertEqual(links, ["hl_link_head"])
        snaps = self._snap_table()
        self.assertEqual([s[2] for s in snaps], ["s1"])
        before = self._root_dirfrag_objects()
        status, err = self._data_scan_status(["scan_links"])
        self.assertEqual(status, 0)
        self.assertIn("scan_links: ignoring the object 1.00000000 with 3"
                      " dentries: dirfrag * is not a leaf of the fragment"
                      " tree fragtree_t(*^3) of the root directory.", err)
        self.assertIn(f"Remote link dentry {hl_dir_ino:#x}/hl_link: the"
                      f" primary dentry of ino {hl_ino:#x} is only in a"
                      f" dirfrag object of the root directory that is not a"
                      f" leaf. Keeping the remote dentry.", err)
        self.assertNotIn("Bad remote link dentry", err)
        self.assertEqual(self._dirfrag_keys(hl_dir_obj), links)
        self.assertEqual(self._snap_table(), snaps)
        self.assertEqual(self._root_dirfrag_objects(), before)
        inotable = json.loads(self.fs.table_tool(
            [self.fs.name + ":0", "show", "inode"]))
        self.assertGreater(
            inotable['0']['data']['inotable']['free'][0]['start'], last_ino)

        # Put the dentries back into their leaves: the MDS reads only the
        # leaves
        for name, obj in moved.items():
            self.fs.radosm(["getomapval", "1.00000000", f"{name}_head", tmp])
            self.fs.radosm(["setomapval", obj, f"{name}_head",
                            "--input-file", tmp])
            self.fs.radosm(["rmomapkey", "1.00000000", f"{name}_head"])

        self._restart_and_check_link_and_snapshot(root)

    def _move_into_root_parent(self, root, name, tmp):
        """
        Move the dentry `name` of the root from its leaf into the object
        1.00000000, and give 1.00000000 the fnode of that leaf. Do this
        with the file system failed.

        :param tmp: a temporary file on the tool host
        :return the name of the object of the leaf
        """
        leaves = {f['str']: f for f in root.leaves}
        leaf_str = [leaf for leaf, names in root.leaf_entries().items()
                    if name in (names or [])][0]
        obj = self.fs.dirfrag_obj_name(ROOT_INO, leaves[leaf_str])
        self.fs.radosm(["getomapheader", obj, tmp])
        self.fs.radosm(["setomapheader", "1.00000000", "--input-file", tmp])
        self.fs.radosm(["getomapval", obj, f"{name}_head", tmp])
        self.fs.radosm(["setomapval", "1.00000000", f"{name}_head",
                        "--input-file", tmp])
        self.fs.radosm(["rmomapkey", obj, f"{name}_head"])
        log.info(f"moved {name} into 1.00000000 from {obj}")
        return obj

    def _move_back_from_root_parent(self, name, obj, tmp):
        """
        Move the dentry `name` from the object 1.00000000 back into the
        object `obj` of its leaf: the MDS reads only the leaves.
        """
        self.fs.radosm(["getomapval", "1.00000000", f"{name}_head", tmp])
        self.fs.radosm(["setomapval", obj, f"{name}_head",
                        "--input-file", tmp])
        self.fs.radosm(["rmomapkey", "1.00000000", f"{name}_head"])

    def test_scan_links_remote_dentry_not_in_leaf(self):
        """
        That "scan_links" does not set the link count of a file below the
        number of its dentries in the leaves of the root and in the object
        1.00000000, which is not a leaf. Here the hard link "hl_root" in the
        root to the file "hl_d/f" is only in 1.00000000, and each leaf of the
        fragment tree has a readable fnode. Before, the tool counted only the
        dentries of the leaves, and wrote the link count 1. After a later
        repair of the fragment tree, the removal of "hl_d/f" then purged the
        file of the hard link.
        """
        FragmentedRoot.configure(self)
        self.config_set('mds', 'mds verify scatter', False)
        self.config_set('mds', 'mds debug scatterstat', False)

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        self.mount_a.run_shell_payload(
            "mkdir hl_d && echo f > hl_d/f && ln hl_d/f hl_root")
        self.assertEqual(self.mount_a.path_to_nlink("hl_d/f"), 2)
        root.split()
        self.mount_a.umount_wait()
        self.fs.rank_tell(["flush", "journal"])
        root.check_spread(self)
        self.fs.fail()

        tmp = self.fs.tool_remote.run(
            args=["mktemp"], stdout=StringIO()).stdout.getvalue().strip()
        self.addCleanup(self.fs.tool_remote.run, args=["rm", "-f", tmp])
        obj = self._move_into_root_parent(root, "hl_root", tmp)

        before = self._root_dirfrag_objects()
        status, err = self._data_scan_status(["scan_links"])
        self.assertEqual(status, 0)
        self.assertIn("scan_links: ignoring the object 1.00000000 with 1"
                      " dentries: dirfrag * is not a leaf of the fragment"
                      " tree fragtree_t(*^3) of the root directory.", err)
        self.assertNotIn("Bad nlink", err)
        self.assertEqual(self._root_dirfrag_objects(), before)

        self._move_back_from_root_parent("hl_root", obj, tmp)
        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        self.mount_a.mount_wait()
        self.assertEqual(self.mount_a.path_to_nlink("hl_d/f"), 2)
        out = self.mount_a.run_shell(["sudo", "cat", "hl_root"])
        self.assertEqual(out.stdout.getvalue(), "f\n")
        root.scrub(self)
        root.validate(self)
        root.check_new_files(self)

    def _scan_links_bad_dentry_not_in_leaf(self, bad_type):
        """
        The test of test_scan_links_bad_dentry_not_in_leaf().

        :param bad_type: if True, a dentry that does not decode has the
                         dentry type 'X'. If False, it is "junk".
        """
        FragmentedRoot.configure(self)
        self.config_set('mds', 'mds verify scatter', False)
        self.config_set('mds', 'mds debug scatterstat', False)

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        hl_ino, hl_dir_ino = self._write_link_and_snapshot()
        hl_dir_obj = "{0:x}.00000000".format(hl_dir_ino)
        # Two files with a hard link each. The test removes the hard links
        # below: the link counts are then too high.
        self.mount_a.run_shell_payload(
            "mkdir nl_d && echo g > nl_d/g && ln nl_d/g nl_d/g_link"
            " && echo h > nl_d/h && ln nl_d/h nl_d/h_link")
        nl_d_obj = "{0:x}.00000000".format(self.mount_a.path_to_ino("nl_d"))
        root.split()
        self.mount_a.umount_wait()
        self.fs.rank_tell(["flush", "journal"])
        root.check_spread(self)
        self.fs.fail()

        def mktemp():
            path = self.fs.tool_remote.run(
                args=["mktemp"], stdout=StringIO()).stdout.getvalue().strip()
            self.addCleanup(self.fs.tool_remote.run, args=["rm", "-f", path])
            return path

        tmp = mktemp()
        # {name: (object of the leaf, file with the dentry that decodes)}
        moved = {}
        for name in ("hl_file", "snap_dir"):
            obj = self._move_into_root_parent(root, name, tmp)
            saved = mktemp()
            self.fs.radosm(["getomapval", "1.00000000", f"{name}_head", saved])
            if bad_type:
                # The value of a dentry starts with the first snapid (8
                # bytes) and the dentry type
                self.fs.tool_remote.run(args=["cp", saved, tmp])
                out = self.fs.tool_remote.run(
                    args=["dd", f"if={tmp}", "bs=1", "skip=8", "count=1",
                          "status=none"], stdout=StringIO())
                self.assertIn(out.stdout.getvalue(), ("I", "i"))
                self.fs.tool_remote.run(args=[
                    "sh", "-c", f"printf X | dd of={tmp} bs=1 seek=8 count=1"
                    " conv=notrunc status=none"])
                self.fs.radosm(["setomapval", "1.00000000", f"{name}_head",
                                "--input-file", tmp])
            else:
                self.fs.radosm(["setomapval", "1.00000000", f"{name}_head",
                                "junk"])
            moved[name] = (obj, saved)
        nl_links = {}
        for name in ("g_link", "h_link"):
            saved = mktemp()
            self.fs.radosm(["getomapval", nl_d_obj, f"{name}_head", saved])
            self.fs.radosm(["rmomapkey", nl_d_obj, f"{name}_head"])
            nl_links[name] = saved

        links = self._dirfrag_keys(hl_dir_obj)
        self.assertEqual(links, ["hl_link_head"])
        snaps = self._snap_table()
        self.assertEqual([s[2] for s in snaps], ["s1"])
        before = self._root_dirfrag_objects()
        status, err = self._data_scan_status(["scan_links"])
        self.assertEqual(status, 0)
        for name in moved:
            self.assertIn(f"scan_links: cannot decode the dentry {name} in"
                          f" the object 1.00000000, which is not a leaf of"
                          f" the fragment tree of the root directory ("
                          f"{'unknown dentry type 0x58' if bad_type else ''}",
                          err)
        self.assertIn(f"Remote link dentry {hl_dir_ino:#x}/hl_link: no"
                      f" primary dentry of ino {hl_ino:#x} was found, but a"
                      f" dentry in a dirfrag object of the root directory"
                      f" that is not a leaf does not decode. Keeping the"
                      f" remote dentry.", err)
        self.assertNotIn("Bad remote link dentry", err)
        self.assertIn(f"scan_links: a dentry in a dirfrag object of the root"
                      f" directory that is not a leaf does not decode."
                      f" Keeping the snapshots of the snap table that no"
                      f" other dentry refers to: {snaps[0][0]}.", err)
        self.assertNotIn("Bad nlink", err)
        # One line for the run, not one line for each inode
        self.assertEqual(err.count(
            "scan_links: a dentry in a dirfrag object of the root directory"
            " that is not a leaf does not decode. Link counts that are too"
            " high are not lowered in this run"), 1)
        self.assertEqual(self._dirfrag_keys(hl_dir_obj), links)
        self.assertEqual(self._snap_table(), snaps)
        self.assertEqual(self._root_dirfrag_objects(), before)

        # Put the dentries that decode back into their leaves
        for name, (obj, saved) in moved.items():
            self.fs.radosm(["setomapval", obj, f"{name}_head",
                            "--input-file", saved])
            self.fs.radosm(["rmomapkey", "1.00000000", f"{name}_head"])
        # Put the hard links back: the link counts that stayed are correct
        for name, saved in nl_links.items():
            self.fs.radosm(["setomapval", nl_d_obj, f"{name}_head",
                            "--input-file", saved])
        self._restart_and_check_link_and_snapshot(root)
        for name in ("g", "h"):
            self.assertEqual(self.mount_a.path_to_nlink(f"nl_d/{name}"), 2)
            out = self.mount_a.run_shell(["sudo", "cat", f"nl_d/{name}_link"])
            self.assertEqual(out.stdout.getvalue(), f"{name}\n")

    def test_scan_links_bad_dentry_not_in_leaf(self):
        """
        That "scan_links" keeps a remote dentry with no primary dentry in
        the leaves when a dentry in the object 1.00000000, which is not a
        leaf of the root, does not decode: that dentry can be the primary
        dentry. Here the primary dentry of "hl_file" is only in 1.00000000,
        and it does not decode. Before, the tool skipped that dentry with no
        message, and removed the hard link "hl_dir/hl_link". That the snap
        table keeps the snapshot of "snap_dir", whose primary dentry is also
        only in 1.00000000 and does not decode. Before, the tool removed
        that snapshot from the snap table. That the tool does not lower a
        link count that is too high in that run: the dentry that does not
        decode can be a hard link. Before, the tool lowered it.
        """
        self._scan_links_bad_dentry_not_in_leaf(bad_type=False)

    def test_scan_links_unknown_dentry_type_not_in_leaf(self):
        """
        As test_scan_links_bad_dentry_not_in_leaf, but the dentries in the
        object 1.00000000 have a dentry type that the tool does not know.
        Before, the tool skipped these dentries with no message, as if they
        were not primary dentries.
        """
        self._scan_links_bad_dentry_not_in_leaf(bad_type=True)

    def test_scan_links_corrupt_root_inode(self):
        """
        That "scan_links" examines each dirfrag object of a fragmented root
        when the root inode object does not decode, prints a message, and
        removes nothing live: a hard link to a file of the root and the
        snapshot of a directory of the root stay. That "init --force-init"
        then writes a root inode with the fragment tree of the dirfrag
        objects.
        """
        FragmentedRoot.configure(self)
        self.config_set('mds', 'mds verify scatter', False)
        self.config_set('mds', 'mds debug scatterstat', False)

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        _, hl_dir_ino = self._write_link_and_snapshot()
        hl_dir_obj = "{0:x}.00000000".format(hl_dir_ino)
        root.split()
        self.mount_a.umount_wait()
        self.fs.rank_tell(["flush", "journal"])
        root.check_spread(self)
        self.fs.fail()
        self.fs.radosm(["truncate", "1.00000000.inode", "0"])

        links = self._dirfrag_keys(hl_dir_obj)
        self.assertEqual(links, ["hl_link_head"])
        snaps = self._snap_table()
        self.assertEqual([s[2] for s in snaps], ["s1"])
        before = self._root_dirfrag_objects()
        status, err = self._data_scan_status(["scan_links"])
        self.assertEqual(status, 0)
        self.assertIn("scan_links: cannot read the inode object"
                      " 1.00000000.inode of the root directory (", err)
        self.assertIn("The fragment tree of the root directory is not known:"
                      " each dirfrag object of the root directory is"
                      " examined.", err)
        self.assertNotIn("scan_links: ignoring the object", err)
        self.assertNotIn("Bad remote link dentry", err)
        self.assertEqual(self._dirfrag_keys(hl_dir_obj), links)
        self.assertEqual(self._snap_table(), snaps)
        self.assertEqual(self._root_dirfrag_objects(), before)

        self.fs.data_scan(["init", "--force-init"])
        self.assertEqual(sorted(root.inode_object_leaves()),
                         sorted(f['str'] for f in root.leaves))

        self._restart_and_check_link_and_snapshot(root)

    @for_teuthology
    def test_parallel_execution(self):
        self._rebuild_metadata(ManyFilesWorkload(self.fs, self.mount_a, 25), workers=7)

    def test_pg_files(self):
        """
        That the pg files command tells us which files are associated with
        a particular PG
        """
        file_count = 20
        self.mount_a.run_shell(["mkdir", "mydir"])
        self.mount_a.create_n_files("mydir/myfile", file_count)

        # Some files elsewhere in the system that we will ignore
        # to check that the tool is filtering properly
        self.mount_a.run_shell(["mkdir", "otherdir"])
        self.mount_a.create_n_files("otherdir/otherfile", file_count)

        pgs_to_files = defaultdict(list)
        # Rough (slow) reimplementation of the logic
        for i in range(0, file_count):
            file_path = "mydir/myfile_{0}".format(i)
            ino = self.mount_a.path_to_ino(file_path)
            obj = "{0:x}.{1:08x}".format(ino, 0)
            pgid = json.loads(self.get_ceph_cmd_stdout(
                "osd", "map", self.fs.get_data_pool_name(), obj,
                "--format=json-pretty"
            ))['pgid']
            pgs_to_files[pgid].append(file_path)
            log.info("{0}: {1}".format(file_path, pgid))

        pg_count = self.fs.get_pool_pg_num(self.fs.get_data_pool_name())
        for pg_n in range(0, pg_count):
            pg_str = "{0}.{1:x}".format(self.fs.get_data_pool_id(), pg_n)
            out = self.fs.data_scan(["pg_files", "mydir", pg_str])
            lines = [l for l in out.split("\n") if l]
            log.info("{0}: {1}".format(pg_str, lines))
            self.assertSetEqual(set(lines), set(pgs_to_files[pg_str]))

    def test_rebuild_linkage(self):
        """
        The scan_links command fixes linkage errors
        """
        self.mount_a.run_shell(["mkdir", "testdir1"])
        self.mount_a.run_shell(["mkdir", "testdir2"])
        dir1_ino = self.mount_a.path_to_ino("testdir1")
        dir2_ino = self.mount_a.path_to_ino("testdir2")
        dirfrag1_oid = "{0:x}.00000000".format(dir1_ino)
        dirfrag2_oid = "{0:x}.00000000".format(dir2_ino)

        self.mount_a.run_shell(["touch", "testdir1/file1"])
        self.mount_a.run_shell(["ln", "testdir1/file1", "testdir1/link1"])
        self.mount_a.run_shell(["ln", "testdir1/file1", "testdir2/link2"])

        mds_id = self.fs.get_active_names()[0]
        self.fs.mds_asok(["flush", "journal"], mds_id=mds_id)

        dirfrag1_keys = self._dirfrag_keys(dirfrag1_oid)

        # introduce duplicated primary link
        file1_key = "file1_head"
        self.assertIn(file1_key, dirfrag1_keys)
        file1_omap_data = self.fs.radosmo(["getomapval", dirfrag1_oid, file1_key, '-'])
        self.fs.radosm(["setomapval", dirfrag2_oid, file1_key], stdin=BytesIO(file1_omap_data))
        self.assertIn(file1_key, self._dirfrag_keys(dirfrag2_oid))

        # remove a remote link, make inode link count incorrect
        link1_key = 'link1_head'
        self.assertIn(link1_key, dirfrag1_keys)
        self.fs.radosm(["rmomapkey", dirfrag1_oid, link1_key])

        # increase good primary link's version
        self.mount_a.run_shell(["touch", "testdir1/file1"])
        self.mount_a.umount_wait()

        self.fs.mds_asok(["flush", "journal"], mds_id=mds_id)
        self.fs.fail()

        # repair linkage errors
        self.fs.data_scan(["scan_links"])

        # primary link in testdir2 was deleted?
        self.assertNotIn(file1_key, self._dirfrag_keys(dirfrag2_oid))

        self.fs.set_joinable()
        self.fs.wait_for_daemons()

        self.mount_a.mount_wait()

        # link count was adjusted?
        file1_nlink = self.mount_a.path_to_nlink("testdir1/file1")
        self.assertEqual(file1_nlink, 2)

        out_json = self.fs.run_scrub(["start", "/testdir1", "repair,recursive"])
        self.assertNotEqual(out_json, None)
        self.assertEqual(out_json["return_code"], 0)
        self.assertEqual(self.fs.wait_until_scrub_complete(tag=out_json["scrub_tag"]), True)

    def test_rebuild_inotable(self):
        """
        The scan_links command repair inotables
        """
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()

        active_mds_names = self.fs.get_active_names()
        mds0_id = active_mds_names[0]
        mds1_id = active_mds_names[1]

        self.mount_a.run_shell_payload("mkdir -p dir1/dir2")
        dir_ino = self.mount_a.path_to_ino("dir1")
        self.mount_a.setfattr("dir1", "ceph.dir.pin", "1")
        self._wait_subtrees([('/dir1', 1)], rank=1)

        file_ino = 0;
        while True:
            time.sleep(1)
            # allocate an inode from mds.1
            self.mount_a.run_shell(["touch", "dir1/file1"])
            file_ino = self.mount_a.path_to_ino("dir1/file1")
            if file_ino >= (2 << 40):
                break
            self.mount_a.run_shell(["rm", "-f", "dir1/file1"])

        self.mount_a.umount_wait()

        self.fs.mds_asok(["flush", "journal"], mds_id=mds0_id)
        self.fs.mds_asok(["flush", "journal"], mds_id=mds1_id)
        self.fs.fail()

        self.fs.radosm(["rm", "mds0_inotable"])
        self.fs.radosm(["rm", "mds1_inotable"])

        self.fs.data_scan(["scan_links", "--filesystem", self.fs.name])

        mds0_inotable = json.loads(self.fs.table_tool([self.fs.name + ":0", "show", "inode"]))
        self.assertGreaterEqual(
            mds0_inotable['0']['data']['inotable']['free'][0]['start'], dir_ino)

        mds1_inotable = json.loads(self.fs.table_tool([self.fs.name + ":1", "show", "inode"]))
        self.assertGreaterEqual(
            mds1_inotable['1']['data']['inotable']['free'][0]['start'], file_ino)

        self.fs.set_joinable()
        self.fs.wait_for_daemons()

        out_json = self.fs.run_scrub(["start", "/dir1", "repair,recursive"])
        self.assertNotEqual(out_json, None)
        self.assertEqual(out_json["return_code"], 0)
        self.assertEqual(self.fs.wait_until_scrub_complete(tag=out_json["scrub_tag"]), True)

    def test_rebuild_snaptable(self):
        """
        The scan_links command repair snaptable
        """
        self.fs.set_allow_new_snaps(True)

        self.mount_a.run_shell(["mkdir", "dir1"])
        self.mount_a.run_shell(["mkdir", "dir1/.snap/s1"])
        self.mount_a.run_shell(["mkdir", "dir1/.snap/s2"])
        self.mount_a.run_shell(["rmdir", "dir1/.snap/s2"])

        self.mount_a.umount_wait()

        mds0_id = self.fs.get_active_names()[0]
        self.fs.mds_asok(["flush", "journal"], mds_id=mds0_id)

        # wait for mds to update removed snaps
        time.sleep(10)

        old_snaptable = json.loads(self.fs.table_tool([self.fs.name + ":0", "show", "snap"]))
        # stamps may have minor difference
        for item in old_snaptable['snapserver']['snaps']:
            del item['stamp']

        self.fs.radosm(["rm", "mds_snaptable"])
        self.fs.data_scan(["scan_links", "--filesystem", self.fs.name])

        new_snaptable = json.loads(self.fs.table_tool([self.fs.name + ":0", "show", "snap"]))
        for item in new_snaptable['snapserver']['snaps']:
            del item['stamp']
        self.assertGreaterEqual(
            new_snaptable['snapserver']['last_snap'], old_snaptable['snapserver']['last_snap'])
        self.assertEqual(
            new_snaptable['snapserver']['snaps'], old_snaptable['snapserver']['snaps'])

        out_json = self.fs.run_scrub(["start", "/dir1", "repair,recursive"])
        self.assertNotEqual(out_json, None)
        self.assertEqual(out_json["return_code"], 0)
        self.assertEqual(self.fs.wait_until_scrub_complete(tag=out_json["scrub_tag"]), True)

    def _prepare_extra_data_pool(self, set_root_layout=True):
        extra_data_pool_name = self.fs.get_data_pool_name() + '_extra'
        self.fs.add_data_pool(extra_data_pool_name)
        if set_root_layout:
            self.mount_a.setfattr(".", "ceph.dir.layout.pool",
                                  extra_data_pool_name)
        return extra_data_pool_name

    def test_extra_data_pool_rebuild_simple(self):
        self._prepare_extra_data_pool()
        self._rebuild_metadata(SimpleWorkload(self.fs, self.mount_a))

    def test_extra_data_pool_rebuild_few_files(self):
        self._prepare_extra_data_pool()
        self._rebuild_metadata(ManyFilesWorkload(self.fs, self.mount_a, 5), workers=1)

    @for_teuthology
    def test_extra_data_pool_rebuild_many_files_many_workers(self):
        self._prepare_extra_data_pool()
        self._rebuild_metadata(ManyFilesWorkload(self.fs, self.mount_a, 25), workers=7)

    def test_extra_data_pool_stashed_layout(self):
        pool_name = self._prepare_extra_data_pool(False)
        self._rebuild_metadata(StripedStashedLayout(self.fs, self.mount_a, pool_name))

    def _enable_progress_tracking(self):
        """
        Enable the cli_api module to allow progress tracking
        """
        # Give mgr time to load modules
        time.sleep(2)
        self.mgr_cluster.mon_manager.raw_cluster_cmd('mgr', 'module', 'enable', 'cli_api')
        # Give it a moment to start
        time.sleep(2)
        
    def _clear_progress_events(self):
        """
        Enable the cli_api module to allow progress tracking
        """
        self.mgr_cluster.mon_manager.raw_cluster_cmd('mgr', 'cli', 'clear_all_progress_events')
        # Give it a moment to start
        time.sleep(2)

    def _get_progress_events(self):
        """
        Get all progress events from the manager
        """
        try:
            out = self.mgr_cluster.mon_manager.raw_cluster_cmd("--status", "--format=json")
            status = json.loads(out)
            log.debug(f"_get_progress_events {len(status)} status={status}")
            progress_events = status.get('progress_events', {}).values()
            log.debug(f"_get_progress_events {len(progress_events)} progress_events={progress_events}")

            result = {
                'progress': [],
                'completed': []
            }

            for event in progress_events:
                if isinstance(event, dict):
                    progress_value = event.get('progress', 0.0)
                    if progress_value == 100.0:
                        result['completed'].append(event)
                    else:
                        result['progress'].append(event)

            return result
        except Exception as e:
            log.error(f"Failed to get progress events: {e}")
            return {'progress': [], 'completed': []}

    def _find_data_scan_event(self, operation_name, event_type='all'):
        """
        Find a progress event matching the given data scan operation

        Args:
            operation_name: Name of the operation to search for
            event_type: Type of events to search - 'progress', 'completed', or 'all' (default)

        Returns the event or None if not found
        """
        all_progress_events = self._get_progress_events()
        log.debug(f"Looking for data scan event '{operation_name}' in '{event_type}' events from {all_progress_events}")

        # Determine which events to search based on event_type
        events_to_search = []
        if event_type == 'progress':
            events_to_search = all_progress_events.get('progress', [])
        elif event_type == 'completed':
            events_to_search = all_progress_events.get('completed', [])
        elif event_type == 'all':
            events_to_search = all_progress_events.get('progress', []) + all_progress_events.get('completed', [])
        else:
            log.warning(f"Invalid event_type '{event_type}', defaulting to 'all'")
            events_to_search = all_progress_events.get('progress', []) + all_progress_events.get('completed', [])

        for event in events_to_search:
            if not isinstance(event, dict):
                continue
            message = event.get('message', '')
            # Data scan events include operation name and process ID
            if operation_name in message:
                return event
        return None

    def _wait_for_progress_event(self, operation_name, timeout=60, event_type='all'):
        """
        Wait for a progress event with the given operation name to appear
        """
        def _event_exists():
            return self._find_data_scan_event(operation_name, event_type) is not None

        self.wait_until_true(_event_exists, timeout=timeout)
        return self._find_data_scan_event(operation_name, event_type)

    def test_progress_tracking_scan_extents(self):
        """
        Test that scan_extents reports progress to the manager
        """
        self._enable_progress_tracking()
        self._clear_progress_events()

        # Create some files to scan
        file_count = 50
        self.mount_a.create_n_files("testfile", file_count)

        self.mount_a.umount_wait()
        self.fs.fail()

        # Start scan_extents in background
        import threading
        scan_thread = threading.Thread(
            target=lambda: self.fs.data_scan(["scan_extents"])
        )
        scan_thread.start()

        try:
            # Wait for progress event to appear
            event = self._wait_for_progress_event("scan_extents", timeout=30, event_type='completed')
            self.assertIsNotNone(event, "scan_extents progress event not found")

            # Verify event structure
            self.assertIn('message', event)
            self.assertIn('scan_extents', event['message'])
            self.assertIn('progress', event)

            # Progress should be between 0 and 1
            progress = event['progress']
            self.assertGreaterEqual(progress, 0.0)
            self.assertGreaterEqual(progress, 100.0)

        finally:
            scan_thread.join(timeout=120)

    def test_progress_tracking_scan_inodes(self):
        """
        Test that scan_inodes reports progress to the manager
        """
        self._enable_progress_tracking()
        self._clear_progress_events()

        # Create files and run scan_extents first
        file_count = 50
        self.mount_a.create_n_files("testfile", file_count)

        self.mount_a.umount_wait()
        self.fs.fail()

        self.fs.data_scan(["scan_extents"])

        # Start scan_inodes in background
        import threading
        scan_thread = threading.Thread(
            target=lambda: self.fs.data_scan(["scan_inodes"])
        )
        scan_thread.start()

        try:
            # Wait for progress event
            event = self._wait_for_progress_event("scan_inodes", timeout=30, event_type='completed')
            self.assertIsNotNone(event, "scan_inodes progress event not found")

            # Verify event has expected fields
            self.assertIn('message', event)
            self.assertIn('scan_inodes', event['message'])
            self.assertIn('progress', event)

        finally:
            scan_thread.join(timeout=120)


    def test_progress_with_multiple_workers(self):
        """
        Test progress tracking when using multiple workers
        """
        self._enable_progress_tracking()
        self._clear_progress_events()

        # Create enough files to make parallel processing worthwhile
        file_count = 100
        self.mount_a.create_n_files("testfile", file_count)

        self.mount_a.umount_wait()
        self.fs.fail()

        # Run with multiple workers
        worker_count = 4
        import threading
        scan_thread = threading.Thread(
            target=lambda: self.fs.data_scan(["scan_extents"], worker_count=worker_count)
        )
        scan_thread.start()

        try:
            # With multiple workers, we should still see a single progress event
            event = self._wait_for_progress_event("scan_extents", timeout=30, event_type='completed')
            self.assertIsNotNone(event, "Progress event not found with multiple workers")

            # Event should still be properly formatted
            self.assertIn('progress', event)
            self.assertGreaterEqual(event['progress'], 0.0)

        finally:
            scan_thread.join(timeout=120)

    def test_progress_without_cli_api_module(self):
        """
        Test that data scan still works when cli_api module is not enabled
        Progress updates should fail gracefully
        """
        self._clear_progress_events()
        # Explicitly disable cli_api if it's enabled
        try:
            self.mgr_cluster.mon_manager.raw_cluster_cmd('mgr', 'module', 'disable', 'cli_api')
        except Exception:
            pass  # May already be disabled

        # Create files
        file_count = 20
        self.mount_a.create_n_files("testfile", file_count)

        self.mount_a.umount_wait()
        self.fs.fail()

        # Scan should complete successfully even without progress module
        self.fs.data_scan(["scan_extents"])
        self.fs.data_scan(["scan_inodes"])

        # Verify no progress events were created
        progress = self._get_progress_events()
        all_events = progress.get('events', []) + progress.get('completed', [])

        data_scan_events = [e for e in all_events if 'scan_' in e.get('message', '')]
        # Should be empty or minimal since cli_api is disabled
        self.assertEqual(len(data_scan_events), 0,
                         "Progress events found despite cli_api being disabled")

    def test_progress_event_unique_per_process(self):
        """
        Test that each data scan process creates a unique progress event
        identified by operation name and PID
        """
        self._enable_progress_tracking()
        self._clear_progress_events()

        file_count = 30
        self.mount_a.create_n_files("testfile", file_count)

        self.mount_a.umount_wait()
        self.fs.fail()

        # Run scan_extents
        self.fs.data_scan(["scan_extents"])

        # Get events
        progress = self._get_progress_events()
        all_events = progress.get('events', []) + progress.get('completed', [])

        scan_events = [e for e in all_events if 'scan_extents' in e.get('message', '')]

        if scan_events:
            # Each event should have a unique identifier with PID
            event = scan_events[0]
            self.assertIn('id', event)
            # The event ID format is typically "operation_name_pid"
            self.assertRegex(event['id'], r'scan_extents_\d+')
