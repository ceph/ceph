import itertools
import json
import logging
from textwrap import dedent

from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.cephfs.filesystem import ObjectNotFound

log = logging.getLogger(__name__)

class TestBacktrace(CephFSTestCase):
    def test_backtrace(self):
        """
        That the 'parent' 'layout' and 'symlink' xattrs on the head objects of files
        are updated correctly.
        """

        old_data_pool_name = self.fs.get_data_pool_name()
        old_pool_id = self.fs.get_data_pool_id()

        # Not enabling symlink recovery option should not store symlink xattr
        self.config_set('mds', 'mds_symlink_recovery', 'false')
        self.mount_a.run_shell(["mkdir", "sym_dir0"])
        self.mount_a.run_shell(["touch", "sym_dir0/file1"])
        self.mount_a.run_shell(["ln", "-s", "sym_dir0/file1", "sym_dir0/symlink_file1"])
        file_ino = self.mount_a.path_to_ino("sym_dir0/symlink_file1", follow_symlinks=False)

        self.fs.mds_asok(["flush", "journal"])
        with self.assertRaises(ObjectNotFound):
            self.fs.read_symlink(file_ino)

        # Enabling symlink recovery option should store symlink xattr for symlinks
        self.config_set('mds', 'mds_symlink_recovery', 'true')
        self.mount_a.run_shell(["mkdir", "sym_dir"])
        self.mount_a.run_shell(["touch", "sym_dir/file1"])
        self.mount_a.run_shell(["ln", "-s", "./file1", "sym_dir/symlink_file1"])
        file_ino = self.mount_a.path_to_ino("sym_dir/symlink_file1", follow_symlinks=False)

        self.fs.mds_asok(["flush", "journal"])
        symlink = self.fs.read_symlink(file_ino)
        self.assertEqual(symlink, {
            "s" : "./file1",
            })

        # Create a file for subsequent checks
        self.mount_a.run_shell(["mkdir", "parent_a"])
        self.mount_a.run_shell(["touch", "parent_a/alpha"])
        file_ino = self.mount_a.path_to_ino("parent_a/alpha")

        # That backtrace and layout are written after initial flush
        self.fs.mds_asok(["flush", "journal"])
        backtrace = self.fs.read_backtrace(file_ino)
        self.assertEqual(['alpha', 'parent_a'], [a['dname'] for a in backtrace['ancestors']])
        layout = self.fs.read_layout(file_ino)
        self.assertDictEqual(layout, {
            "stripe_unit": 4194304,
            "stripe_count": 1,
            "object_size": 4194304,
            "pool_id": old_pool_id,
            "pool_ns": "",
        })
        self.assertEqual(backtrace['pool'], old_pool_id)

        # That backtrace is written after parentage changes
        self.mount_a.run_shell(["mkdir", "parent_b"])
        self.mount_a.run_shell(["mv", "parent_a/alpha", "parent_b/alpha"])

        self.fs.mds_asok(["flush", "journal"])
        backtrace = self.fs.read_backtrace(file_ino)
        self.assertEqual(['alpha', 'parent_b'], [a['dname'] for a in backtrace['ancestors']])

        # Create a new data pool
        new_pool_name = "data_new"
        new_pool_id = self.fs.add_data_pool(new_pool_name)

        # That an object which has switched pools gets its backtrace updated
        self.mount_a.setfattr("./parent_b/alpha",
                              "ceph.file.layout.pool", new_pool_name)
        self.fs.mds_asok(["flush", "journal"])
        backtrace_old_pool = self.fs.read_backtrace(file_ino, pool=old_data_pool_name)
        self.assertEqual(backtrace_old_pool['pool'], new_pool_id)
        backtrace_new_pool = self.fs.read_backtrace(file_ino, pool=new_pool_name)
        self.assertEqual(backtrace_new_pool['pool'], new_pool_id)
        new_pool_layout = self.fs.read_layout(file_ino, pool=new_pool_name)
        self.assertEqual(new_pool_layout['pool_id'], new_pool_id)
        self.assertEqual(new_pool_layout['pool_ns'], '')

        # That subsequent linkage changes are only written to new pool backtrace
        self.mount_a.run_shell(["mkdir", "parent_c"])
        self.mount_a.run_shell(["mv", "parent_b/alpha", "parent_c/alpha"])
        self.fs.mds_asok(["flush", "journal"])
        backtrace_old_pool = self.fs.read_backtrace(file_ino, pool=old_data_pool_name)
        self.assertEqual(['alpha', 'parent_b'], [a['dname'] for a in backtrace_old_pool['ancestors']])
        backtrace_new_pool = self.fs.read_backtrace(file_ino, pool=new_pool_name)
        self.assertEqual(['alpha', 'parent_c'], [a['dname'] for a in backtrace_new_pool['ancestors']])

        # That layout is written to new pool after change to other field in layout
        self.mount_a.setfattr("./parent_c/alpha",
                              "ceph.file.layout.object_size", "8388608")

        self.fs.mds_asok(["flush", "journal"])
        new_pool_layout = self.fs.read_layout(file_ino, pool=new_pool_name)
        self.assertEqual(new_pool_layout['object_size'], 8388608)

        # ...but not to the old pool: the old pool's backtrace points to the new pool, and that's enough,
        # we don't update the layout in all the old pools whenever it changes
        old_pool_layout = self.fs.read_layout(file_ino, pool=old_data_pool_name)
        self.assertEqual(old_pool_layout['object_size'], 4194304)

    def test_backtrace_of_inode_updated_before_failover(self):
        """
        That the backtrace of a new inode is not lost when the inode is
        updated in a later log segment and the MDS fails after the journal
        is trimmed past the events that created it.
        """
        count = 8
        dirs = ["bt_dir%d" % i for i in range(count)]
        files = ["bt_file%d" % i for i in range(count)]
        max_segments = 20
        fill_seq = itertools.count()

        def mds_log():
            return self.fs.rank_asok(['perf', 'dump', 'mds_log'])['mds_log']

        def fill(until):
            # journal other events until that many log segments were added
            while mds_log()['segadd'] < until:
                n = next(fill_seq)
                self.mount_a.run_shell(
                    ["mkdir"] + ["bt_fill/%d_%d" % (n, i) for i in range(16)])

        # Short log segments, and a major segment every six segments: the
        # journal is trimmed up to a major segment only. The MDS reads that
        # option when it starts. vstart.sh sets mds_debug_subtrees, which
        # starts a segment for every event.
        for key, value in (('mds_log_events_per_segment', 32),
                           ('mds_log_minor_segments_per_major_segment', 4),
                           ('mds_log_max_segments', max_segments),
                           ('mds_debug_subtrees', False)):
            self.config_set('mds', key, value)
            self.addCleanup(self.config_rm, 'mds', key)
        self.fs.rank_fail()
        self.fs.wait_for_daemons()
        # A [mds] value in ceph.conf wins over the mon config: vstart_runner
        # sets mds_log_max_segments there.
        self.fs.rank_asok(['config', 'set', 'mds_log_max_segments',
                           str(max_segments)])

        self.mount_a.run_shell(["mkdir", "bt_fill"])
        self.mount_a.run_shell(["mkdir"] + dirs)
        self.mount_a.run_shell(["touch"] + files)
        inos = {name: self.mount_a.path_to_ino(name) for name in dirs + files}
        # Drop the caps: a client that has the exclusive caps does not send
        # a request to change the mode.
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()
        created = mds_log()

        # Update the inodes after the next major segment has started, and
        # before the segments that created them expire. The pin does not
        # move anything, it is an update that the client cannot do by itself.
        fill(created['segadd'] + 12)
        updated = mds_log()
        for name in dirs:
            self.mount_a.setfattr(name, "ceph.dir.pin", "-1")
        self.mount_a.run_shell(["chmod", "0600"] + files)

        # Go on until the segments with the creates have expired and are
        # trimmed. The ones with the updates must not expire.
        fill(created['segadd'] + max_segments + 8)
        self.wait_until_true(
            lambda: mds_log()['expos'] >= created['wrpos'], timeout=60)
        trimmed = mds_log()
        self.assertLessEqual(trimmed['expos'], updated['wrpos'])
        self.assertLess(trimmed['segadd'] - updated['segadd'], max_segments)

        self.fs.rank_fail()
        self.fs.wait_for_daemons()
        self.fs.flush()

        metadata_pool = self.fs.get_metadata_pool_name()
        for name, ino in inos.items():
            pool = metadata_pool if name in dirs else None
            try:
                backtrace = self.fs.read_backtrace(ino, pool=pool)
            except ObjectNotFound:
                self.fail("no backtrace for %s (0x%x)" % (name, ino))
            self.assertEqual(backtrace['ancestors'][0]['dname'], name)

    def _list_inos(self, *dirs):
        """
        Map the path of every file under dirs to its inode number.
        """
        p = self.mount_a.run_shell(["find", *dirs, "-type", "f",
                                    "-printf", "%i %p\\n"])
        files = {}
        for line in p.stdout.getvalue().splitlines():
            ino, path = line.split(" ", 1)
            files[path] = int(ino)
        return files

    def _check_backtraces(self, files):
        for path, ino in files.items():
            backtrace = self.fs.read_backtrace(ino)
            self.assertEqual(list(reversed(path.split('/'))),
                             [a['dname'] for a in backtrace['ancestors']],
                             f"backtrace of {path} ({ino:#x})")

    def test_backtrace_expire_max_inflight(self):
        """
        That the backtraces of the inodes created or moved in expiring
        journal segments are all written when
        mds_log_expire_backtrace_max_inflight limits how many of those
        writes are in flight, also when many segments expire together and
        when the limit is changed or removed at runtime.
        """
        nfiles = 50

        # Small segments, so that a journal flush expires many at once.
        self.config_set('mds', 'mds_log_events_per_segment', 10)
        self.config_set('mds', 'mds_log_expire_backtrace_max_inflight', 1)

        for d in ["bt_a", "bt_b", "bt_c/sub"]:
            self.mount_a.create_n_files(f"{d}/file", nfiles)
        # A moved inode gets its backtrace written again.
        for i in range(0, nfiles, 5):
            self.mount_a.run_shell(["mv", f"bt_a/file_{i}",
                                    f"bt_c/sub/moved_{i}"])
        self.fs.flush()
        files = self._list_inos("bt_a", "bt_b", "bt_c")
        self.assertEqual(len(files), 3 * nfiles)
        self._check_backtraces(files)

        # Raise the limit, then remove it, with segments to expire.
        self.config_set('mds', 'mds_log_expire_backtrace_max_inflight', 4)
        self.mount_a.create_n_files("bt_d/file", nfiles)
        self.config_set('mds', 'mds_log_expire_backtrace_max_inflight', 0)
        self.mount_a.create_n_files("bt_e/file", nfiles)
        self.fs.flush()
        files = self._list_inos("bt_d", "bt_e")
        self.assertEqual(len(files), 2 * nfiles)
        self._check_backtraces(files)

        # The MDS still serves requests and trims its journal.
        self.mount_a.run_shell(["touch", "bt_a/after"])
        self.fs.flush()
        self._check_backtraces(self._list_inos("bt_a"))

    def test_backtrace_flush_on_deleted_data_pool(self):
        """
        that the MDS does not go read-only when handling backtrace update errors
        when backtrace updates are batched and flushed to RADOS (during journal trim)
        and some of the pool have been removed.
        """
        data_pool = self.fs.get_data_pool_name()
        extra_data_pool_name_1 = data_pool + '_extra1'
        self.fs.add_data_pool(extra_data_pool_name_1)

        self.mount_a.run_shell(["mkdir", "dir_x"])
        self.mount_a.setfattr("dir_x", "ceph.dir.layout.pool", extra_data_pool_name_1)
        self.mount_a.run_shell(["touch", "dir_x/file_x"])
        self.fs.flush()

        extra_data_pool_name_2 = data_pool + '_extra2'
        self.fs.add_data_pool(extra_data_pool_name_2)
        self.mount_a.setfattr("dir_x/file_x", "ceph.file.layout.pool", extra_data_pool_name_2)
        self.mount_a.run_shell(["setfattr", "-x", "ceph.dir.layout", "dir_x"])
        self.run_ceph_cmd("fs", "rm_data_pool", self.fs.name, extra_data_pool_name_1)
        self.fs.flush()

        # quick test to check if the mds has handled backtrace update failure
        # on the deleted data pool without going read-only.
        self.mount_a.run_shell(["mkdir", "dir_y"])

    def test_backtrace_flush_on_pool_deleted_from_osdmap(self):
        """
        That the MDS does not go read-only when a data pool is deleted from
        the OSD map while the segment of an inode that has its backtrace
        there is still to expire, whether that pool is an old pool of the
        inode or its own pool, and that the backtraces in the pools that
        are left are written.
        """
        data_pool = self.fs.get_data_pool_name()
        deleted_pool = data_pool + '_deleted'
        kept_pool = data_pool + '_kept'
        self.fs.add_data_pool(deleted_pool)
        self.fs.add_data_pool(kept_pool)
        deleted_pool_id = self.fs.mon_manager.get_pool_num(deleted_pool)
        kept_pool_id = self.fs.mon_manager.get_pool_num(kept_pool)

        # own_pool_file: in deleted_pool, old pool: data_pool.
        # old_pool_file: in kept_pool, old pools: data_pool and deleted_pool.
        self.mount_a.run_shell(["mkdir", "dir_d"])
        self.mount_a.setfattr("dir_d", "ceph.dir.layout.pool", deleted_pool)
        self.mount_a.run_shell(["touch", "dir_d/own_pool_file",
                                "dir_d/old_pool_file"])
        self.mount_a.setfattr("dir_d/old_pool_file", "ceph.file.layout.pool",
                              kept_pool)
        self.mount_a.run_shell(["setfattr", "-x", "ceph.dir.layout", "dir_d"])
        own_ino = self.mount_a.path_to_ino("dir_d/own_pool_file")
        old_ino = self.mount_a.path_to_ino("dir_d/old_pool_file")

        # The segments are still to expire: no backtrace written yet.
        for ino in (own_ino, old_ino):
            with self.assertRaises(ObjectNotFound):
                self.fs.read_backtrace(ino, pool=data_pool)
        with self.assertRaises(ObjectNotFound):
            self.fs.read_backtrace(old_ino, pool=kept_pool)

        self.run_ceph_cmd("fs", "rm_data_pool", self.fs.name, deleted_pool)
        self.run_ceph_cmd("osd", "pool", "rm", deleted_pool, deleted_pool,
                          "--yes-i-really-really-mean-it")

        # The writes to deleted_pool get ENOENT.  A read-only MDS never
        # finishes the flush.
        self.fs.rank_tell(["flush", "journal"], timeoutcmd=120)

        # The backtraces in the pools that are left point at the pool of
        # each inode, and the MDS still serves requests and trims its journal.
        self.assertEqual(self.fs.read_backtrace(own_ino, pool=data_pool)['pool'],
                         deleted_pool_id)
        for pool in (data_pool, kept_pool):
            self.assertEqual(
                self.fs.read_backtrace(old_ino, pool=pool)['pool'],
                kept_pool_id)
        self.mount_a.run_shell(["mkdir", "dir_after"])
        self.fs.rank_tell(["flush", "journal"], timeoutcmd=120)

    def _mds_log(self, key):
        return self.fs.mds_asok(['perf', 'dump', 'mds_log'])['mds_log'][key]

    def _start_new_segment(self):
        segadd = self._mds_log('segadd')
        while self._mds_log('segadd') == segadd:
            self.mount_a.run_shell(["touch", f"filler/f{next(self._filler)}"])

    def _trim_journal_past(self, pos):
        """
        Start new segments until the MDS has trimmed the journal past pos.
        The MDS expires the oldest segment only while it holds more than
        mds_log_max_segments, so add one segment at a time, and only when
        none is waiting to expire.
        """
        max_segments = int(self.fs.mds_asok(
            ['config', 'get', 'mds_log_max_segments'])['mds_log_max_segments'])
        def trimmed():
            perf = self.fs.mds_asok(['perf', 'dump', 'mds_log'])['mds_log']
            if perf['expos'] > pos:
                return True
            if perf['seg'] - perf['segexg'] - perf['segexd'] <= max_segments:
                self._start_new_segment()
            return False
        self.wait_until_true(trimmed, timeout=120, period=1)

    def _add_old_pool(self):
        data_pool = self.fs.get_data_pool_name()
        extra_data_pool_name = data_pool + '_extra'
        extra_pool_id = self.fs.add_data_pool(extra_data_pool_name)

        self.mount_a.run_shell(["mkdir", "dir_x", "dir_y", "dir_z", "filler"])
        self.mount_a.setfattr("dir_x", "ceph.dir.layout.pool", extra_data_pool_name)
        return data_pool, extra_data_pool_name, extra_pool_id

    def _setup_old_pool(self):
        data_pool, _, extra_pool_id = self._add_old_pool()

        # Replay starts at a major segment, so the MDS trims its journal
        # only up to one.  With mds_debug_subtrees, which vstart.sh turns on
        # and the fs suites don't, every request starts a major segment, so
        # the journal can be trimmed between the create and the later
        # update.  Without early replies, a request's update is journaled
        # and applied before the client sees the reply; sync doesn't wait
        # for that with ceph-fuse.  Settings made on the running MDS apply
        # at once and override ceph.conf, where vstart_runner sets
        # mds_log_max_segments.
        self.fs.mds_asok(['config', 'set', 'mds_debug_subtrees', 'true'])
        self.fs.mds_asok(['config', 'set', 'mds_early_reply', 'false'])
        self._filler = iter(range(10000))
        return data_pool, extra_pool_id

    def _set_max_segments(self, n):
        self.fs.mds_asok(['config', 'set', 'mds_log_max_segments', str(n)])

    def _lower_max_segments(self, target):
        """
        Lower mds_log_max_segments to target in steps, so that the journal
        never holds more than twice the limit: past that the MDS warns
        MDS_TRIM, and "mds fail" refuses.
        """
        while True:
            n = max(target, self._mds_log('seg') // 2 + 1)
            self._set_max_segments(n)
            if n == target:
                return
            self.wait_until_true(lambda: self._mds_log('seg') <= n,
                                 timeout=60, period=1)

    def _old_pool_window(self, create, later_op, attempts=3):
        """
        Make a file with create(i), which returns its path, run later_op(i)
        in a later journal segment, and trim the journal past the create,
        so that only later_op's update is left for replay.  Nothing is
        trimmed until later_op is journaled, so the create's segment can't
        expire first, and a few segments in between let the trimming stop
        short of later_op's segment.  If the MDS still stores the backtrace
        before the failover, there's nothing to test: check that the inode
        is still dirtyparent and dirtypool, and start over with a new file
        if it is not.

        Return (i, ino) of the file to test.
        """
        for i in range(attempts):
            self._set_max_segments(128)
            self._start_new_segment()
            path = create(i)
            ino = self.mount_a.path_to_ino(path)
            self.mount_a.run_shell(["sync"])
            create_end = self._mds_log('wrpos')

            for _ in range(4):
                self._start_new_segment()
            later_op(i)
            self.mount_a.run_shell(["sync"])

            # 8 is the minimum since squid
            self._lower_max_segments(8)
            self._trim_journal_past(create_end)
            states = self.fs.mds_asok(['dump', 'inode', hex(ino)])['states']
            if 'dirtyparent' in states and 'dirtypool' in states:
                return i, ino
            log.info(f"backtrace of {ino:#x} stored before the failover "
                     f"(states {states}), trying again with a new file")
        self.fail(f"backtrace stored before the failover in all {attempts} attempts")

    def _cold_lookup(self, path, data):
        """
        Read path with a cold MDS cache, so that the MDS finds the inode by
        the backtrace in the first data pool, and check that nothing was
        recorded as damaged.
        """
        self.mount_a.umount_wait()
        self.fs.rank_fail()
        self.fs.wait_for_daemons()
        self.mount_a.mount_wait()
        self.assertEqual(self.mount_a.read_file(path), data)
        self.assertEqual(self.fs.mds_asok(["damage", "ls"]), [])

    def test_backtrace_old_pool_after_rename_and_replay(self):
        """
        That a file created in a non-default data pool still gets its
        backtrace in the default data pool when it is renamed in a later
        journal segment and the MDS fails over after the create's segment
        is trimmed but before the rename's segment expires.
        """
        data_pool, extra_pool_id = self._setup_old_pool()

        def create(i):
            self.mount_a.run_shell(["touch", f"dir_x/file_{i}.tmp"])
            return f"dir_x/file_{i}.tmp"

        def rename(i):
            # The rename journals the backtrace update in a later segment
            self.mount_a.run_shell(["mv", f"dir_x/file_{i}.tmp", f"dir_x/file_{i}"])

        i, file_ino = self._old_pool_window(create, rename)

        self.fs.rank_fail()
        self.fs.wait_for_daemons()
        self.fs.mds_asok(["flush", "journal"])

        backtrace = self.fs.read_backtrace(file_ino, pool=data_pool)
        self.assertEqual(backtrace['pool'], extra_pool_id)
        self.assertEqual([f'file_{i}', 'dir_x'], [a['dname'] for a in backtrace['ancestors']])

    def _journaled_backtrace_updates(self):
        """
        Take the file system down, and return the state of each backtrace
        update in the journal of rank 0, as lists by inode number.
        """
        path = "/tmp/journal_backtrace_updates.json"
        self.fs.fail()
        self.fs.journal_tool(["event", "get", "json", "--path", path], 0, quiet=True)
        events = json.loads(self.fs.tool_remote.sh(["cat", path]))
        self.fs.set_joinable()
        self.fs.wait_for_daemons()

        updates = {}
        for event in events:
            for lump in event.get('metablob', {}).get('lumps', []):
                for bit in lump['dirlump']['full bits']:
                    state = bit['state'].split('+')
                    if 'dirty_parent' in state:
                        updates.setdefault(bit['inode']['ino'], []).append(state)
        return updates

    def test_backtrace_old_pool_with_early_reply(self):
        """
        That a backtrace update is journaled with DIRTYPOOL even when it
        follows the create, or a layout pool change, so closely that the MDS
        has replied to that request but not committed it yet.
        """
        _, extra_data_pool_name, _ = self._add_old_pool()
        files = 20

        # Nothing may be trimmed before the journal is read.  vstart.sh turns
        # on mds_debug_subtrees, which starts a segment for every request.
        self.fs.mds_asok(['config', 'set', 'mds_debug_subtrees', 'false'])
        self._set_max_segments(1000)

        # For the pool change, start with files that are committed and whose
        # backtraces are stored, so that only the change can set DIRTYPOOL
        self.mount_a.run_python(dedent(f"""
            import os
            os.chdir("{self.mount_a.hostfs_mntpt}")
            for i in range({files}):
                open(f"dir_y/layout_{{i}}.tmp", "w").close()
            """))
        self.mount_a.run_shell(["sync"])
        self.fs.mds_asok(["flush", "journal"])

        # One process, so that nothing gives the MDS time to commit.  The
        # unlinks come last, because the MDS then reintegrates the strays into
        # dir_y, and a rename there would wait for that.  The fsync of the
        # directories waits until all updates are journaled.
        inos = json.loads(self.mount_a.run_python(dedent(f"""
            import json, os
            os.chdir("{self.mount_a.hostfs_mntpt}")
            for i in range({files}):
                open(f"dir_x/rename_{{i}}.tmp", "w").close()
                os.rename(f"dir_x/rename_{{i}}.tmp", f"dir_x/rename_{{i}}")
            for i in range({files}):
                os.setxattr(f"dir_y/layout_{{i}}.tmp", "ceph.file.layout.pool",
                            b"{extra_data_pool_name}")
                os.rename(f"dir_y/layout_{{i}}.tmp", f"dir_y/layout_{{i}}")
            for i in range({files}):
                open(f"dir_x/unlink_{{i}}", "w").close()
                os.link(f"dir_x/unlink_{{i}}", f"dir_y/unlink_{{i}}")
                os.unlink(f"dir_x/unlink_{{i}}")
            for d in ("dir_x", "dir_y"):
                fd = os.open(d, os.O_RDONLY)
                os.fsync(fd)
                os.close(fd)
            print(json.dumps({{name: [os.stat(f"{{name}}_{{i}}").st_ino for i in range({files})]
                              for name in ("dir_x/rename", "dir_y/layout", "dir_y/unlink")}}))
            """)))

        updates = self._journaled_backtrace_updates()
        missing = {}
        for name, file_inos in inos.items():
            states = [updates.get(ino, []) for ino in file_inos]
            # The create or the pool change, and the update that followed it
            self.assertTrue(all(len(s) >= 2 for s in states), f"{name}: {states}")
            missing[name] = sum(any('dirty_pool' not in u for u in s) for s in states)
        log.info(f"files with a backtrace update without dirty_pool, of {files}: {missing}")
        self.assertEqual(set(missing.values()), {0}, missing)

    def test_backtrace_old_pool_after_rename_with_hardlink(self):
        """
        That a file in a non-default data pool, hard linked and renamed in a
        later journal segment, can still be opened through the hard link
        with a cold cache after the MDS replays that segment.
        """
        data_pool, extra_pool_id = self._setup_old_pool()

        def create(i):
            self.mount_a.write_file(f"dir_x/file_{i}.tmp", "data")
            return f"dir_x/file_{i}.tmp"

        def link_and_rename(i):
            self.mount_a.run_shell(["ln", f"dir_x/file_{i}.tmp", f"dir_y/lnk_{i}"])
            self.mount_a.run_shell(["mv", f"dir_x/file_{i}.tmp", f"dir_x/file_{i}"])

        i, file_ino = self._old_pool_window(create, link_and_rename)

        self.fs.rank_fail()
        self.fs.wait_for_daemons()
        self.fs.mds_asok(["flush", "journal"])

        backtrace = self.fs.read_backtrace(file_ino, pool=data_pool)
        self.assertEqual(backtrace['pool'], extra_pool_id)
        self.assertEqual([f'file_{i}', 'dir_x'], [a['dname'] for a in backtrace['ancestors']])
        self._cold_lookup(f"dir_y/lnk_{i}", "data")

    def test_backtrace_old_pool_after_unlink_to_stray(self):
        """
        That a hard-linked file in a non-default data pool, whose primary
        link is removed in a later journal segment, keeps its backtrace in
        the default data pool after the MDS replays that segment, so that
        a remaining hard link can be opened with a cold cache.

        The MDS soon reintegrates the stray into one of the remaining links,
        and that one can be opened without the backtrace.  So keep two, and
        open the other one.  They are in different directories because
        loading a directory also brings the inodes of its primary links
        into the cache.
        """
        data_pool, extra_pool_id = self._setup_old_pool()
        link_dirs = ["dir_y", "dir_z"]

        def create(i):
            self.mount_a.write_file(f"dir_x/file_{i}", "data")
            for d in link_dirs:
                self.mount_a.run_shell(["ln", f"dir_x/file_{i}", f"{d}/lnk_{i}"])
            return f"dir_x/file_{i}"

        def unlink_primary(i):
            self.mount_a.run_shell(["rm", f"dir_x/file_{i}"])

        i, file_ino = self._old_pool_window(create, unlink_primary)

        self.fs.rank_fail()
        self.fs.wait_for_daemons()
        self.fs.mds_asok(["flush", "journal"])

        backtrace = self.fs.read_backtrace(file_ino, pool=data_pool)
        self.assertEqual(backtrace['pool'], extra_pool_id)
        primary_dir = backtrace['ancestors'][1]['dname']
        self.assertNotEqual(primary_dir, "dir_x")
        remote_dir = next(d for d in link_dirs if d != primary_dir)
        log.info(f"primary link is in {primary_dir}, opening the one in {remote_dir}")
        self._cold_lookup(f"{remote_dir}/lnk_{i}", "data")
