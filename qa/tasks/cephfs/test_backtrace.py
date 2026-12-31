import itertools

from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.cephfs.filesystem import ObjectNotFound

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

    def test_split_during_backtrace_expire(self):
        """
        That a directory can be split, and files be created in it, while
        most of its inodes wait for their backtraces to be written by an
        expiring journal segment.
        """
        nfiles = 1000

        def set_config(who, opt, val):
            self.addCleanup(self.config_rm, who, opt)
            self.config_set(who, opt, val)

        def get_perf(subsys, name):
            return self.fs.rank_asok(['perf', 'dump', subsys, name])[subsys][name]

        # Leave all the backtraces to the flush below.
        set_config('mds', 'mds_log_max_segments', 100000)
        set_config('mds', 'mds_log_expire_backtrace_max_inflight', 1)
        self.mount_a.create_n_files("splitdir/file", nfiles)

        # One write at a time, and each takes 10 ms or more.
        set_config('osd', 'osd_debug_inject_dispatch_delay_duration', 0.01)
        set_config('osd', 'osd_debug_inject_dispatch_delay_probability', 1)

        writes = get_perf('objecter', 'op_w')
        splits = get_perf('mds', 'dir_split')
        flush = self.run_ceph_cmd(args=['tell', f'mds.{self.fs.id}:0',
                                        'flush', 'journal'], wait=False)
        self.wait_until_true(
            lambda: get_perf('objecter', 'op_w') - writes >= 20,
            timeout=60, period=1)

        self.fs.rank_asok(['dirfrag', 'split', '/splitdir', '0/0', '1'])
        # Waits for the split, which waits for the inodes with an auth pin.
        self.mount_a.run_shell(['touch', 'splitdir/during'])
        written = get_perf('objecter', 'op_w') - writes
        self.assertEqual(get_perf('mds', 'dir_split') - splits, 1)
        self.assertLess(written, nfiles)

        self.config_set('osd', 'osd_debug_inject_dispatch_delay_probability', 0)
        flush.wait()
        # The backtraces were indeed waiting for the flush.
        self.assertGreaterEqual(get_perf('objecter', 'op_w') - writes, nfiles)

        # None got lost on the way.
        self.fs.flush()
        files = self._list_inos("splitdir")
        self.assertEqual(len(files), nfiles + 1)
        sample = [f"splitdir/file_{i}" for i in range(0, nfiles, 50)]
        sample.append("splitdir/during")
        self._check_backtraces({path: files[path] for path in sample})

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
