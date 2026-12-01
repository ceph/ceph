import itertools

import time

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

    def test_backtrace_in_default_pool_after_failover(self):
        """
        That a file in another data pool than the default one has its
        backtrace in the default pool too after the MDS failed between two
        updates of the backtrace.

        An inode is looked up by number through the backtrace in the default
        pool, which names the pool that the file is in. Only the journal
        event of the create says that this copy is due. Remove the file's
        primary link while it has others, in a later log segment than the
        create, let the journal be trimmed past the create but not past the
        unlink, and fail the MDS.
        """
        nfiles = 5
        default_pool = self.fs.get_data_pool_name()
        pool = default_pool + '_second'
        pool_id = self.fs.add_data_pool(pool)

        # Small log segments, so that a few hundred requests take the journal
        # from the create to where it is trimmed. A major segment, which is
        # where the journal can be trimmed to, starts every fifth segment.
        # That setting is read when an MDS takes the rank.
        self.config_set('mds', 'mds_log_events_per_segment', 32)
        self.config_set('mds', 'mds_log_max_segments', 16)
        self.config_set('mds', 'mds_log_minor_segments_per_major_segment', 4)
        self.fs.rank_fail()
        self.fs.wait_for_daemons()
        # A local ceph.conf wins over the mon config: vstart_runner sets
        # mds_log_max_segments there and vstart.sh mds_debug_subtrees (a
        # subtree map after every event). Override both on the running MDS.
        self.fs.rank_tell(['config', 'set', 'mds_log_max_segments', '16'])
        self.fs.rank_tell(['config', 'set', 'mds_debug_subtrees', 'false'])

        def journal():
            return self.fs.rank_asok(['perf', 'dump', 'mds_log'])['mds_log']

        def in_default_pool(inos):
            found = 0
            for ino in inos:
                try:
                    self.fs.read_backtrace(ino, pool=default_pool)
                    found += 1
                except ObjectNotFound:
                    pass
            return found

        filled = [0]

        def fill(count):
            # one journal event each
            first = filled[0]
            filled[0] += count
            self.mount_a.run_shell_payload(
                f"for i in $(seq {first} {filled[0] - 1}); do mkdir fill/$i; done")

        self.mount_a.run_shell_payload("mkdir fill pooled")
        self.mount_a.setfattr("pooled", "ceph.dir.layout.pool", pool)
        self.mount_a.run_shell_payload(f"""
mkdir pooled/tree pooled/one pooled/two
for i in $(seq 1 {nfiles}); do
    echo data$i > pooled/tree/$i
    ln pooled/tree/$i pooled/one/$i
    ln pooled/tree/$i pooled/two/$i
done
""")
        inos = [self.mount_a.path_to_ino(f"pooled/tree/{i}")
                for i in range(1, nfiles + 1)]
        time.sleep(1)
        created = journal()

        # Go on until a major segment has started since the create, and stop
        # well before the create's segment expires, which is when there are
        # 16 newer ones.
        while journal()['segadd'] - created['segadd'] < 11:
            fill(16)
        if in_default_pool(inos):
            self.skipTest("the backtraces were stored before the unlinks")
        self.mount_a.run_shell_payload("rm pooled/tree/*")
        time.sleep(1)
        unlinked = journal()
        self.assertLess(unlinked['segadd'] - created['segadd'], 16)

        # Trimmed past the creates. The segment of the unlinks is the one
        # that the inodes are in now, and it expires a good 200 events
        # later.
        for _ in range(60):
            if journal()['expos'] >= created['wrpos']:
                break
            fill(16)
            time.sleep(1)
        trimmed = journal()
        self.assertGreaterEqual(trimmed['expos'], created['wrpos'])
        if trimmed['expos'] > unlinked['wrpos'] or in_default_pool(inos):
            self.skipTest("the backtraces were stored before the MDS failed")

        self.fs.rank_fail()
        self.fs.wait_for_daemons()

        # The next MDS replays the unlinks and not the creates. It stores the
        # backtraces when the segment of the unlinks expires.
        self.fs.rank_asok(["flush", "journal"])

        # One of the other two links is the primary link by now. The other
        # is found through the backtrace in the default pool when the inode
        # is not in cache, so read one directory at a time, each with an
        # empty cache.
        unreadable = []
        for d in ("one", "two"):
            self.mount_a.umount_wait()
            self.fs.rank_tell(["cache", "drop"])
            self.mount_a.mount_wait()
            for i in range(1, nfiles + 1):
                path = f"pooled/{d}/{i}"
                p = self.mount_a.run_shell(["cat", path], check_status=False)
                if p.returncode != 0:
                    unreadable.append(f"{path}: {p.stderr.getvalue().strip()}")
                else:
                    self.assertEqual(p.stdout.getvalue(), f"data{i}\n")
        damage = self.fs.rank_tell(["damage", "ls"])
        self.assertEqual(unreadable, [], f"damage ls: {damage}")
        self.assertEqual(damage, [])

        for ino in inos:
            backtrace = self.fs.read_backtrace(ino, pool=pool)
            self.assertEqual(backtrace['pool'], pool_id)
            backtrace = self.fs.read_backtrace(ino, pool=default_pool)
            self.assertEqual(backtrace['pool'], pool_id)


class TestBacktraceMultiMDS(CephFSTestCase):
    # two active ranks and a standby that takes over the failed one
    MDSS_REQUIRED = 3

    def test_backtrace_in_default_pool_after_cross_rank_rename(self):
        """
        That a new file in another data pool than the default one, renamed
        to a directory of another rank before its backtrace is stored, has
        its backtrace in the default pool after the importing rank failed.

        The rank that created the file forgets about the backtrace when it
        exports the inode. The importer takes that over, but all that its
        journal has for the inode is the rename.
        """
        nfiles = 5
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()
        default_pool = self.fs.get_data_pool_name()
        pool = default_pool + '_second'
        pool_id = self.fs.add_data_pool(pool)

        # r1 is not empty: an empty directory is exported straight back
        self.mount_a.run_shell_payload("mkdir r0 r1; touch r1/x")
        self.mount_a.setfattr("r0", "ceph.dir.pin", "0")
        self.mount_a.setfattr("r1", "ceph.dir.pin", "1")
        self.mount_a.setfattr("r0", "ceph.dir.layout.pool", pool)
        self._wait_subtrees([('/r1', 1)], status=self.fs.status(), rank=1,
                            path='/r1', timeout=90)

        self.mount_a.run_shell_payload(f"""
for i in $(seq 1 {nfiles}); do echo data$i > r0/$i; done
for i in $(seq 1 {nfiles}); do mv r0/$i r1/$i; done
""")
        inos = [self.mount_a.path_to_ino(f"r1/{i}")
                for i in range(1, nfiles + 1)]

        # Let rank 1 journal the renames; their segment is far from expiring.
        # A rename that is not safe yet would be sent again by the client
        # after the failover, which is not the case that is tested here.
        time.sleep(10)
        self.fs.rank_fail(rank=1)
        self.fs.wait_for_daemons()

        for r in self.fs.get_ranks():
            self.fs.rank_asok(["flush", "journal"], rank=r['rank'])
        for ino in inos:
            backtrace = self.fs.read_backtrace(ino, pool=default_pool)
            self.assertEqual(backtrace['pool'], pool_id)
