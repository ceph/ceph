from io import StringIO
from os.path import basename
import base64
import json
import os
import random
import string
import time

from logging import getLogger
from teuthology.contextutil import safe_while
from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.cephfs.fuse_mount import FuseMount
from tasks.cephfs.xfstests_dev import XFSTestsDev

log = getLogger(__name__)

class FSCryptTestCase(CephFSTestCase):
    CLIENTS_REQUIRED = 1

    def setUp(self):
        super().setUp()

        self.get_ceph_cmd_result(
                'auth', 'caps', "client.0",
                'mds', 'allow *',
                'mon', 'allow *',
                 'osd', 'allow *')
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()

        self.protector = ''.join(random.choice(string.ascii_letters) for _ in range(8))
        self.key_file = "/tmp/key"
        self.path = "dir/"

        self.mount_a.run_shell_payload("sudo fscrypt --help")
        self.mount_a.run_shell_payload("sudo fscrypt setup --help")
        self.mount_a.run_shell_payload("sudo fscrypt setup --force --verbose")
        self.mount_a.run_shell_payload("sudo fscrypt status --verbose")
        self.mount_a.run_shell_payload(f"sudo fscrypt setup {self.mount_a.hostfs_mntpt} --verbose")
        self.mount_a.run_shell_payload("sudo fscrypt status --verbose")
        self.mount_a.run_shell_payload(f"sudo dd if=/dev/urandom of={self.key_file} bs=32 count=1")
        self.mount_a.run_shell_payload(f"mkdir -p {self.path}")
        self.mount_a.run_shell_payload(f"sudo fscrypt encrypt --verbose --source=raw_key --name={self.protector} --no-recovery --skip-unlock --key={self.key_file} {self.path}")
        self.mount_a.run_shell_payload(f"sudo fscrypt unlock --verbose --key=/tmp/key {self.path}")

    def tearDown(self):
        self.mount_a.run_shell_payload(f"sudo fscrypt purge --force --verbose {self.mount_a.hostfs_mntpt}")

        super().tearDown()

class TestFSCrypt(FSCryptTestCase):

    def test_fscrypt_basic_mount(self):
        """
        That fscrypt can be setup and ingest files.
        """

        self.mount_a.run_shell_payload(f"cp -av /usr/include {self.path}/")

class TestFSCryptRecovery(FSCryptTestCase):

    def test_fscrypt_journal_recovery(self):
        """
        That alternate_name can be recovered from the journal.
        """

        file = ''.join(random.choice(string.ascii_letters) for _ in range(255))

        self.mount_a.run_shell_payload(f"cd {self.path} && dd if=/dev/urandom of={file} bs=512 count=1 oflag=sync && sync . && stat {file}")

        def verify_alternate_name():
            J = self.fs.read_cache("/dir", depth=0)
            self.assertEqual(len(J), 1)
            inode = J[0]
            dirfrags = inode['dirfrags']
            self.assertEqual(len(dirfrags), 1)
            dirfrag = dirfrags[0]
            dentries = dirfrag['dentries']
            self.assertEqual(len(dentries), 1)
            # we don't know it's encrypted name, so we cannot verify that it's {file}
            dentry = dentries[0]
            name = basename(dentry['path'])
            # https://github.com/ceph/ceph-client/blob/fec50db7033ea478773b159e0e2efb135270e3b7/fs/ceph/crypto.h#L65-L90
            self.assertEqual(len(name), 240)
            alternate_name = dentry['alternate_name']
            self.assertGreater(len(alternate_name), 240)

        verify_alternate_name()

        self.fs.fail()

        self.fs.journal_tool(['event', 'recover_dentries', 'list'], 0)
        self.fs.journal_tool(['journal', 'reset', '--yes-i-really-really-mean-it'], 0)

        self.fs.set_joinable()
        self.fs.wait_for_daemons()

        # load all inodes into cache (may be cleared by journal reset)
        self.mount_a.run_shell_payload(f"cd {self.path} && find")

        verify_alternate_name()

        self.mount_a.run_shell_payload(f"cd {self.path} && stat {file}")

    def _get_altname(self):
        """
        Get the alternate_name of the only dentry in the encrypted directory
        from the MDS cache.
        """

        dentries = []
        for frag in self.fs.read_cache("/dir", depth=0)[0]['dirfrags']:
            dentries += [dn for dn in frag['dentries'] if not dn['is_null']]
        self.assertEqual(len(dentries), 1)
        return base64.b64decode(dentries[0]['alternate_name'])

    def _replay_and_check(self, name):
        """
        Fail the file system so that an MDS replays the journal, then check
        that the encrypted directory has name and that its alternate_name did
        not change.
        """

        # The unmount waits for the MDS to journal everything, so read the
        # cache after it. See TestCharMapRecovery._replay_and_check.
        self.mount_a.umount_wait()
        altname = self._get_altname()

        self.fs.fail()
        self.fs.set_joinable()
        self.fs.wait_for_daemons()

        self.mount_a.mount_wait()
        self.mount_a.run_shell_payload(f"sudo fscrypt unlock --verbose --key={self.key_file} {self.path}")
        self.mount_a.run_shell_payload(f"stat {self.path}/{name}")
        self.assertEqual(self.mount_a.ls(self.path), [name])
        self.assertEqual(self._get_altname(), altname)

    def test_fscrypt_recreate_after_unlink_recovery(self):
        """
        That the MDS can replay an unlink and a create of the same long name
        when the journal no longer has the first create. Only a long name has
        an alternate_name, and it is the same one both times.
        """

        file = ''.join(random.choice(string.ascii_letters) for _ in range(255))

        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of={self.path}/{file} conv=fsync bs=1 count=1")
        altname = self._get_altname()
        self.assertGreater(len(altname), 0)
        # replay should not see the create
        self.fs.flush()

        self.mount_a.run_shell_payload(f"rm {self.path}/{file}")
        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of={self.path}/{file} conv=fsync bs=1 count=1")
        self.assertEqual(self._get_altname(), altname)

        self._replay_and_check(file)

    def test_fscrypt_recreate_other_case_recovery(self):
        """
        That the MDS can replay "rm Foo; touch FOO" in an encrypted
        case-insensitive directory. The alternate_name is the encrypted
        original name, so it changes.
        """

        if not isinstance(self.mount_a, FuseMount):
            self.skipTest("Requires FUSE client for charmap")

        self.mount_a.setfattr(self.path, "ceph.dir.casesensitive", "0")
        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of={self.path}/Foo conv=fsync bs=1 count=1")
        altname = self._get_altname()
        self.assertGreater(len(altname), 0)
        self.mount_a.run_shell_payload(f"rm {self.path}/Foo")
        self.mount_a.run_shell_payload(f"dd if=/dev/urandom of={self.path}/FOO conv=fsync bs=1 count=1")
        self.assertNotEqual(self._get_altname(), altname)

        self._replay_and_check("FOO")

class TestFSCryptRMW(FSCryptTestCase):
    CLIENTS_REQUIRED = 2
    def setUp(self):
        super().setUp()
        self.mount_b.run_shell_payload(f"sudo fscrypt unlock --quiet --key=/tmp/key {self.path}")

    def test_fscrypt_overwrite_block_boundary(self):
        """Test writing data with small, half write on previous block and trailing on new block"""

        file = f'{self.path}/file.log'

        size = 5529
        offset = 3379
        contents = 's' * size
        self.mount_a.write_file_ex(path=file, bs=1, data=contents, offset=offset)

        time.sleep(10)

        size = 4033
        offset = 4127
        contents = 't' * size
        self.mount_a.write_file_ex(path=file, bs=1, data=contents, offset=offset)

    def test_fscrypt_huge_hole(self):
        """Test writing data with huge hole, half write on previous block and trailing on new block"""

        file = f'{self.path}/file.log'

        size = 4096
        offset = 2147477504
        contents = 's' * size
        self.mount_a.write_file_ex(path=file, bs=1, data=contents, offset=offset)
        time.sleep(10)

        size = 8
        offset = 12
        contents = 't' * size
        self.mount_a.write_file_ex(path=file, bs=1, data=contents, offset=offset)

    def test_fscrypt_med_hole_write_boundary(self):
        """Test writing data past many holes on offset 0 of block"""

        file = f'{self.path}/file.log'

        #reproducing sys calls after ffsb bench has started
        size = 3192
        offset = 60653568
        contents = 's' * size
        self.mount_a.write_file_ex(path=file, bs=1, data=contents, offset=offset)

    def test_fscrypt_simple_rmw(self):
        """ Test simple rmw"""

        file = f'{self.path}/file.log'

        size = 32
        offset = 0
        contents = 's' * size
        self.mount_a.write_file_ex(path=file, bs=1, data=contents, offset=offset)

        size = 8
        offset = 8
        contents = 't' * size
        self.mount_a.write_file_ex(path=file, bs=1, data=contents, offset=offset)

        src_hash = self.mount_a.dir_checksum(path=file)
        dest_hash = self.mount_b.dir_checksum(path=file)

        if src_hash != dest_hash:
            raise ValueError

    def test_fscrypt_truncate_overwrite(self):
        """ Test copy smaller file -> larger file gets new file size"""

        file1 = f'{self.path}/file1.log'
        file2 = f'{self.path}/file2.log'
        expected_size = 1024

        self.mount_a.touch(file1)
        self.mount_a.touch(file2)

        self.mount_a.truncate(file1, 1048576)
        self.mount_a.truncate(file2, 1024)

        #simulate copy file2 -> file1
        self.mount_a.copy_file_range(file2, file1, 9223372035781033984)
        actual_size = self.mount_a.stat(file1)['st_size']

        if actual_size != expected_size:
            raise ValueError

    def test_fscrypt_truncate_path(self):
        """ Test overwrite/cp displays effective_size and not real size"""

        file = f'{self.path}/file.log'
        expected_size = 68686

        #fstest create test1 0644;
        self.mount_a.touch_os(file)

        #fstest truncate test1 68686;
        self.mount_a.truncate(file, expected_size)

        #fstest stat test1 size
        if self.mount_a.lstat(file)['st_size'] != expected_size:
            raise ValueError
        #stat above command returns 69632 instead of truncated value.

    def test_fscrypt_lchown_symlink(self):
        """ Test lchown to ensure target is set"""

        file1 = f'{self.path}/file1.log'

        self.mount_a.touch(file1)

        #fstest symlink file1 symlink1
        file2 = f'{self.path}/symlink'
        self.mount_a.symlink(file1, file2)

        #fstest lchown symlink1 135 579
        self.mount_a.lchown(file2, 1000, 1000)

        # ls -l
        #-rw-r--r--. 1 root root  0 Apr 22 18:11 file1
        #lrwxrwxrwx. 1  135  579 46 Apr 22 18:11 symlink1 -> ''$'\266\310''%'$'\005''W'$'\335''.'$'\355\211''kblD'$'\300''gq'$'\002\236\367''3'$'\255\201\001''Z6;'$'\221''&'$'\216\331\177''Q'
        ###if os.readlink(file2) != file1:
           ### raise Exception

    def test_fscrypt_900mhole_100mwrite(self):
        """ Test 900m hole 100m data write"""

        size = 100
        offset = 900

        files=[f'{self.path}/kfile.log', f'{self.path}/fuse_file.log']
        KERNEL_INDEX = 0
        FUSE_INDEX = 1

        self.mount_a.write_n_mb(files[KERNEL_INDEX], size, seek=offset)
        src_hash = self.mount_a.dir_checksum(path=files[KERNEL_INDEX])
        dest_hash = self.mount_b.dir_checksum(path=files[KERNEL_INDEX])

        if src_hash != dest_hash:
            raise ValueError

        self.mount_b.write_n_mb(files[FUSE_INDEX], size, seek=offset)
        src_hash = self.mount_b.dir_checksum(path=files[FUSE_INDEX])
        dest_hash = self.mount_a.dir_checksum(path=files[FUSE_INDEX])

        if src_hash != dest_hash:
            raise ValueError

    def test_fscrypt_1gwrite_400m600mwrite(self):
        """ Test 200M overwrite of 1G file"""

        file=f'{self.path}/file.log'

        self.mount_a.write_n_mb(file, 1000)
        self.mount_b.write_n_mb(file, 200, seek=400)
        client1_hash = self.mount_a.dir_checksum(path=file)
        client2_hash = self.mount_b.dir_checksum(path=file)

        if client1_hash != client2_hash:
            raise ValueError

    def test_fscrypt_truncate_ladder(self):
        """ Test truncate down from 1GB"""

        file = f'{self.path}/file.log'
        expected_sizes = [1024, 900, 500, 1]

        # define the truncate side and the read side
        tside = self.mount_a
        rside = self.mount_b

        tside.touch(file)

        for expected_size in expected_sizes:
            tside.truncate(file, expected_size)
            tside_size = tside.stat(file)['st_size']
            rside_size = rside.stat(file)['st_size']
            if tside_size != rside_size:
                raise ValueError

            #swap which client does the truncate
            tside, rside = rside, tside

    def test_fscrypt_truncate_contents(self):
        """ Test invalidate cache on truncate"""

        file = f'{self.path}/file.log'
        contents = 'ab'

        # set up file with initial contents
        self.mount_a.write_file_ex(file, contents)

        # check to ensure contents for size 1 get returned only
        expected_contents = 'a'
        self.mount_a.truncate(file, 1)
        contents = self.mount_a.read_file(file)
        if expected_contents != contents:
            raise ValueError

        # extend file and ensure old data got invalidated
        expected_contents = 'a\0\0\0'
        self.mount_a.truncate(file, 4)
        contents = self.mount_a.read_file(file)
        if expected_contents != contents:
            raise ValueError

    def strided_tests(self, fscrypt_block_size, write_size, num_writes, shared_file, fill):
        wside = self.mount_a
        rside = self.mount_b

        contents = fill * write_size * num_writes

        for i in range(num_writes):
            offset = i * write_size
            end_offset = offset + write_size
            strided_write = contents[offset:end_offset]
            s_size = len(strided_write)
            print(f"=============== {offset} to - {end_offset} size: {s_size} ==============")
            wside.write_file_ex(path=shared_file, data=strided_write, bs=1, offset=offset, sync=True)
            wside, rside = rside, wside

        shared_contents1 = wside.read_file(shared_file)
        shared_contents2 = rside.read_file(shared_file)

        if shared_contents1 != shared_contents2:
            raise ValueError

        if contents != shared_contents1:
            print(f"================= {contents} \n vs \n {shared_contents1}")
            raise ValueError

    def test_fscrypt_strided_small(self):
        """ Test strided i/o within a single fscrypt block"""

        fscrypt_block_size = 4096
        write_size = 256
        num_writes = 16
        shared_file = f'{self.path}/file.log'
        fill = 's'

        self.strided_tests(fscrypt_block_size, write_size, num_writes, shared_file, fill)

    def test_fscrypt_strided_regular_write(self):
        """ Test aligned strided i/o on fscrypt block"""

        fscrypt_block_size = 4096
        write_size = fscrypt_block_size
        num_writes = 16
        shared_file = f'{self.path}/file.log'
        fill = 's'

        self.strided_tests(fscrypt_block_size, write_size, num_writes, shared_file, fill)

    def test_unaligned_strided_write(self):
        """ Test unaligned strided i/o on fscrypt block"""

        fscrypt_block_size = 4096
        write_size = 4000
        num_writes = 16
        shared_file = f'{self.path}/file.log'
        fill = 's'

        self.strided_tests(fscrypt_block_size, write_size, num_writes, shared_file, fill)

class _FSCryptVolumeTestCase(CephFSTestCase):
    MDSS_REQUIRED = 2

    def setUp(self):
        super().setUp()

        self.get_ceph_cmd_result(
                'auth', 'caps', "client.0",
                'mds', 'allow *',
                'mon', 'allow *',
                 'osd', 'allow *')
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()

        self.protector = ''.join(random.choice(string.ascii_letters) for _ in range(8))
        self.key_file = "/tmp/key_volume"
        self.path = "dir/"

        # Mount setup reads /etc/fscrypt.conf, which this creates.
        self.mount_a.run_shell_payload("sudo fscrypt setup --force --verbose")
        self.mount_a.run_shell_payload(f"sudo fscrypt setup {self.mount_a.hostfs_mntpt} --verbose")
        self.mount_a.run_shell_payload("sudo fscrypt status --verbose")
        self.mount_a.run_shell_payload(f"sudo dd if=/dev/urandom of={self.key_file} bs=32 count=1")
        self.mount_a.run_shell_payload(f"mkdir -p {self.path}")

    def tearDown(self):
        self.mount_a.run_shell_payload(f"sudo fscrypt purge --force --verbose {self.mount_a.hostfs_mntpt}")
        super().tearDown()

    def _get_sv_path(self, v, sv):
        sv_path = self.get_ceph_cmd_stdout(f'fs subvolume getpath {v} {sv}')
        sv_path = sv_path.strip()
        # delete slash at the beginning of path
        sv_path = sv_path[1:]

        sv_path = os.path.join(self.mount_a.mountpoint, sv_path)
        return sv_path

    def _fs_cmd(self, *args):
        return self.get_ceph_cmd_stdout("fs", *args)

    def __check_clone_state(self, states, volname, clone, clone_group=None, timo=120):
        if isinstance(states, str):
            states = (states, )

        args = ["clone", "status", volname, clone]
        if clone_group:
            args.append(clone_group)
        args = tuple(args)

        msg = (f'Executed cmd "{args}" {timo} times; clone was never in '
               f'"{states}" state(s).')

        with safe_while(tries=timo, sleep=1, action=msg) as proceed:
            while proceed():
                result = json.loads(self._fs_cmd(*args))
                current_state = result["status"]["state"]

                log.debug(f'current clone state = {current_state}')
                if current_state in states:
                    return

    def _wait_for_clone_to_complete(self, volname, clone, clone_group=None, timo=120):
        self.__check_clone_state("complete", volname, clone, clone_group, timo)

class TestFSCryptVolumes(_FSCryptVolumeTestCase):
    def test_fscrypt_snap(self):
        """ Test that snapshot names are not encrypted """

        self.mount_a.run_shell_payload(f"sudo fscrypt encrypt --verbose --source=raw_key --name={self.protector} --no-recovery --key={self.key_file} {self.path}")

        snap_path = f'{self.path}/.snap/s1'
        self.mount_a.run_shell_payload(f'mkdir -p {snap_path}')
        self.mount_a.run_shell_payload(f'ls {snap_path}')

        self.mount_a.run_shell_payload(f"sudo fscrypt lock --verbose {self.path}")
        self.mount_a.run_shell_payload(f'ls {snap_path}')

    def test_fscrypt_snap_mgr(self):
        """ Test that mgr created snapshots are readable in unlocked state """
        v = "cephfs"
        sv = "sv1"
        ss = "ss1"

        self.run_ceph_cmd(f'fs subvolume create {v} {sv} --mode=777')
        sv_path = self._get_sv_path(v, sv)

        # ensure subvol exists
        self.mount_a.run_shell_payload(f'ls {sv_path}')

        # encrypt and unlock subvol
        self.mount_a.run_shell_payload(f"sudo fscrypt encrypt --verbose --source=raw_key --name={self.protector} --no-recovery --key={self.key_file} {sv_path}")

        self.run_ceph_cmd(f'fs subvolume snapshot create {v} {sv} {ss}')
        snap_path = f'{sv_path}/.snap/'

        #check snapshot name is same in unlocked/locked state
        self.mount_a.run_shell_payload(f'sudo chmod 777 {sv_path}')
        self.mount_a.run_shell_payload(f'ls {snap_path} | grep ^_{ss}')
        self.mount_a.run_shell_payload(f"sudo fscrypt lock --verbose {sv_path}")
        self.mount_a.run_shell_payload(f'ls {snap_path} | grep ^_{ss}')

    def test_fscrypt_clone(self):
        """ Test that an fscrypt tree can be cloned """
        v = "cephfs"
        sv = "sv1"
        ss = "ss1"
        c = "ss1c1"

        #generate tree
        self.run_ceph_cmd(f'fs subvolume create {v} {sv} --mode=777')
        src_path = self._get_sv_path(v, sv)

        self.mount_a.run_shell_payload(f"sudo fscrypt encrypt --verbose --source=raw_key --name={self.protector} --no-recovery --key={self.key_file} {src_path}")
        self.mount_a.run_shell_payload(f'sudo chmod 777 {src_path}')

        num_of_files = 10
        dirs = 3
        for i in range(num_of_files):
            self.mount_a.run_shell_payload(f'mkdir -p {src_path}/{i}')
            for j in range(dirs):
                rand_file = f'{src_path}/{i}/rand_file{j}'
                block = ''.join(random.choice(string.ascii_letters) for _ in range(1 * 1024 * 1024))
                contents = block * 16
                self.mount_a.write_file(rand_file, contents)

            self.mount_a.symlink(rand_file, f'{rand_file}-sym')

        self.run_ceph_cmd(f'fs subvolume snapshot create {v} {sv} {ss}')

        self.run_ceph_cmd(f'fs subvolume snapshot clone {v} {sv} {ss} {c}')
        self._wait_for_clone_to_complete(v, c)

        c_path = self._get_sv_path(v, c)
        dst_path = f'{c_path}'

        #compare unlocked
        self.mount_a.compare_trees(src_path, dst_path)

        #compare locked. The key is gone, so file bytes cannot be read.
        self.mount_a.run_shell_payload(f"sudo fscrypt lock --verbose {src_path}")
        self.mount_a.compare_trees(src_path, dst_path, compare_data=False)

    def test_fscrypt_clone_long_name(self):
        """ Test that an fscrypt tree with long names can be cloned """
        v = "cephfs"
        sv = "sv1"
        ss = "ss1"
        c = "ss1c1"

        #generate tree
        self.run_ceph_cmd(f'fs subvolume create {v} {sv} --mode=777')
        src_path = self._get_sv_path(v, sv)

        self.mount_a.run_shell_payload(f'mkdir -p {src_path}')

        self.mount_a.run_shell_payload(f"sudo fscrypt encrypt --verbose --source=raw_key --name={self.protector} --no-recovery --key={self.key_file} {src_path}")
        self.mount_a.run_shell_payload(f'sudo chmod 777 {src_path}')

        long_name = f'{src_path}/'
        for i in range(255):
            long_name += 'a'

        self.mount_a.write_file(long_name, 'contents')

        long_symlink = f'{src_path}/'
        for i in range(255):
            long_symlink += 's'

        self.mount_a.symlink(long_name, f'{long_symlink}')

        self.run_ceph_cmd(f'fs subvolume snapshot create {v} {sv} {ss}')

        self.run_ceph_cmd(f'fs subvolume snapshot clone {v} {sv} {ss} {c}')
        self._wait_for_clone_to_complete(v, c)

        c_path = self._get_sv_path(v, c)
        dst_path = f'{c_path}'

        #compare unlocked
        self.mount_a.compare_trees(src_path, dst_path)

        #compare locked. The key is gone, so file bytes cannot be read.
        self.mount_a.run_shell_payload(f"sudo fscrypt lock --verbose {src_path}")
        self.mount_a.compare_trees(src_path, dst_path, compare_data=False)

class TestFSCryptBackup(_FSCryptVolumeTestCase):
    def test_fscrypt_backup(self):
        """ Test that an fscrypt tree can be backed up """
        # ceph-fuse getxattr/setxattr are inode-based. One parent is the
        # dentry whose alternate_name is copied, so this tree has no hardlinks.

        v = "cephfs"
        sv = "sv1"
        sv2= "sv2"

        #create subvol and generate tree
        self.run_ceph_cmd(f'fs subvolume create {v} {sv} --mode=777')
        src_path = self._get_sv_path(v, sv)

        self.mount_a.run_shell_payload(f"sudo fscrypt encrypt --verbose --source=raw_key --name={self.protector} --no-recovery --key={self.key_file} {src_path}")
        self.mount_a.run_shell_payload(f'sudo chmod 777 {src_path}')

        long_name = f'{src_path}/'
        for i in range(255):
            long_name += 'a'

        self.mount_a.write_file(long_name, 'contents')

        num_of_files = 10
        dirs = 3
        for i in range(num_of_files):
            self.mount_a.run_shell_payload(f'mkdir -p {src_path}/{i}')
            for j in range(dirs):
                rand_file = f'{src_path}/{i}/rand_file{j}'
                block = ''.join(random.choice(string.ascii_letters) for _ in range(1 * 1024))
                contents = block * 16
                self.mount_a.write_file(rand_file, contents)

        #create destination subvol
        self.run_ceph_cmd(f'fs subvolume create {v} {sv2} --mode=777')
        dst_path = self._get_sv_path(v, sv2)

        #set various client configs and copy tree
        self.fs.set_ceph_conf('client', 'client fscrypt as', False)
        self.fs.set_ceph_conf('client', 'client alternate name visible', True)
        self.mount_a.remount()

        self.mount_a.copy_tree(src_path, dst_path)

        #reset configs and verify backup copy
        self.fs.set_ceph_conf('client', 'client fscrypt as', True)
        self.fs.set_ceph_conf('client', 'client alternate name visible', False)
        self.mount_a.remount()
        self.mount_a.run_shell_payload(f"sudo fscrypt unlock --verbose --key=/tmp/key_volume {src_path}")
        for i in range(num_of_files):
            self.mount_a.compare_trees(f"{src_path}/{i}", f"{dst_path}/{i}")

    def test_fscrypt_backup_rename(self):
        """ Test that an incremental backup and rename without key """

        v = "cephfs"
        sv = "sv1"
        sv2 = "sv2"
        self.fs.set_ceph_conf('client', 'client fscrypt as', True)

        #generate original data
        self.run_ceph_cmd(f'fs subvolume create {v} {sv} --mode=777')
        subvol_path = self._get_sv_path(v, sv)

        self.mount_a.run_shell_payload(f'mkdir -p {subvol_path}')

        self.mount_a.run_shell_payload(f"sudo fscrypt encrypt --verbose --source=raw_key --name={self.protector} --no-recovery --key=/tmp/key_volume {subvol_path}")
        self.mount_a.run_shell_payload(f'sudo chmod 777 {subvol_path}')

        src_dir = "dir1"
        src_file = "file1"
        src_path = f"{subvol_path}/{src_dir}"

        self.mount_a.run_shell_payload(f'mkdir -p {src_path}')
        self.mount_a.touch(f"{src_path}/{src_file}")

        #replicate data to another volume without key
        self.fs.set_ceph_conf('client', 'client fscrypt as', False)
        self.mount_a.remount()
        self.run_ceph_cmd(f'fs subvolume create {v} {sv2} --mode=777')
        subvol2_path = self._get_sv_path(v, sv2)

        self.mount_a.run_shell_payload(f'mkdir -p {subvol2_path}')
        self.mount_a.copy_tree(subvol_path, subvol2_path)

        #verify the initial sync
        self.fs.set_ceph_conf('client', 'client fscrypt as', True)
        self.mount_a.remount()

        self.mount_a.run_shell_payload(f"sudo fscrypt unlock --verbose --key=/tmp/key_volume {subvol_path}")
        self.mount_a.compare_trees(subvol_path, subvol2_path)

        # rename file to prep for incr backup
        file_renamed = "filea"
        self.mount_a.rename(f"{src_path}/{src_file}", f"{src_path}/{file_renamed}")

        self.fs.set_ceph_conf('client', 'client fscrypt as', False)
        self.mount_a.remount()

        #perform backup rename without key
        b64_paths_src = self.mount_a.ls(subvol_path)[0]
        b64_paths_dst = self.mount_a.ls(subvol2_path)[0]

        b64_src_path = f"{subvol_path}/{b64_paths_src}"
        b64_dst_path = f"{subvol2_path}/{b64_paths_dst}"

        b64_file_renamed = self.mount_a.ls(b64_src_path)[0]
        b64_file_orig = self.mount_a.ls(b64_dst_path)[0]
        self.mount_a.rename(f"{b64_dst_path}/{b64_file_orig}", f"{b64_dst_path}/{b64_file_renamed}")

        self.fs.set_ceph_conf('client', 'client fscrypt as', True)
        self.mount_a.remount()

        #verify final state of subvol
        self.mount_a.run_shell_payload(f"sudo fscrypt unlock --verbose --key=/tmp/key_volume {subvol_path}")
        self.mount_a.compare_trees(subvol_path, subvol2_path)


class TestFSCryptXFS(XFSTestsDev):

    def setup_xfsprogs_devs(self):
        self.install_xfsprogs = True

    def test_fscrypt_encrypt(self):
        # XXX: check_status is set to False so that we can check for command's
        # failure on our own (since this command doesn't set right error code
        # and error message in some cases) and print custom log messages
        # accordingly.
        proc = self.mount_a.client_remote.run(args=['sudo', 'env', 'DIFF_LENGTH=0',
            './check', '-g', 'encrypt'], cwd=self.xfstests_repo_path, stdout=StringIO(),
            stderr=StringIO(), timeout=900, check_status=False, omit_sudo=False,
            label='running tests for encrypt from xfstests-dev')

        if proc.returncode != 0:
            log.info('Command failed.')
        log.info(f'Command return value: {proc.returncode}')
        stdout, stderr = proc.stdout.getvalue(), proc.stderr.getvalue()
        log.info(f'Command stdout -\n{stdout}')
        log.info(f'Command stderr -\n{stderr}')

        # Currently only the 395,396,397,421,429,435,440,580,593,595 and 598
        # of the 26 test cases will be actually ran, all the others will be
        # skipped for now because of not supporting features in kernel or kceph.
        self.assertEqual(proc.returncode, 0)
        self.assertIn('Passed all 26 tests', stdout)

    def test_fscrypt_dummy_encryption_with_quick_group(self):
        self.write_local_config('test_dummy_encryption')

        # XXX: check_status is set to False so that we can check for command's
        # failure on our own (since this command doesn't set right error code
        # and error message in some cases) and print custom log messages
        # accordingly. This will take a long time and set the timeout to 3 hours.
        proc = self.mount_a.client_remote.run(args=['sudo', 'env', 'DIFF_LENGTH=0',
            './check', '-g', 'quick', '-E', './ceph.exclude'], cwd=self.xfstests_repo_path,
            stdout=StringIO(), stderr=StringIO(), timeout=10800, check_status=False,
            omit_sudo=False, label='running tests for dummy_encryption from xfstests-dev')

        if proc.returncode != 0:
            log.info('Command failed.')
        log.info(f'Command return value: {proc.returncode}')
        stdout, stderr = proc.stdout.getvalue(), proc.stderr.getvalue()
        log.info(f'Command stdout -\n{stdout}')
        log.info(f'Command stderr -\n{stderr}')

        # Currently, many test cases will be skipped due to unsupported features,
        # but still will be marked as successful.
        self.assertEqual(proc.returncode, 0)
        self.assertIn('Passed all ', stdout)
