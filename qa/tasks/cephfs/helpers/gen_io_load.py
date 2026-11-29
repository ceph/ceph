from logging import getLogger
from os.path import dirname
from textwrap import dedent
from time import sleep
import threading

from tasks.ceph_manager import RunCephCmd

from teuthology.contextutil import safe_while
from teuthology.misc import get_first_mon
from teuthology.orchestra import run


log = getLogger(__name__)


def client_mount(mount, path, *, client_id, mode=None, admin=None, **creds):
    """
    Remount client at path (fs-root-relative) with the given credentials.
    If mode and admin are set, restore the data-dir mode (mount helpers set
    1777 on the mount root).
    """
    path = path.lstrip('/')
    mount.remount(cephfs_mntpt=f'/{path}', client_id=client_id, **creds)
    if mode is not None and admin is not None:
        admin.run_shell_payload(f'chmod {mode:05o} {path}', sudo=True)


class GenIoLoad(RunCephCmd):
    '''
    Continuous IO load through a mount.

    Without statedir: Python writer thread (unit tests) writing 4096-byte
    /dev/urandom files via mount.run_shell.

    With statedir: long-lived remote bash writer (upgrade / remount suites)
    writing 4096 bytes from /dev/urandom per file, with an off-CephFS md5
    manifest and a progress counter for poll_progress / verify_data.
    Each file has its own payload, so the manifest distinguishes them.
    '''

    SCRIPT_BASENAME = 'gen_io_load.writer.sh'

    # Runs as root from within the mount. Writes until statedir/stop appears.
    # Manifest and progress live in statedir (not on CephFS).
    WRITER_SCRIPT = '#!/bin/bash\n' + dedent('''\
        set -eu

        function write_files() {
            cd "$mnt"
            mkdir -p user-bg-io

            for ((i=1; ; i++)); do
                file_=user-bg-io/f.$i
                head -c 4096 /dev/urandom > "$file_.tmp"
                mv "$file_.tmp" "$file_"
                md5sum "$file_" >> "$manifest"

                if (( i % 20 == 0 )); then
                    tail -n 20 "$manifest" | md5sum -c --quiet
                    mkdir "user-bg-io/d.$i" && rmdir "user-bg-io/d.$i"
                    ls user-bg-io > /dev/null
                    stat . > /dev/null
                fi

                echo $i > "$state/progress"
                sleep 0.5
                [ -e "$state/stop" ] && break
            done

            md5sum -c --quiet "$manifest"
            n=$(find user-bg-io -maxdepth 1 -name "f.*" ! -name "*.tmp" | wc -l)
            [ "$n" -eq "$i" ]
            echo "writer: wrote and verified $i files"
        }

        mnt=$1
        state=$2
        manifest=$state/manifest

        : > "$manifest"
        write_files
    ''')

    def __init__(self, mount, path='/', *, statedir=None, label=None,
                 initial_wait=0, writer_sleep=0,
                 writer_timeout=60*60*15, raise_on_writer_crash=True,
                 raise_method=None):
        '''
        :param path: mount-relative path for thread-mode writes (default '/').
        :param statedir: if set, use remote bash writer + md5 manifest there.
        :param label: log/error label (defaults to statedir or mount).
        '''
        self.mount = mount
        self.path = path
        self.statedir = statedir
        self.label = label if label is not None else (
            statedir if statedir is not None else str(mount))
        self._init_mon_manager()
        RunCephCmd.__init__(self, self.mon_manager)

        self.initial_wait = initial_wait
        self.writer_sleep = writer_sleep
        self.writer_timeout = writer_timeout

        self.raise_on_writer_crash = raise_on_writer_crash
        self.raise_method = raise_method

        self.stop_writer = threading.Event()
        self.should_stop = lambda: self.stop_writer.is_set()

        self.file_count = 0
        self.writer = None
        self.writer_crashed = False
        self.proc = None
        self._script_path = None
        # suite may attach the subvolume helper
        self.sv = None

    @property
    def remote(self):
        return self.mount.client_remote

    @property
    def manifest_path(self):
        assert self.statedir, 'manifest requires statedir'
        return f'{self.statedir}/manifest'

    @property
    def _remote_mode(self):
        return self.statedir is not None

    def _init_mon_manager(self):
        ctx = self.mount.ctx

        # if vstart_runner.py has invoked this code
        if 'Local' in str(type(ctx)):
            self.mon_manager = ctx.managers['ceph']
        # else teuthology has invoked this code
        else:
            from tasks.ceph_manager import CephManager
            first_mon = get_first_mon(ctx, None)
            admin_remote = tuple(ctx.cluster.only(first_mon).remotes.keys())[0]
            self.mon_manager = CephManager(admin_remote, ctx=ctx,
                                           logger=log.getChild('ceph_manager'))

    def _handle_thread_crash(self, args):
        self.writer_crashed = True
        if self.raise_on_writer_crash:
            msg = (f'writer thread running crashed. mount = {self.mount} '
                   f'path = {self.path} args.exc_type = {args.exc_type} '
                   f'args.exc_value = {args.exc_value} '
                   f'args.thread = {args.thread}')

            if self.raise_method:
                self.raise_method(msg)
            log.error(msg)
            raise RuntimeError(msg)

    def create_client_and_remount(self, client_id, data_pool_name):
        '''
        Create CephX client for client_id with MDS caps for specific path
        on which IO is to be performed. And then remount with this client.
        '''
        assert 'client.' not in client_id

        path = self.path if self.path[0] == '/' else f'/{self.path}'

        client_name = f'client.{client_id}'
        self.run_ceph_cmd(f'auth add {client_name} '
                          'mon "allow r" '
                          f'osd "allow rw pool={data_pool_name}" '
                          f'mds "allow rw path={path}"')
        keyring = self.get_ceph_cmd_stdout(f'auth get {client_name}')

        client_mount(self.mount, path, client_id=client_id,
                     client_keyring=keyring)
        return keyring

    # TODO implement self.writer_timeout
    def write_files(self):
        self.file_count = 1

        while True:
            if self.should_stop():
                break

            file_path = f'./file-{self.file_count}'
            self.mount.run_shell(
                f'dd if=/dev/urandom of={file_path} bs=4096 count=1')
            sleep(self.writer_sleep)
            self.file_count += 1

    def get_initial_num_of_files(self):
        file_count = self.mount.get_shell_stdout('find ./ -type f | wc -l')
        self.initial_file_count = int(file_count.strip())

    def start(self):
        if self._remote_mode:
            return self._start_remote()
        return self._start_thread()

    def _start_thread(self):
        threading.excepthook = self._handle_thread_crash
        self.get_initial_num_of_files()
        self.writer = threading.Thread(target=self.write_files)
        self.writer.start()

        sleep(2)
        msg = 'writer thread died as soon as they had begun'
        log.info(msg)
        assert self.writer.is_alive(), msg

        log.info(f'waiting for {self.initial_wait} seconds for the writer '
                 'thread to run in background without interruptions')
        sleep(self.initial_wait)
        assert self.writer.is_alive(), \
                'writer thread crashed unexpectedly'
        return self

    def _start_remote(self):
        remote = self.remote
        remote.run(args=['sudo', 'rm', '-rf', self.statedir])
        remote.run(args=['mkdir', '-p', self.statedir])
        # One script copy under the statedir parent (typically the testdir);
        # pkill -f matches SCRIPT_BASENAME.
        self._script_path = f'{dirname(self.statedir)}/{self.SCRIPT_BASENAME}'
        remote.write_file(self._script_path, self.WRITER_SCRIPT)
        self.proc = remote.run(
            args=['sudo', 'stdin-killer', '--timeout=60', '--',
                  'bash', self._script_path, self.mount.mountpoint,
                  self.statedir],
            wait=False, stdin=run.PIPE, label=f'writer {self.label}')
        return self

    def ensure_alive(self):
        if self._remote_mode:
            if self.proc is None:
                raise RuntimeError(f'writer for {self.label} was never started')
            if self.proc.finished:
                self.proc.wait()
                raise RuntimeError(
                    f'writer for {self.label} exited prematurely')
            return
        if self.writer is None or not self.writer.is_alive():
            raise RuntimeError(f'writer for {self.label} is not alive')

    @property
    def progress(self):
        """Files written so far (remote progress file, or thread file_count)."""
        self.ensure_alive()
        if self._remote_mode:
            out = self.remote.sh(
                f'cat {self.statedir}/progress 2>/dev/null || echo 0')
            return int(out.strip())
        return max(0, self.file_count - 1)

    def poll_progress(self, nfiles, timeout=300, sleep=5):
        """
        Poll until at least nfiles more files have been written since now.
        Does not write files itself.
        """
        start = self.progress
        target = start + nfiles
        action = (f'writer for {self.label} to write {nfiles} files '
                  f'past {start}')
        with safe_while(sleep=sleep, tries=max(1, timeout // sleep),
                        action=action) as proceed:
            while proceed():
                if self.progress >= target:
                    return self.progress

    def stop(self, timeout=900, sleep=5):
        if self._remote_mode:
            return self._stop_remote(timeout=timeout, sleep=sleep)
        return self._stop_thread()

    def _stop_thread(self):
        if self.stop_writer.is_set():
            raise RuntimeError('stop_writer flag was already set')
        if not self.writer.is_alive():
            raise RuntimeError('writer thread is dead')

        self.stop_writer.set()
        # avoids unnecessary failure in case the writer threads takes some time
        # to stop.
        msg = 'the writer threads were singalled to stop but they haven\'t yet'
        with safe_while(tries=5, sleep=2, action=msg) as proceed:
            while proceed():
                if not self.is_alive():
                    break

        self.file_count -= 1
        return self.file_count

    def _stop_remote(self, timeout=900, sleep=5):
        self.remote.run(args=['sudo', 'touch', f'{self.statedir}/stop'])
        action = f'writer for {self.label} to stop'
        with safe_while(sleep=sleep, tries=max(1, timeout // sleep),
                        action=action) as proceed:
            while proceed():
                if self.proc.finished:
                    break
        self.proc.stdin.close()
        self.proc.wait()
        return int(self.remote.sh(f'cat {self.statedir}/progress').strip())

    def kill(self):
        if self._remote_mode:
            if self.proc is not None and not self.proc.finished:
                log.info(f'killing writer for {self.label}')
                self.remote.run(
                    args=['sudo', 'pkill', '-KILL', '-f', self.SCRIPT_BASENAME],
                    check_status=False)
            return
        if self.writer is not None and self.writer.is_alive():
            self.stop_writer.set()

    def is_alive(self):
        if self._remote_mode:
            return self.proc is not None and not self.proc.finished
        return self.writer is not None and self.writer.is_alive()

    def verify_data(self):
        """
        After remount (or when the writer has stopped): checksums match the
        outside-CephFS manifest and the file count agrees. Requires statedir.
        """
        assert self._remote_mode, \
            'verify_data requires statedir / remote writer'
        manifest = self.manifest_path
        self.mount.run_shell(
            ['sudo', 'md5sum', '-c', '--quiet', manifest], timeout=1800)
        nlines = int(self.remote.sh(f'wc -l < {manifest}').strip())
        found = int(self.mount.get_shell_stdout(
            'sudo find user-bg-io -maxdepth 1 -name "f.*" ! -name "*.tmp" '
            '| wc -l'
            ).strip())
        assert found == nlines, \
            f'{self.label}: {found} files, expected {nlines} per manifest'
        return found

    def verify_num_of_files_written(self):
        file_count = self.mount.get_shell_stdout('find ./ -type f | wc -l')
        file_count = int(file_count.strip())

        # diff of zero or one is okay
        diff = file_count - self.file_count - self.initial_file_count
        if diff not in (0, 1):
            raise AssertionError(f'file_count = {file_count} self.file_count = '
                                 f'{self.file_count}')
