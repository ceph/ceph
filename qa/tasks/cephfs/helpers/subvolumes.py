'''
Helper code for operating on subvolume v3, v2 and v1.
'''
from dataclasses import dataclass, field, replace
from logging import getLogger
from textwrap import dedent
from errno import ENOENT
from functools import partial
from configparser import ConfigParser
from io import StringIO
from os.path import join, basename, dirname
from struct import pack
from typing import Dict, Optional, Tuple
from uuid import uuid4, UUID
from json import loads
from time import sleep

from tasks.cephfs.helpers.misc import (gen_subvol_name, gen_subvol_grp_name,
                                       gen_subvol_snap_name)
from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.ceph_manager import RunCephCmd


log = getLogger(__name__)


VOL_BASE_PATH = '/volumes'
DEFAULT_GRP_NAME = '_nogroup'
META_FILE_NAME = '.meta'
SNAP_BASE_DIR = '.snap'
# v3 incarnation layout (see SubvolV3Helper / V3IncarHelper)
INCAR_BASE_DIR = 'roots'
MNT_DIR = 'mnt'
RETAINED_DIR = '.retained'
# as mgr/volumes VolSpec.DEFAULT_POOL_NS_PFX; SubvolumeBase.namespace is
# f'{pfx}_{group}_{name}' (so '_nogroup' yields 'fsvolumens__nogroup_...').
POOL_NS_PFX = 'fsvolumens_'
EARMARK_XATTR = 'user.ceph.subvolume.earmark'


def gen_uuid():
    return str(uuid4())


def _acl_perm(text):
    bits = 0
    for ch in text:
        if ch == 'r':
            bits |= 4
        elif ch == 'w':
            bits |= 2
        elif ch == 'x':
            bits |= 1
        else:
            assert ch == '-', f'acl perm {text!r}'
    return bits


def _acl_named_users(acl):
    """
    Named-user entries of a setfacl -m spec, split into access and default.
    Each list is (uid, perm bits).
    """
    access, default = [], []
    for ent in acl.split(','):
        if not ent:
            continue
        parts = ent.split(':')
        is_default = parts[0] == 'd'
        if is_default:
            parts = parts[1:]
        assert len(parts) == 3 and parts[0] in ('u', 'user') and parts[1], ent
        users = default if is_default else access
        users.append((int(parts[1]), _acl_perm(parts[2])))
    return access, default


def _posix_acl_xattr(mode, users):
    """
    system.posix_acl_* value as getfattr -e hex prints it, for a directory
    of the given mode plus named-user entries. The mask is the union of the
    group class and those entries, which is what setfacl stores.
    """
    user_obj = (mode >> 6) & 7
    group_obj = (mode >> 3) & 7
    other = mode & 7
    mask = group_obj
    for _, perm in users:
        mask |= perm
    entries = [(0x01, user_obj, 0xffffffff)]
    for uid, perm in sorted(users):
        entries.append((0x02, perm, uid))
    entries.append((0x04, group_obj, 0xffffffff))
    entries.append((0x10, mask, 0xffffffff))
    entries.append((0x20, other, 0xffffffff))
    buf = pack('<I', 2)
    for tag, perm, eid in entries:
        buf += pack('<HHI', tag, perm, eid)
    return '0x' + buf.hex()


def verify_uuid(uuid):
    assert type(uuid) is str, \
        f'uuid = {uuid} type(uuid) = {type(uuid)}'

    try:
        UUID(uuid, version=4)
    except:
        # just being explicit about exception being raised here
        raise


class SubvolAutoUpgrade(CephFSTestCase):
    '''
    Helpers for testing subvol auto-upgrades.
    '''

    CLIENTS_REQUIRED = 2

    def setUp(self):
        super().setUp()

        # mount through which tests will create, auto-upgrade and run sanity
        # tests for subvol.
        self.admin_mount = self.mount_a
        # mount through which tests will mimic subvol users by constantly
        # writing files to the subvol
        self.user_mount = self.mount_b

        # removing these default names to avoid confusion reader and potential
        # mixup which can be fatal for test code.
        del self.mount_a, self.mount_b

    def tearDown(self):
        self.show_cephfs_dir_tree()
        # writer is still running only if test failed before stopping it.
        if hasattr(self, 'writer') and self.writer.is_alive():
            self.writer.kill()

        super().tearDown()

    def show_cephfs_dir_tree(self):
        '''
        Incase of test failure, log dir tree for mount since it will help
        understand failure.
        '''
        failed = False
        if hasattr(self, '_outcome') and hasattr(self._outcome, 'result'):
            result = self._outcome.result
            for test, _ in result.errors + result.failures:
                if test == self:
                    failed = True
                    break
            else:
                failed = False

        if failed:
            self.user_mount.run_shell('tree -d ./')
            self.user_mount.run_shell('tree -L 2 ./')

    def raise_method(self, msg):
        '''
        Pass this method to GenIOLoad instance to cause tests too to fail when
        writer threads fail.
        '''
        log.error(msg)
        raise RuntimeError(msg)

    def wait_till_trash_is_empty(self, timeout=60):
        self.admin_mount.wait_for_dir_empty('volumes/_deleting', timeout)

    def make_pending_clone(self, clone, src=None, snap_name=None,
                           track_id=None):
        '''
        Turn hand-made pre-v3 subvol "clone" into a clone in pending state,
        the way pre-v3 MGR leaves it after "subvolume snapshot clone". Source
        is snap "snap_name" of "src", a fake one if "src" is None.

        When "track_id" is passed, also track the clone in the clone index and
        in the meta file of "src", so that the cloner picks it up.
        '''
        m = self.admin_mount

        mnt_path = clone.gen_mnt_path()
        if not mnt_path.startswith('/'):
            mnt_path = '/' + mnt_path
        meta = dedent(f'''\
            [GLOBAL]
            version = {clone.version}
            type = clone
            path = {mnt_path}
            state = pending

            [source]
            ''')
        if src:
            meta += f'volume = {src.volname}\n'
            if src.grp_name:
                meta += f'group = {src.grp_name}\n'
            meta += f'subvolume = {src.name}\nsnapshot = {snap_name}\n'
        else:
            meta += 'volume = fake\nsubvolume = fake\nsnapshot = fake\n'
        m.write_file(clone.gen_meta_path().lstrip('/'), meta, sudo=True)

        if not track_id:
            return

        index_path = 'volumes/_index/clone'
        m.run_shell(f'mkdir -p {index_path}', sudo=True)
        m.run_shell(f'ln -s {clone.gen_base_path()} {index_path}/{track_id}',
                    sudo=True)

        src_meta_path = src.gen_meta_path().lstrip('/')
        # add to "clone snaps" section, if present, instead of adding a
        # duplicate one, just as volumes plugin's MetadataManager does.
        src_meta = ConfigParser()
        src_meta.read_string(m.read_file(src_meta_path, sudo=True))
        if not src_meta.has_section('clone snaps'):
            src_meta.add_section('clone snaps')
        src_meta.set('clone snaps', track_id, snap_name)
        buf = StringIO()
        src_meta.write(buf)
        m.write_file(src_meta_path, buf.getvalue(), sudo=True)

    def cancel_untracked_clone(self, clone):
        '''
        Mark pending clone "clone" made by make_pending_clone() without
        "track_id" as canceled, the way MGR does, so that it can be removed.
        "clone cancel" can't do it since the clone isn't tracked.
        '''
        m = self.admin_mount
        meta_path = clone.gen_meta_path().lstrip('/')
        meta = m.read_file(meta_path, sudo=True)
        self.assertIn('state = pending\n', meta)
        meta = meta.replace('state = pending\n', 'state = canceled\n')
        m.write_file(meta_path, meta, sudo=True)

    def assert_not_upgraded(self, sv):
        '''
        Assert that pre-v3 subvol "sv" hasn't been auto-upgraded.
        '''
        m = self.admin_mount
        base_path = sv.gen_base_path().lstrip('/')

        m.run_shell(f'stat {sv.gen_mnt_path().lstrip("/")}', sudo=True)
        m.negtestcmd(args=f'stat {base_path}/roots', retval=1,
                     errmsgs='no such file or directory')
        meta = m.read_file(sv.gen_meta_path().lstrip('/'), sudo=True)
        self.assertIn(f'version = {sv.version}\n', meta)

    def wait_for_clone(self, clone, timeout=120):
        '''
        Wait till clone "clone" completes.
        '''
        for _ in range(timeout):
            state = clone.clone_status()['status']['state']
            if state == 'complete':
                return
            self.assertIn(state, ('pending', 'in-progress'),
                          f'{clone}: unexpected clone state "{state}"')
            sleep(1)
        self.fail(f'{clone}: clone did not complete in {timeout} seconds')


class SubvolOpsHelper(RunCephCmd):
    '''
    Helper methods for running 'ceph fs subvolume' commands.
    '''

    def __init__(self, mon_manager):
        super().__init__(mon_manager)


    # ----- helpers for subvol ops -----


    def create(self, volname, subvol_name, grp_name=None, opts=''):
        cmd = f'fs subvolume create {volname} {subvol_name}'
        if grp_name:
            cmd += f' --group-name {grp_name}'
        if opts:
            cmd += f' {opts}'

        return self.run_ceph_cmd(cmd)

    def rm(self, volname, subvol_name, grp_name=None, opts=''):
        cmd = f'fs subvolume rm {volname} {subvol_name}'
        if grp_name:
            cmd += f' --group-name {grp_name}'
        if opts:
            cmd += f' {opts}'

        return self.run_ceph_cmd(cmd)

    def getpath(self, volname, subvol_name, grp_name=None):
        cmd = f'fs subvolume getpath {volname} {subvol_name}'
        if grp_name:
            cmd += f' --group-name {grp_name}'

        return self.get_ceph_cmd_stdout(cmd).strip()

    def try_getpath(self, volname, subvol_name, grp_name=None):
        """
        Like getpath, but returns (exitstatus, path_or_empty) without raising.
        """
        from io import StringIO
        cmd = f'fs subvolume getpath {volname} {subvol_name}'
        if grp_name:
            cmd += f' --group-name {grp_name}'
        p = self.run_ceph_cmd(args=cmd, check_status=False, stdout=StringIO())
        return p.exitstatus, p.stdout.getvalue().strip()

    def info(self, volname, subvol_name, grp_name=None):
        cmd = f'fs subvolume info {volname} {subvol_name}'
        if grp_name:
            cmd += f' --group-name {grp_name}'
        return loads(self.get_ceph_cmd_stdout(cmd))

    def exists(self, volname, subvol_name, grp_name=None):
        cmd = f'fs subvolume info {volname} {subvol_name}'
        if grp_name:
            cmd += f' --group-name {grp_name}'
        return self.get_ceph_cmd_result(args=cmd, check_status=False) == 0

    def ls(self, volname, grp_name=None):
        cmd = f'fs subvolume ls {volname}'
        if grp_name:
            cmd += f' --group-name {grp_name}'

        return loads(self.get_ceph_cmd_stdout(cmd))

    def metadata_ls(self, volname, subvol_name, grp_name=None):
        cmd = f'fs subvolume metadata ls {volname} {subvol_name}'
        if grp_name:
            cmd += f' --group-name {grp_name}'
        return loads(self.get_ceph_cmd_stdout(cmd))

    def metadata_set(self, volname, subvol_name, key, value, grp_name=None):
        cmd = (f'fs subvolume metadata set {volname} {subvol_name} '
               f'{key} {value}')
        if grp_name:
            cmd += f' --group-name {grp_name}'
        return self.run_ceph_cmd(cmd)

    def auth(self, volname, subvol_name, client_id, grp_name=None,
             access_level=None):
        cmd = f'fs subvolume authorize {volname} {subvol_name} {client_id}'
        if grp_name:
            cmd += f' --group-name {grp_name}'
        if access_level:
            cmd += f' --access_level {access_level}'

        self.run_ceph_cmd(cmd)

    def authorized_list(self, volname, subvol_name, grp_name=None):
        cmd = f'fs subvolume authorized_list {volname} {subvol_name}'
        if grp_name:
            cmd += f' --group-name {grp_name}'
        return loads(self.get_ceph_cmd_stdout(cmd))

    def deauthorize(self, volname, subvol_name, client_id, grp_name=None):
        cmd = (f'fs subvolume deauthorize {volname} {subvol_name} '
               f'{client_id}')
        if grp_name:
            cmd += f' --group-name {grp_name}'
        return self.run_ceph_cmd(cmd)

    def evict(self, volname, subvol_name, client_id, grp_name=None):
        cmd = f'fs subvolume evict {volname} {subvol_name} {client_id}'
        if grp_name:
            cmd += f' --group-name {grp_name}'
        return self.run_ceph_cmd(cmd)

    def auth_get(self, client_id):
        if not client_id.startswith('client.'):
            client_id = f'client.{client_id}'
        return self.get_ceph_cmd_stdout(f'auth get {client_id}')

    def auth_rotate_aes(self, client_id):
        """
        Kernel clients on older releases may not support newer key types.
        """
        if not client_id.startswith('client.'):
            client_id = f'client.{client_id}'
        try:
            self.run_ceph_cmd(f'auth rotate {client_id} --key-type=aes')
        except Exception:
            # rotate is best-effort (same as the kclient / volumes_upgrade
            # tasks)
            pass


    # ----- helpers for subvol snap ops -----


    def snap_create(self, volname, subvol_name, snap_name=None, grp_name=None):
        snap_name = snap_name if snap_name else gen_subvol_snap_name()
        cmd = (f'fs subvolume snapshot create {volname} {subvol_name} '
               f'{snap_name}')
        if grp_name:
            cmd += f' --group-name {grp_name}'

        self.run_ceph_cmd(cmd)
        return snap_name

    def snap_rm(self, volname, subvol_name, snap_name, grp_name=None):
        cmd = f'fs subvolume snapshot rm {volname} {subvol_name} {snap_name}'
        if grp_name:
            cmd += f' --group-name {grp_name}'

        return self.run_ceph_cmd(cmd)

    def snap_getpath(self, volname, subvol_name, snap_name, grp_name=None):
        cmd = (f'fs subvolume snapshot getpath {volname} {subvol_name} '
               f'{snap_name}')
        if grp_name:
            cmd += f' --group-name {grp_name}'

        return self.get_ceph_cmd_stdout(cmd).strip()

    def snap_ls(self, volname, subvol_name, grp_name=None):
        cmd = f'fs subvolume snapshot ls {volname} {subvol_name}'
        if grp_name:
            cmd += f' --group-name {grp_name}'

        return loads(self.get_ceph_cmd_stdout(cmd))

    def snap_info(self, volname, subvol_name, snap_name, grp_name=None):
        cmd = (f'fs subvolume snapshot info {volname} {subvol_name} '
               f'{snap_name}')
        if grp_name:
            cmd += f' --group-name {grp_name}'
        return loads(self.get_ceph_cmd_stdout(cmd))

    def snap_metadata_ls(self, volname, subvol_name, snap_name, grp_name=None):
        cmd = (f'fs subvolume snapshot metadata ls {volname} {subvol_name} '
               f'{snap_name}')
        if grp_name:
            cmd += f' --group-name {grp_name}'
        return loads(self.get_ceph_cmd_stdout(cmd))

    def snap_metadata_set(self, volname, subvol_name, snap_name, key, value,
                          grp_name=None):
        cmd = (f'fs subvolume snapshot metadata set {volname} {subvol_name} '
               f'{snap_name} {key} {value}')
        if grp_name:
            cmd += f' --group-name {grp_name}'
        return self.run_ceph_cmd(cmd)

    def snap_clone(self, volname, subvol_name, snap_name, target_name,
                   grp_name=None, target_grp_name=None):
        cmd = (f'fs subvolume snapshot clone {volname} {subvol_name} '
               f'{snap_name} {target_name}')
        if grp_name:
            cmd += f' --group-name {grp_name}'
        if target_grp_name:
            cmd += f' --target_group_name {target_grp_name}'
        return self.run_ceph_cmd(cmd)

    def clone_status(self, volname, clone_name, grp_name=None):
        cmd = f'fs clone status {volname} {clone_name}'
        if grp_name:
            cmd += f' --group-name {grp_name}'
        return loads(self.get_ceph_cmd_stdout(cmd))

    def group_create(self, volname, group, opts=''):
        cmd = f'fs subvolumegroup create {volname} {group}'
        if opts:
            cmd += f' {opts}'
        return self.run_ceph_cmd(cmd)

    def group_info(self, volname, group):
        return loads(self.get_ceph_cmd_stdout(
            f'fs subvolumegroup info {volname} {group}'))


@dataclass(frozen=True)
class SubvolAttrsSpec:
    """Create-option and hand-set data-dir attributes for a subvolume."""

    mode: Optional[int] = None
    size: Optional[int] = None
    uid: Optional[int] = None
    gid: Optional[int] = None
    pass_uid_gid: bool = False

    isolate_ns: bool = False
    pool: Optional[str] = None
    pool_layout: Optional[str] = None

    earmark: Optional[str] = None
    metadata: Optional[Dict[str, str]] = None

    user_xattr: Optional[Tuple[str, str]] = None
    max_files: Optional[int] = None
    acl: Optional[str] = None

    group_attrs: bool = False


@dataclass(frozen=True)
class SubvolSpec:
    """One subvolume/clone/purge recipe; attrs are held by the helper."""

    name: str
    version: int
    role: str
    group_name: Optional[str] = None
    attrs: SubvolAttrsSpec = field(default_factory=SubvolAttrsSpec)
    nsnaps: int = 0
    # For role=clone: source subvolume name and snapshot to clone from.
    clone_src_subvol: Optional[str] = None
    clone_src_subvol_snap: Optional[str] = None


class SubvolBase(SubvolOpsHelper):
    '''
    Base class for v3, v2 and v1 subvol helper classes.
    '''


    # ----- init and related methods -----


    def __init__(self, mon_manager=None, mount=None, volname=None, name=None,
                 uuid=None, grp_name=None, snap_names=None, retained=False,
                 attrs=None):
        '''
        :param grp_name: should be None or True.
                            * True implies set self.grp_name to generated name
                            * None/False implies set self.grp_name to
                              no/default group
        :param uuid: should be str, None, or True.
                          * str implies set self.uuid to passed str,
                          * True implies set self.uuid to generated uuid
                          * None/False implies set self.uuid to None
        '''
        self.mon_manager = mon_manager
        self.mount = mount
        super().__init__(self.mon_manager)

        self.volname = volname
        self.grp_name = gen_subvol_grp_name() if grp_name is True else grp_name
        self.name = name if name else gen_subvol_name()

        self.uuid = uuid
        if self.uuid is True:
            self.uuid = gen_uuid()
        elif self.uuid in (None, False):
            self.uuid = None
        elif type(self.uuid) is str:
            self.uuid = uuid
        else:
            assert False

        self.snap_names = list(snap_names) if snap_names else []
        self.retained = retained

        # Create options and hand-set data-dir attrs. namespace is filled
        # after create (e.g. resolve_pool) and is not part of the spec.
        self.attrs = attrs if attrs is not None else SubvolAttrsSpec()
        self.namespace = None
        # Baseline from `fs subvolume info` (e.g. before auto-upgrade).
        self.recorded_info = None

        # NOTE subclasses should call these methods at end of their __init__()
        # self._reset_paths()
        # self._verify_attrs()
        return

    def __str__(self):
        return f'{self.grp_name or "_nogroup"}/{self.name}'

    def _verify_attrs(self):
        assert type(self.volname) is str, \
            f'self.volname = {self.volname}'
        assert type(self.grp_name) in (type(None), str), \
            f'self.grp_name = {self.grp_name}'
        assert type(self.name) is str, \
            f'self.name = {self.name}'

    def _reset_paths(self):
        self._base_path = None
        self._meta_path = None

    def update_attrs(self, **kwargs):
        self.attrs = replace(self.attrs, **kwargs)

    def _uid(self):
        return 0 if self.attrs.uid is None else self.attrs.uid

    def _gid(self):
        return 0 if self.attrs.gid is None else self.attrs.gid


    # ----- subvol basics -----


    @property
    def version(self):
        raise NotImplementedError('should\'ve been overridden')

    def gen_base_path(self):
        grp = self.grp_name if self.grp_name else DEFAULT_GRP_NAME
        return join(VOL_BASE_PATH, grp, self.name)

    def gen_pool_namespace(self):
        """RADOS namespace as mgr/volumes names it (SubvolumeBase.namespace)."""
        grp = self.grp_name if self.grp_name else DEFAULT_GRP_NAME
        return f'{POOL_NS_PFX}_{grp}_{self.name}'

    def build_create_opts(self, *, default_mode=True):
        """
        CLI flags derived from create-option attrs. Unittest callers that
        pass no attrs and default_mode=True still get --mode=777.
        """
        a = self.attrs
        parts = []
        if a.size is not None:
            parts.append(f'--size {a.size}')
        if a.pass_uid_gid:
            parts.append(f'--uid {self._uid()} --gid {self._gid()}')
        if a.mode is not None:
            parts.append(f'--mode {a.mode:o}')
        elif default_mode:
            parts.append('--mode=777')
        if a.isolate_ns:
            parts.append('--namespace-isolated')
        if a.earmark is not None:
            parts.append(f'--earmark {a.earmark}')
        if a.pool_layout is not None:
            parts.append(f'--pool_layout {a.pool_layout}')
        return (' ' + ' '.join(parts)) if parts else ''

    def expected_info(self):
        """
        `fs subvolume info` fields implied by create-option attrs.
        Callers merge recorded_info / features as needed.
        """
        a = self.attrs
        expected = dict(uid=self._uid(), gid=self._gid(),
                        mode=a.mode if a.mode is not None else 0o755)
        if a.pool is not None:
            expected['data_pool'] = a.pool
        if a.isolate_ns or self.namespace:
            expected['pool_namespace'] = self.namespace
        if a.size is not None:
            expected['bytes_quota'] = a.size
        if a.earmark is not None:
            expected['earmark'] = a.earmark
        return expected

    def expected_fs_attrs(self):
        """
        Data-dir owner/mode/layout/quota/xattrs as getfattr and stat report
        them. Earmark and POSIX ACLs are included, as hex xattr values.
        """
        a = self.attrs
        mode = a.mode if a.mode is not None else 0o755
        expected = {
            'uid': str(self._uid()),
            'gid': str(self._gid()),
            'mode': f'{mode:o}',
        }
        if a.pool is not None:
            expected['ceph.dir.layout.pool'] = a.pool
        if a.isolate_ns or self.namespace:
            expected['ceph.dir.layout.pool_namespace'] = self.namespace
        if a.size is not None:
            expected['ceph.quota.max_bytes'] = str(a.size)
        if a.max_files is not None:
            expected['ceph.quota.max_files'] = str(a.max_files)
        if a.user_xattr is not None:
            name, val = a.user_xattr
            expected[name] = '0x' + val.encode().hex()
        if a.earmark is not None:
            expected[EARMARK_XATTR] = '0x' + a.earmark.encode().hex()
        if a.acl:
            access, default = _acl_named_users(a.acl)
            if access:
                expected['system.posix_acl_access'] = _posix_acl_xattr(
                    mode, access)
            if default:
                expected['system.posix_acl_default'] = _posix_acl_xattr(
                    mode, default)
        return expected


    # ----- helpers for subvol ops -----


    def create(self, opts='', default_mode=True):
        # Prefer create-option attrs when the caller did not pass opts.
        # Explicit opts keep the historical unittest path (append --mode=777).
        if opts:
            if default_mode and 'mode' not in opts:
                opts = opts + ' --mode=777'
        else:
            opts = self.build_create_opts(default_mode=default_mode)

        ret = super().create(self.volname, self.name, self.grp_name, opts)
        if self.attrs.metadata:
            for k, v in self.attrs.metadata.items():
                self.metadata_set(k, v)
        return ret

    def rm(self, opts=''):
        return super().rm(self.volname, self.name, self.grp_name, opts)

    def getpath(self):
        return super().getpath(self.volname, self.name, self.grp_name).\
                strip()

    def try_getpath(self):
        return super().try_getpath(self.volname, self.name, self.grp_name)

    def info(self):
        return super().info(self.volname, self.name, self.grp_name)

    def record_info(self):
        """Snapshot current `fs subvolume info` into self.recorded_info."""
        self.recorded_info = self.info()

    def exists(self):
        return super().exists(self.volname, self.name, self.grp_name)

    def ls(self):
        return super().ls(self.volname, self.grp_name)

    def metadata_ls(self):
        return super().metadata_ls(self.volname, self.name, self.grp_name)

    def metadata_set(self, key, value):
        return super().metadata_set(self.volname, self.name, key, value,
                                    self.grp_name)

    def auth(self, client_id, access_level=None):
        return super().auth(self.volname, self.name, client_id, self.grp_name,
                            access_level=access_level)

    def authorized_list(self):
        return super().authorized_list(self.volname, self.name, self.grp_name)

    def deauthorize(self, client_id):
        return super().deauthorize(self.volname, self.name, client_id,
                                   self.grp_name)

    def evict(self, client_id):
        return super().evict(self.volname, self.name, client_id, self.grp_name)

    def authorize(self, client_id, access_level='rw', rotate_aes=True):
        """
        Authorize client_id for this subvolume and return its keyring.
        """
        assert 'client.' not in client_id
        self.auth(client_id, access_level=access_level)
        if rotate_aes:
            self.auth_rotate_aes(client_id)
        return self.auth_get(client_id)

    def set_uuid_from_path(self, path=None):
        """
        Update self.uuid from a getpath-style path (.../<uuid> or
        .../roots/<uuid>/mnt).
        """
        path = path if path is not None else self.getpath()
        path = path.rstrip('/')
        if path.endswith('/' + MNT_DIR):
            # v3: /volumes/.../roots/<uuid>/mnt
            self.uuid = basename(dirname(path))
        else:
            self.uuid = basename(path)
        verify_uuid(self.uuid)
        self._reset_paths()
        return self.uuid

    @property
    def rel_data_path(self):
        """Data directory relative to the file system root."""
        path = getattr(self, 'data_path', None)
        if not path:
            return path
        return path.lstrip('/')

    def set_uuid_from_data_path(self, data_path):
        """Set uuid from a relative/absolute pre-v3 data path (.../<uuid>)."""
        self.uuid = data_path.rstrip('/').rsplit('/', 1)[1]
        verify_uuid(self.uuid)
        self._reset_paths()
        return self.uuid


    # ----- helpers for subvol snap ops -----


    def snap_create(self, snap_name=None):
        snap_name = super().snap_create(self.volname, self.name, snap_name,
                                        self.grp_name)
        return snap_name

    def snap_rm(self, snap_name):
        super().snap_rm(self.volname, self.name, snap_name, self.grp_name)

    def snap_getpath(self, snap_name):
        return super().snap_getpath(self.volname, self.name, snap_name,
                                    self.grp_name).strip()

    def snap_ls(self):
        return super().snap_ls(self.volname, self.name, self.grp_name)

    def snap_info(self, snap_name):
        return super().snap_info(self.volname, self.name, snap_name,
                                 self.grp_name)

    def snap_metadata_ls(self, snap_name):
        return super().snap_metadata_ls(self.volname, self.name, snap_name,
                                        self.grp_name)

    def snap_metadata_set(self, snap_name, key, value):
        return super().snap_metadata_set(self.volname, self.name, snap_name,
                                         key, value, self.grp_name)

    def snap_clone(self, snap_name, target_name, target_grp_name=None):
        return super().snap_clone(self.volname, self.name, snap_name,
                                  target_name, self.grp_name, target_grp_name)

    def clone_status(self):
        return super().clone_status(self.volname, self.name, self.grp_name)

    def group_create(self, group, opts=''):
        return super().group_create(self.volname, group, opts)

    def group_info(self, group):
        return super().group_info(self.volname, group)


    # ----- helpers for operating on subvol/subvol mnt path -----


    def write_files(self, path=None, data='00000', num=1, ifx=''):
        if path:
            if self.gen_mnt_path() not in path:
                path = path[1:] if path[0] == '/' else path
                path = join('/', self.gen_mnt_path(), path)
        else:
            path = './' + self.gen_mnt_path()

        for i in range(num):
            file_name = f'file-{ifx}-{i}' if ifx else f'file-{i}'
            file_path = join(path, file_name)
            self.mount.write_file(file_path, data, sudo=True)


    # ----- helpers for custom create -----


    def apply_create_options(self, options=''):
        """
        Apply size / namespace xattrs for fabricated subvols. Prefer instance
        create-option attrs; fall back to parsing a legacy options string.
        """
        xattrs = {}

        size = self.attrs.size
        namespace_isolated = self.attrs.isolate_ns
        if options:
            assert type(options) is str
            opts = options.split()
            updates = {}
            if '--size' in opts:
                size = int(opts[opts.index('--size') + 1])
                updates['size'] = size
            if '--namespace-isolated' in opts:
                namespace_isolated = True
                updates['isolate_ns'] = True
            if updates:
                self.update_attrs(**updates)

        if size is not None:
            xattrs['ceph.quota.max_bytes'] = str(size)
        if namespace_isolated:
            ns = self.namespace or self.gen_pool_namespace()
            xattrs['ceph.dir.layout.pool_namespace'] = ns
            if not self.namespace:
                self.namespace = ns

        for k, v in xattrs.items():
            self.mount.run_shell(
                f'setfattr -n {k} -v {v} ./{self.gen_mnt_path()}')


    # ----- helpers for sanity testing ------


    # XXX: do _NOT_ open subvol via volumes plugin commands.
    #
    # this is duplication to prevent accidental subvol opening as it will
    # trigger auto-upgrade for the subvol before it's desired.
    def verify_custom_made_subvol(self):
        ls_stdout = self.ls()
        assert self.name in str(ls_stdout), \
            f'snap_name = {self.name} ls_stdout = {ls_stdout}'

    # XXX: do _NOT_ open subvol via volumes plugin commands.
    #
    # this is duplication to prevent accidental subvol opening as it will
    # trigger auto-upgrade for the subvol before it's desired.
    def verify_custom_made_snap(self, snap_name):
        snap_path = self.gen_snap_path(snap_name)
        self.mount.run_shell(f'stat {snap_path[1:]}')

    def verify_subvol_ls_cmd(self):
        ls_stdout = self.ls()
        assert self.name in str(ls_stdout), \
            f'snap_name = {self.name} ls_stdout = {ls_stdout}'

    def verify_subvol_getpath_cmd(self):
        if self.retained:
            self.negtest_ceph_cmd(f'fs subvolume getpath {self.volname} '
                                  f'{self.name}', retval=ENOENT)
            return

        sv_path = self.getpath()
        assert sv_path == self.gen_mnt_path(), \
            f'sv_path = {sv_path} self.gen_mnt_path() = {self.gen_mnt_path()}'

    def verify_snap_ls_cmd(self, snap_name):
        ls_stdout = self.snap_ls()
        assert snap_name in str(ls_stdout), \
            f'snap_name = {snap_name} ls_stdout = {ls_stdout}'

    def verify_snap_getpath_cmd(self, snap_name):
        exp_snap_path = self.gen_snap_path(snap_name)
        reported_snap_path = self.snap_getpath(snap_name)

        assert reported_snap_path == exp_snap_path, \
            (f'reported_snap_path = {reported_snap_path} '
             f'exp_snap_path = {exp_snap_path}')


class V1V2Base(SubvolBase):
    '''
    Base class for SubvolV1 and SubvolV2.
    '''

    def __init__(self, mon_manager=None, mount=None, volname=None, name=None,
                 uuid=None, grp_name=None, snap_names=None, retained=False,
                 attrs=None):
        super().__init__(mon_manager=mon_manager, mount=mount, volname=volname,
                         name=name, uuid=uuid, grp_name=grp_name,
                         snap_names=snap_names, retained=retained, attrs=attrs)

        # SubvolBase already resolves uuid=True -> str; only invent one when
        # still unset (do not overwrite the resolved value with the raw arg).
        if not self.uuid:
            self.uuid = gen_uuid()

        self._reset_paths()
        self._verify_attrs()

    def _reset_paths(self):
        super()._reset_paths()

        self._uuid_path = None
        self._snap_base_path = None

    def _verify_attrs(self):
        super()._verify_attrs()

        assert type(self.uuid) in (str, bool, type(None)), \
            f'self.uuid = {self.uuid}'


    # ----- subvol basics -----


    @property
    def version(self):
        raise NotImplementedError('derived class should override this method')


    # ----- v1/v2 helpers -----


    def gen_uuid_path(self):
        if not self._uuid_path:
            self._uuid_path = join(self.gen_base_path(), self.uuid)
        return self._uuid_path

    def gen_meta_path(self):
        if not self._meta_path:
            self._meta_path = join(self.gen_base_path(), META_FILE_NAME)
        return self._meta_path

    def gen_snap_base_path(self):
        raise NotImplementedError('derived class should override this method')

    def gen_snap_path(self, snap_name):
        return join(self.gen_snap_base_path(), snap_name)

    def gen_meta_file_content(self, metadata=None, state='complete'):
        """
        Contents of a pre-v3 .meta file. GLOBAL.path is the absolute mnt path.
        """
        mnt_path = self.gen_mnt_path()
        if not mnt_path.startswith('/'):
            mnt_path = '/' + mnt_path
        if metadata is None:
            metadata = self.attrs.metadata
        text = dedent(f'''\
            [GLOBAL]
            version = {self.version}
            type = subvolume
            path = {mnt_path}
            state = {state}
            ''')

        if metadata:
            text += '\n[USER_METADATA]\n'
            text += ''.join(f'{k} = {v}\n' for k, v in metadata.items())
        return text

    def gen_pre_v3_snap_path(self, snap_name, upgraded=False):
        """
        Path of a pre-v3 snapshot (v1 under the data dir; v2 data under
        .snap/<snap>/<uuid>). upgraded only applies to v1 after auto-upgrade.
        """
        raise NotImplementedError('derived class should override this method')

    def pre_v3_snap_path(self, snap_name):
        """Pre-v3 snapshot path relative to the file system root."""
        if not self.uuid and self.rel_data_path:
            self.uuid = self.rel_data_path.rsplit('/', 1)[1]
        return self.gen_pre_v3_snap_path(snap_name, upgraded=False).lstrip('/')

    def verify_pre_v3_snap_getpath(self, snap_name):
        """
        `fs subvolume snapshot getpath` of a snapshot on a v1/v2 subvolume
        is the pre-v3 snapshot path.
        """
        reported = self.snap_getpath(snap_name)
        expected = '/' + self.pre_v3_snap_path(snap_name)
        assert reported == expected, (
            f'{self}: snapshot {snap_name} getpath returned {reported}, '
            f'expected {expected}')
        return reported


    # ----- create stuff without create command ------


    def custom_create(self):
        raise NotImplementedError('derived class should override this method')

    def custom_create_snap(self):
        raise NotImplementedError('derived class should override this method')

    def custom_subvol_auth(self, client_id, data_pool_name, namespace=None,
                           rotate_aes=True):
        """
        Caps matching `fs subvolume authorize` on a pre-v3 subvolume.
        """
        assert 'client.' not in client_id

        subvol_mnt_path = self.gen_mnt_path()
        if subvol_mnt_path[0] != '/':
            subvol_mnt_path = '/' + subvol_mnt_path

        ns = f' namespace={namespace}' if namespace else ''
        client_name = f'client.{client_id}'
        self.run_ceph_cmd(
            f'auth get-or-create {client_name} mon "allow r" '
            f'mds "allow rw path={subvol_mnt_path}" '
            f'osd "allow rw pool={data_pool_name}{ns}"')
        if rotate_aes:
            self.auth_rotate_aes(client_id)
        return self.auth_get(client_id)


class SubvolV1Helper(V1V2Base):
    '''
    Helper class for v1 subvolumes.
    '''


    # ----- subvol basics -----


    @property
    def version(self):
        return 1

    def gen_mnt_path(self):
        return join(self.gen_base_path(), self.uuid)

    def gen_snap_base_path(self):
        if not self._snap_base_path:
            self._snap_base_path = join(self.gen_uuid_path(), SNAP_BASE_DIR)
        return self._snap_base_path

    def gen_pre_v3_snap_path(self, snap_name, upgraded=False):
        if upgraded:
            return join(self.gen_base_path(), INCAR_BASE_DIR, self.uuid,
                        MNT_DIR, SNAP_BASE_DIR, snap_name)
        return join(self.gen_base_path(), self.uuid, SNAP_BASE_DIR, snap_name)


    # ----- override subvol op methods ------


    def create(self, opts='', default_mode=True):
        super().create(opts, default_mode=default_mode)

    def rm(self, opts=''):
        super().rm(opts)

    def snap_create(self, snap_name=None):
        super().snap_create(snap_name)
        self.snap_names.append(snap_name)
        return snap_name

    def snap_rm(self, snap_name):
        super().snap_rm(snap_name)
        self.snap_names.remove(snap_name)


    # ----- create stuff without create command ------


    def custom_create(self, create_options='', *, pool=None, uid=None, gid=None,
                      mode=None, earmark=None, metadata=None,
                      populate_files=True):
        '''
        For testing subvol auto-upgrade, create a v1 subvol without using
        'subvolume create' (same layout as SubvolumeV1.create), via the
        admin mount, one command at a time.

        Keyword args override create-option attrs when not None; attrs are
        used otherwise (and updated from create_options when that is given).
        '''
        self.uuid = gen_uuid()
        self._reset_paths()

        if create_options:
            opts = create_options.split()
            updates = {}
            if '--size' in opts:
                updates['size'] = int(opts[opts.index('--size') + 1])
            if '--namespace-isolated' in opts:
                updates['isolate_ns'] = True
            if updates:
                self.update_attrs(**updates)

        a = self.attrs
        if a.isolate_ns and not self.namespace:
            self.namespace = self.gen_pool_namespace()

        pool = a.pool if pool is None else pool
        uid = self._uid() if uid is None else uid
        gid = self._gid() if gid is None else gid
        mode = (a.mode if a.mode is not None else 0o777) if mode is None \
            else mode
        earmark = a.earmark if earmark is None else earmark
        metadata = a.metadata if metadata is None else metadata

        path = self.gen_mnt_path().lstrip('/')
        m = self.mount
        m.run_shell(f'mkdir -p -m 755 {path}', sudo=True)
        if pool is not None:
            m.run_shell(f'setfattr -n ceph.dir.layout.pool -v {pool} {path}',
                        sudo=True)
        # as SubvolumeV1.mark_subvolume()
        m.run_shell(f'setfattr -n ceph.dir.subvolume -v 1 {path}', sudo=True)
        if a.isolate_ns and self.namespace:
            m.run_shell(
                'setfattr -n ceph.dir.layout.pool_namespace -v '
                f'{self.namespace} '
                f'{path}', sudo=True)
        if a.size is not None:
            m.run_shell(f'setfattr -n ceph.quota.max_bytes -v {a.size} {path}',
                        sudo=True)
        if earmark:
            m.run_shell(f'setfattr -n {EARMARK_XATTR} -v {earmark} {path}',
                        sudo=True)
        m.run_shell(f'chown {uid}:{gid} {path}', sudo=True)
        m.run_shell(f'chmod {mode:o} {path}', sudo=True)
        m.write_file(self.gen_meta_path().lstrip('/'),
                     self.gen_meta_file_content(metadata=metadata),
                     sudo=True)

        if populate_files:
            self.write_files(num=5, ifx='at-creation')

    def custom_create_snap(self, snap_name=None):
        '''
        For testing subvol auto-upgrade, create a v1 snapshot without using
        'subvolume snapshot create'. mkdir of <data>/.snap/<name> on the
        mount is how a client creates it. LibCephFS.mksnap snapshots the
        directory it is given, so passing the .snap directory itself
        returns EINVAL, and it also needs a host libcephfs that matches
        the cluster.
        '''
        snap_name = snap_name if snap_name else gen_subvol_snap_name()

        snap_path = self.gen_snap_path(snap_name).lstrip('/')
        self.mount.run_shell(f'mkdir {snap_path}', sudo=True)
        self.mount.run_shell(f'stat ./{snap_path}', sudo=True)

        self.snap_names.append(snap_name)
        return snap_name


class SubvolV2Helper(V1V2Base):
    '''
    Helper class for v2 subvolumes.
    '''


    # ----- basic subvol helpers -----


    @property
    def version(self):
        return 2

    def gen_mnt_path(self):
        return join(self.gen_base_path(), self.uuid)

    def gen_snap_base_path(self):
        if not self._snap_base_path:
            self._snap_base_path = join(self.gen_base_path(), SNAP_BASE_DIR)
        return self._snap_base_path

    def gen_pre_v3_snap_path(self, snap_name, upgraded=False):
        # v2 snap data stays under .snap/<snap>/<uuid> across auto-upgrade
        return join(self.gen_base_path(), SNAP_BASE_DIR, snap_name, self.uuid)

    # ----- subvol op methods -----


    def create(self, opts='', default_mode=True):
        super().create(opts, default_mode=default_mode)

        if self.retained:
            self.retained = False

    def rm(self, opts=''):
        super().rm(opts)

        if '--retain-snapshots' in opts:
            if not self.retained:
                self.retained = True

    def snap_create(self, snap_name=None):
        super().snap_create(snap_name)
        self.snap_names.append(snap_name)
        return snap_name

    def snap_rm(self, snap_name):
        super().snap_rm(snap_name)

        self.snap_names.remove(snap_name)
        if len(self.snap_names) == 0:
            if self.retained:
                # subvol has been deleted
                self.retained = False


    # ----- create stuff without create command ------


    def custom_create(self, create_options='', *, populate_files=True):
        '''
        For testing subvol auto-upgrade, Create v2 subvol without using
        'subvolume create' command.
        '''
        self.uuid = gen_uuid()

        self.mount.run_shell(f'mkdir -p ./{self.gen_mnt_path()}')
        self.mount.run_shell(
            f'setfattr -n ceph.dir.subvolume -v 1 ./{self.gen_base_path()}')
        self.apply_create_options(create_options)
        self.mount.run_shell(f'chmod -R 777 ./{self.gen_mnt_path()}')

        self.mount.write_file(self.gen_meta_path().lstrip('/'),
                              self.gen_meta_file_content(),
                              sudo=True)

        if populate_files:
            self.write_files(num=5, ifx='at-creation')

    def custom_create_snap(self, snap_name=None):
        '''
        For testing subvol auto-upgrade, create v1 snap subvol without using
        'subvolume snapshot create' command.
        '''
        snap_name = snap_name if snap_name else gen_subvol_snap_name()

        snap_path = self.gen_snap_path(snap_name).lstrip('/')
        self.mount.run_shell(f'mkdir {snap_path}', sudo=True)
        self.mount.run_shell(f'stat ./{snap_path}', sudo=True)

        self.snap_names.append(snap_name)
        return snap_name


class V3IncarHelper:
    '''
    Helps test/deal with v3 incarnations.
    '''

    INCAR_BASE_DIR = 'roots'
    MNT_DIR = 'mnt'
    RETAINED_DIR = '.retained'

    def __init__(self, subvol_name, uuid, snap_names=None, retained=False,
                 grp_name=None):
        self.subvol_name = subvol_name
        self.uuid = uuid
        self.grp_name = grp_name
        self.retained = retained

        self._base_path = None
        self._meta_path = None
        self._incar_path = None

        self.snap_names = snap_names
        if type(self.snap_names) is str:
            self.snap_names = [self.snap_names, ]
        elif type(self.snap_names) is list:
            self.snap_names = list(self.snap_names)
        elif type(self.snap_names) is tuple:
            self.snap_names = list(self.snap_names)
        elif self.snap_names in (None, [], (), ''):
            self.snap_names = []
        else:
            assert False, f'self.snap_names = {self.snap_names}'


class SubvolV3Helper(SubvolBase):
    '''
    Helper class for v3 subvolumes.
    '''

    INCAR_BASE_DIR = 'roots'
    MNT_DIR = 'mnt'
    RETAINED_DIR = '.retained'


    # ----- init and its helpers -----


    def __init__(self, mon_manager=None, mount=None, volname=None, name=None,
                 uuid=None, grp_name=None, retained=False, subvol=None):
        self._reset_paths()
        self.incars = []

        if subvol:
            assert subvol and not (mon_manager or mount or volname or name or
                                   uuid or grp_name or retained)
            assert isinstance(subvol, (SubvolV2Helper, SubvolV1Helper))

            super().__init__(mon_manager=subvol.mon_manager, mount=subvol.mount,
                             volname=subvol.volname, name=subvol.name,
                             uuid=subvol.uuid, grp_name=subvol.grp_name,
                             snap_names=[], retained=subvol.retained)
            if isinstance(subvol, SubvolV2Helper):
                self.has_v2_snaps = (subvol.snap_names != [])
                self.v2_uuid = subvol.uuid if self.has_v2_snaps else None
                self.v1_uuid = None
                self.has_v1_snaps = False
            elif isinstance(subvol, SubvolV1Helper):
                self.has_v1_snaps = (subvol.snap_names != [])
                self.v1_uuid = subvol.uuid if self.has_v1_snaps else None
                self.has_v2_snaps = False
                self.v2_uuid = None
            else:
                assert False, f'unexpected pre-v3 helper {type(subvol)}'

            self.add_incar(self.uuid, subvol.snap_names, self.retained)
            self.attrs = subvol.attrs
            self.namespace = subvol.namespace
            self.recorded_info = subvol.recorded_info
        else:
            assert mount and volname and not subvol

            super().__init__(mon_manager, mount=mount, volname=volname,
                             name=name, uuid=uuid if uuid else False,
                             grp_name=grp_name, snap_names=[],
                             retained=retained)

            self.has_v2_snaps = False
            self.has_v1_snaps = False
            self.v2_uuid = None
            self.v1_uuid = None

        self.retained = None
        del self.snap_names

        self._verify_attrs()

    def _reset_paths(self):
        super()._reset_paths()

        self._incar_base_path = None
        self._meta_symlink_path = None
        self._meta_file_name = None

    def _verify_attrs(self):
        super()._verify_attrs()

        assert type(self.uuid) in (str, type(None)), \
            f'self.uuid = {self.uuid}'
        assert self.retained is None , \
            f'self.retained = {self.retained}'

        assert type(self.incars) is list, \
            f'self.incars = {self.incars}'

        assert type(self.has_v2_snaps) is bool, \
            f'self.has_v2_snaps = {self.has_v2_snaps}'
        assert type(self.v2_uuid) in (str, type(None)), \
            f'self.v2_uuid = {self.v2_uuid}'

        assert type(self.has_v1_snaps) is bool, \
            f'self.has_v1_snaps = {self.has_v1_snaps}'
        assert type(self.v1_uuid) in (str, type(None)), \
            f'self.v1_uuid = {self.v1_uuid}'


    # ----- subvol helper -----


    @property
    def version(self):
        return 3


    # ----- v3 helpers -----


    def get_uuid_from_path(self, path):
        if self.MNT_DIR == basename(path):
            return basename(dirname(path))
        elif SNAP_BASE_DIR == basename(path):
            return basename(dirname(path))
        elif SNAP_BASE_DIR in path:
            return basename(dirname(dirname((path))))
        else:
            assert False, 'unknown type of path'

    def gen_meta_symlink_path(self):
        if not self._meta_symlink_path:
            self._meta_symlink_path = join(self.gen_base_path(), META_FILE_NAME)
        return self._meta_symlink_path

    def gen_meta_file_name(self, uuid=None):
        uuid = uuid if uuid else self.uuid
        return f'.meta.{uuid}'

    def gen_meta_path(self, uuid=None):
        return join(self.gen_base_path(), self.gen_meta_file_name(uuid))

    def gen_incar_base_path(self):
        if not self._incar_base_path:
            self._incar_base_path = join(self.gen_base_path(),
                                         self.INCAR_BASE_DIR)
        return self._incar_base_path

    def gen_incar_path(self, uuid=None):
        uuid = uuid if uuid else self.uuid
        return join(self.gen_incar_base_path(), uuid)

    def gen_mnt_path(self, uuid=None):
        uuid = uuid if uuid else self.uuid
        return join(self.gen_base_path(), self.INCAR_BASE_DIR, uuid,
                    self.MNT_DIR)

    def gen_retained_path(self, uuid=None):
        uuid = uuid if uuid else self.uuid
        return join(self.gen_base_path(), self.INCAR_BASE_DIR, uuid,
                    self.RETAINED_DIR)

    def gen_snap_base_path(self, uuid=None):
        return join(self.gen_incar_path(uuid), SNAP_BASE_DIR)

    def gen_snap_path(self, snap_name, uuid=None):
        return join(self.gen_snap_base_path(uuid), snap_name)

    def gen_snap_data_path(self, snap_name, uuid=None):
        return join(self.gen_snap_base_path(uuid), snap_name, self.MNT_DIR)

    def gen_prev_path(self, uuid):
        return join(self.gen_base_path(), uuid)

    def gen_v2_snap_path(self, snap_name):
        assert self.v2_uuid
        return join(self.gen_base_path(), SNAP_BASE_DIR, snap_name)

    def gen_v2_snap_data_path(self, snap_name):
        return join(self.gen_base_path(), SNAP_BASE_DIR, snap_name,
                    self.v2_uuid)

    def gen_v1_snap_path(self, snap_name):
        assert self.v1_uuid
        return join(self.gen_base_path(), self.INCAR_BASE_DIR, self.v1_uuid,
                    self.MNT_DIR, SNAP_BASE_DIR, snap_name)

    def gen_v1_snap_data_path(self, snap_name):
            assert False, \
                'in v1, snap_data_path is same as snap path'

    def fetch_uuid(self):
        meta_file_name = self.mount.get_shell_stdout(
                f'readlink ./{self.gen_meta_symlink_path()}',
                sudo=True).strip()
        uuid = meta_file_name.replace('.meta.', '')
        verify_uuid(uuid)
        return uuid


    # ----- incar helper -----


    def add_incar(self, uuid, snap_names=None, retained=False):
        incar = self.get_incar(uuid)
        assert not incar, \
            'incar already present in self.incars'

        self.incars.append(V3IncarHelper(self.name, uuid, snap_names, retained))

    def get_incar(self, uuid=None, snap_name=None):
        assert not snap_name or not uuid

        if snap_name:
            for incar in self.incars:
                if snap_name in incar.snap_names:
                    return incar
        else:
            uuid = uuid if uuid else self.uuid
            verify_uuid(uuid)
            for incar in self.incars:
                if incar.uuid == uuid:
                    return incar

    def rm_incar(self, uuid=None, incar=None):
        if incar:
            self.incars.remove(incar)
        elif incar := self.get_incar(uuid):
            self.incars.remove(incar)
        else:
            assert False, 'attempted to remove an incar that does not exist'


    # ----- override subvol ops methods -----


    def create(self, opts='', default_mode=True):
        super().create(opts, default_mode=default_mode)

        self.uuid = self.fetch_uuid()
        if self.uuid in self.incars:
            raise RuntimeError(f'uuid is not unique, self.uuid = {self.uuid}, '
                               f'self.incars = {self.incars}')

        if incar := self.get_incar(self.uuid):
            incar.retained = False
        else:
            self.add_incar(self.uuid)

    def rm(self, opts=''):
        incar = self.get_incar(self.uuid)
        assert incar, \
            'incar is being removed but it is absent in self.incars!'

        super().rm(opts)

        if incar and '--retain-snapshots' in opts:
            assert incar.retained == False
            incar.retained = True

    def snap_create(self, snap_name=None):
        snap_name = super().snap_create(snap_name)

        incar = self.get_incar(self.uuid)
        incar.snap_names.append(snap_name)
        return snap_name

    def snap_rm(self, snap_name):
        incar = self.get_incar(snap_name=snap_name)

        super().snap_rm(snap_name)

        incar.snap_names.remove(snap_name)
        if incar.retained and len(incar.snap_names) == 0:
            self.rm_incar(incar=incar)


    # ----- testing subvol -----


    def verify_uuid(self, subvol_mnt_path=None):
        """
        Uuid in getpath is well-formed, and .meta points at .meta.<that uuid>.
        """
        if not subvol_mnt_path:
            subvol_mnt_path = self.getpath()
        path = subvol_mnt_path.rstrip('/')
        if basename(path) == self.MNT_DIR:
            path_uuid = basename(dirname(path))
        else:
            path_uuid = self.get_uuid_from_path(path)
        verify_uuid(path_uuid)
        # sudo, since a v2 clone's base dir has the source's mode and is
        # owned by root, so it can be untraversable for a regular user.
        link = self.mount.get_shell_stdout(
            f'readlink ./{self.gen_meta_symlink_path()}', sudo=True).strip()
        assert link == f'.meta.{path_uuid}', (
            f'{self}: .meta -> {link}, expected .meta.{path_uuid}')
        self.uuid = path_uuid

    def verify_pre_v3_removed(self, old_data_path):
        """Auto-upgrade kept the uuid and removed the pre-v3 data directory."""
        old_data_path = old_data_path.rstrip('/')
        old_uuid = old_data_path.rsplit('/', 1)[1]
        assert self.uuid == old_uuid, (
            f'{self}: uuid changed {old_uuid} -> {self.uuid}')
        rel = old_data_path.lstrip('/')
        # payload runs as a script; with get_shell_stdout() "exec" would
        # apply to "test" alone and the echos would never run.
        out = self.mount.get_shell_payload_stdout(
            f'test -e {rel} && echo yes || echo no', sudo=True).strip()
        assert out == 'no', (
            f'{self}: pre-v3 data dir {old_data_path} still exists')

    def verify_subvol(self, v3_path=None, old_data_path=None):
        """
        v3 layout after create or auto-upgrade. old_data_path is the pre-v3
        data directory, checked only when auto-upgrade should have removed it.

        Returns the v3 path relative to the file system root.
        """
        if v3_path is None:
            v3_path = self.getpath()
        assert v3_path == self.gen_mnt_path(), (
            f'{self}: getpath {v3_path} != {self.gen_mnt_path()}')
        self.verify_uuid(v3_path)
        self.verify_layout()
        self.verify_meta_file()
        self.verify_subvol_ls_cmd()
        self.verify_subvol_getpath_cmd()
        if old_data_path:
            self.verify_pre_v3_removed(old_data_path)
        return v3_path.lstrip('/')

    def verify_layout(self):
        # sudo, for the same reason as in verify_uuid().
        is_dir = partial(self.mount.verify_path_is_dir, sudo=True)
        is_reg = partial(self.mount.verify_path_is_reg, sudo=True)
        is_symlink = partial(self.mount.verify_path_is_symlink, sudo=True)

        is_dir(self.gen_base_path())
        is_symlink(self.gen_meta_symlink_path())
        is_reg(self.gen_meta_path())
        is_dir(self.gen_incar_base_path())

        for incar in self.incars:
            is_reg(self.gen_meta_path(incar.uuid))
            is_dir(self.gen_incar_path(incar.uuid))
            if incar.retained:
                is_dir(self.gen_retained_path(incar.uuid))
            else:
                is_dir(self.gen_mnt_path(incar.uuid))

            if not incar.snap_names:
                continue
            for snap_name in incar.snap_names:
                self.verify_snap_layout(incar, snap_name)

    def verify_snap_layout(self, incar, snap_name):
        snap_data_paths = []
        snap_data_paths.append(self.gen_snap_data_path(snap_name, incar.uuid))
        if self.v2_uuid:
            snap_data_paths.append(self.gen_v2_snap_data_path(snap_name))
        if self.v1_uuid:
            snap_data_paths.append(self.gen_v1_snap_path(snap_name))

        for path in snap_data_paths:
            try:
                self.mount.verify_path_is_dir(path, sudo=True)
            except:
                continue
            else:
                return

        raise RuntimeError('subvol snap layout verification failed for snap '
                           f'"{snap_name}"')

    def verify_meta_file_for_v1(self, meta_content):
        v1_lines = ['[PRE_V3_INCAR]', 'pre_v3_version = v1',
                    f'pre_v3_uuid = {self.v1_uuid}',
                    f'pre_v3_path = {self.gen_prev_path(self.v1_uuid)}']

        for line in v1_lines:
            assert line in meta_content, \
                f'line = {line} meta_content = {meta_content}'

    def verify_meta_file_for_v2(self, meta_content):
        v2_lines = ['[PRE_V3_INCAR]', 'pre_v3_version = v2',
                    f'pre_v3_uuid = {self.v2_uuid}',
                    f'pre_v3_path = {self.gen_prev_path(self.v2_uuid)}']

        for line in v2_lines:
            assert line in meta_content, \
                f'line = {line} meta_content = {meta_content}'

    def verify_meta_file(self):
        meta_content = self.mount.get_shell_stdout('sudo cat '
                                                   f'./{self.gen_meta_path()}')
        # splitting ensures we compare line by line, which prevents any
        # accidental matching due to edge cases
        meta_content = meta_content.split('\n')

        assert 'version = 3' in meta_content
        # A finished clone keeps type = clone. A normal subvolume is
        # type = subvolume.
        assert ('type = subvolume' in meta_content or
                'type = clone' in meta_content), meta_content

        if self.v2_uuid:
            self.verify_meta_file_for_v2(meta_content)
        if self.v1_uuid:
            self.verify_meta_file_for_v1(meta_content)

        incar = self.get_incar(self.uuid)
        if incar:
            if incar.retained:
                assert f'path = {self.gen_retained_path()}' in meta_content, \
                    f'self.gen_retained_path() = {self.gen_retained_path()}'
                assert 'state = snapshot-retained' in meta_content
            else:
                assert f'path = {self.gen_mnt_path()}' in meta_content, \
                    f'self.gen_mnt_path() = {self.gen_mnt_path()}'
                assert 'state = complete' in meta_content

    def verify_subvol_getpath_cmd(self):
        incar = self.get_incar(self.uuid)
        if incar and incar.retained:
            cmd = f'fs subvolume getpath {self.volname} {self.name}'
            if self.grp_name:
                cmd += f' --group-name {self.grp_name}'
            self.negtest_ceph_cmd(cmd, retval=ENOENT)
            return

        assert self.getpath() == self.gen_mnt_path()

    def verify_snap_getpath_cmd(self, snap_name, uuid=None, version=3):
        if version == 3:
            exp_snap_path = self.gen_snap_data_path(snap_name, uuid)
        elif version == 2 and self.has_v2_snaps:
            exp_snap_path = self.gen_v2_snap_data_path(snap_name)
        elif version == 1 and self.has_v1_snaps:
            exp_snap_path = self.gen_v1_snap_path(snap_name)
        else:
            assert False, \
                f'version = {version}'

        reported_snap_path = self.snap_getpath(snap_name)

        assert reported_snap_path == exp_snap_path, \
            (f'reported_snap_path = {reported_snap_path} '
             f'exp_snap_path = {exp_snap_path}')
        return reported_snap_path

    def verify_snap_ls_for_all_incars(self):
        all_snap_names = str(self.snap_ls())

        for incar in self.incars:
            for s in incar.snap_names:
                assert s in all_snap_names, \
                    f's = {s} curr_snap_names = {all_snap_names}'

    def verify_snap_getpath_for_all_incars(self):
        for incar in self.incars:
            for s in incar.snap_names:
                self.verify_snap_getpath_cmd(s, incar.uuid, 3)
