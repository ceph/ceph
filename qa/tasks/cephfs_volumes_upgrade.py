"""
mgr/volumes upgrade sub-tasks: verify that auto-upgrade of v1 and v2
subvolumes to the v3 layout does not disrupt subvolume clients doing IO, that
async clones and purges started before an upgrade finish successfully after
it, that v1/v2 subvolumes keep working as such while only ceph-mgr is
upgraded, that subvolume (and snapshot) attributes set on each helper,
subvolume group attributes, auth IDs and the subvolume boundary survive
auto-upgrade, that clones get the attributes of their source, that sessions
mounted at the pre-v3 data dir can be evicted,
that snapshots taken before and after auto-upgrade are all listed, and that
subvolumes removed with retained snapshots (one of them with a pending
clone) can be upgraded.

Run these in order (see qa/suites/fs/upgrade/volumes):

  - cephfs_volumes_upgrade.setup                   (on the old release)
  - cephfs_volumes_upgrade.verify_after_mgr_upgrade
                                            (after a mgr-first upgrade)
  - cephfs_volumes_upgrade.check_io                (any time after setup)
  - cephfs_volumes_upgrade.post_upgrade
                                      (after the whole cluster is upgraded)

Cross-phase state lives on SubvolOrch (ctx['volumes_upgrade']).

Subvolume create options and hand-set data-dir attrs come from SubvolAttrsSpec
- SubvolSpec recipes from make_subvol_specs() into SubvolOrch; the helper
holds the spec (sv.attrs).
"""

from configparser import ConfigParser
from contextlib import contextmanager
from datetime import datetime, timedelta
from functools import wraps
from io import StringIO
from json import loads
from logging import getLogger
from textwrap import dedent
from time import sleep

from teuthology import misc
from teuthology.contextutil import safe_while

from tasks.cephfs.helpers.gen_io_load import GenIoLoad, client_mount
from tasks.cephfs.helpers.subvolume_group import SubvolGroupHelper
from tasks.cephfs.helpers.subvolumes import (
    SubvolAttrsSpec, SubvolOpsHelper, SubvolSpec, SubvolV1Helper,
    SubvolV2Helper, SubvolV3Helper
)

log = getLogger(__name__)
VOLNAME = 'cephfs'
SNAPNAME = 'snap0'
SNAPNAME_2 = 'snap1'
SNAP_MGR_ONLY = 'snap_mgr_only'
SNAP_V3 = 'snap_v3'
TRASH_DIR = 'volumes/_deleting'
CLONE_DELAY = 86400
MAX_CONCURRENT_CLONES = 8
PARK_KEY = 'volumes_upgrade'
CLONE_SRC_FILES = 5000
PURGE_FILES = 5000
SV_SIZE = 10 * 1024**3
SV_UID = SV_GID = 1000
SV_MODE = 488
SV_EARMARK = 'nfs'
SV_METADATA = {'vu_key_0': 'vu_val_0', 'vu_key_1': 'vu_val_1'}
SV_XATTR = ('user.volumes_upgrade', 'vu_xattr_val')
SV_MAX_FILES = 1000000
SV_ACL = 'u:1001:r-x,d:u:1001:r-x'
DATA_POOL_2 = f'cephfs.{VOLNAME}.data2'
DEFAULT_MODE = 493
GRP_SIZE = 20 * 1024**3
GRP_UID = GRP_GID = 2000
GRP_MODE = 488


# subvol attr presets
ATTR_NONE = SubvolAttrsSpec(mode=DEFAULT_MODE)
ATTR_SIZE = SubvolAttrsSpec(mode=DEFAULT_MODE, size=SV_SIZE)
ATTR_ALL = SubvolAttrsSpec(mode=SV_MODE, size=SV_SIZE, uid=SV_UID, gid=SV_GID,
                           pass_uid_gid=True, isolate_ns=True,
                           earmark=SV_EARMARK, metadata=dict(SV_METADATA),
                           user_xattr=SV_XATTR, max_files=SV_MAX_FILES,
                           acl=SV_ACL)
ATTR_POOL_NS = SubvolAttrsSpec(mode=DEFAULT_MODE, isolate_ns=True,
                               pool=DATA_POOL_2, pool_layout=DATA_POOL_2)
ATTR_GROUP = SubvolAttrsSpec(mode=DEFAULT_MODE, uid=GRP_UID, gid=GRP_GID,
                             pool=DATA_POOL_2, group_attrs=True)


def make_subvol_specs():
    """Build the suite's SubvolSpec recipes (passed into SubvolOrch)."""
    return [
        # io; order is the io_clients order. The last entry is cloned
        # after upgrade (io_svs[-1]), so it must have a snapshot.
        #   client.v2_attr_all    fuse    v2 ATTR_ALL    1 snap
        #   client.v1_attr_all    kernel  v1 ATTR_ALL    no snaps
        #   client.v2_attr_group  kernel  v2 ATTR_GROUP  no snaps
        #   client.v1_attr_group  fuse    v1 ATTR_GROUP  2 snaps
        SubvolSpec('subvol_v2_io_all_attrs', 2, 'io',
                   attrs=ATTR_ALL, nsnaps=1),
        SubvolSpec('subvol_v1_io_attr_all', 1, 'io', attrs=ATTR_ALL,
                   nsnaps=0),
        SubvolSpec('subvol_v2_io_attr_group', 2, 'io', 'group_io',
                   attrs=ATTR_GROUP, nsnaps=0),
        SubvolSpec('subvol_v1_io_attr_group', 1, 'io', 'group_io',
                   attrs=ATTR_GROUP, nsnaps=2),

        # no_io; v1 then v2: none, size, all
        SubvolSpec('subvol_v1_no_io_attrs_none', 1, 'no_io', attrs=ATTR_NONE),
        SubvolSpec('subvol_v1_no_io_attr_size', 1, 'no_io', attrs=ATTR_SIZE),
        SubvolSpec('subvol_v1_no_io_all_attrs', 1, 'no_io', 'group_attr',
                   attrs=ATTR_ALL),
        SubvolSpec('subvol_v2_no_io_attrs_none', 2, 'no_io', attrs=ATTR_NONE),
        SubvolSpec('subvol_v2_no_io_attr_size', 2, 'no_io', attrs=ATTR_SIZE),
        SubvolSpec('subvol_v2_no_io_all_attrs', 2, 'no_io', 'group_attr',
                   attrs=ATTR_ALL),

        # dedicated no-IO clone source (pool_layout + ns)
        SubvolSpec('subvol_no_io_clone_src', 2, 'no_io_clone_src',
                   'group_src', attrs=ATTR_POOL_NS),

        SubvolSpec('subvol_clone_pending_0', 2, 'clone',
                   clone_src_subvol='subvol_no_io_clone_src',
                   clone_src_subvol_snap=SNAPNAME),
        SubvolSpec('subvol_clone_pending_1', 2, 'clone',
                   clone_src_subvol='subvol_no_io_clone_src',
                   clone_src_subvol_snap=SNAPNAME),
        SubvolSpec('subvol_clone_pending_2', 2, 'clone', 'group_clone',
                   clone_src_subvol='subvol_no_io_clone_src',
                   clone_src_subvol_snap=SNAPNAME),
        SubvolSpec('subvol_clone_of_io', 2, 'clone', 'group_clone',
                   clone_src_subvol='subvol_v2_io_all_attrs',
                   clone_src_subvol_snap='snap_v2_0'),
        # v1 source: auto-upgrade would move this snap from <uuid>/.snap to
        # roots/<uuid>/mnt/.snap, so it's deferred while the clone is in
        # flight.
        SubvolSpec('subvol_clone_of_v1_io', 2, 'clone', 'group_clone',
                   clone_src_subvol='subvol_v1_io_attr_group',
                   clone_src_subvol_snap='snap_v1_0'),

        # created by the new mgr while MDS is old: v3 regardless
        SubvolSpec('subvol_clone_mgr_only', 3, 'late_clone', 'group_clone'),

        SubvolSpec('subvol_purge_0', 2, 'purge'),
        SubvolSpec('subvol_purge_1', 2, 'purge'),
        SubvolSpec('subvol_purge_2', 2, 'purge', 'group_purge'),

        SubvolSpec('subvol_retained_src', 2, 'retained_src', 'group_retained'),
        SubvolSpec('subvol_clone_retained', 2, 'retained_clone', 'group_clone'),
        SubvolSpec('subvol_retained_purge', 2, 'retained_purge',
                   'group_retained'),
    ]


STATE_RETAINED = 'snapshot-retained'
BOUNDARY_FILE = 'vu_boundary'
SNAP_METADATA_KEY = 'vu_snap_key'
SNAP_INFO_KEPT = ('created_at', 'data_pool')
# how much created_at of a snap may differ after auto-upgrade.
SNAP_CREATED_AT_SLACK = timedelta(seconds=1)
FS_VXATTRS = ('ceph.dir.layout.pool', 'ceph.dir.layout.pool_namespace',
              'ceph.quota.max_bytes', 'ceph.quota.max_files')
INFO_KEPT = ('type', 'uid', 'gid', 'mode', 'data_pool', 'pool_namespace',
             'bytes_quota', 'created_at', 'earmark')
CLONE_INFO_KEPT = ('uid', 'gid', 'mode', 'data_pool', 'pool_namespace',
                   'bytes_quota', 'earmark')


def parse_created_at(created_at):
    return datetime.strptime(created_at, '%Y-%m-%d %H:%M:%S.%f')


def _get_mount(ctx, role):
    _, _, id_ = misc.split_role(role)
    return ctx.mounts[id_]


def _park(ctx):
    return ctx[PARK_KEY]


class SubvolOrch:
    '''
    Orchestrate operation across subvolumes on cluster.
    '''

    # ----- construction -----

    def __init__(self, manager, admin_mount, io_mounts, testdir, specs):
        self.manager = manager
        self.admin_mount = admin_mount
        self.io_mounts = io_mounts
        self.testdir = testdir
        self.specs = list(specs)

        self.subvols_io = [s for s in specs if s.role == 'io']
        self.subvols_no_io = [s for s in specs if s.role == 'no_io']
        self.subvol_clones = [s for s in specs if s.role == 'clone']
        self.subvol_late_clones = [
            s for s in specs if s.role == 'late_clone'
        ]
        self.subvol_purged = [s for s in specs if s.role == 'purge']

        no_io_clone_src = [s for s in specs if s.role == 'no_io_clone_src']
        assert len(no_io_clone_src) == 1, no_io_clone_src
        self.subvol_no_io_clone_src = no_io_clone_src[0]

        retained_src = [s for s in specs if s.role == 'retained_src']
        retained_clone = [s for s in specs if s.role == 'retained_clone']
        retained_purge = [s for s in specs if s.role == 'retained_purge']
        assert len(retained_src) == len(retained_clone) == 1
        assert len(retained_purge) == 1
        self.subvol_retained_src = retained_src[0]
        self.subvol_retained_clone = retained_clone[0]
        self.subvol_retained_purge = retained_purge[0]

        self.grps = {}
        self.io_svs = []
        self.no_io_svs = []
        self.src = None
        self.clones = []
        self.purges = []
        self.retained = []
        self.late_clones = []
        self.snaps = {}
        self.snap_manifests = {}
        self.snap_info = {}
        self.writers = []
        self.evict = {}
        # set by release_pending_clones()
        self.clones_released = False

    @classmethod
    def from_ctx(cls, ctx, config, specs=None):
        if specs is None:
            specs = make_subvol_specs()
        io_mounts = [
            _get_mount(ctx, c)
            for c in config.get(
                'io_clients', [
                    'client.v2_attr_all',
                    'client.v1_attr_all',
                    'client.v2_attr_group',
                    'client.v1_attr_group',
                ]
            )
        ]
        n_io = sum(1 for s in specs if s.role == 'io')
        assert len(io_mounts) == n_io
        return cls(
            manager=ctx.managers['ceph'],
            admin_mount=_get_mount(
                ctx, config.get('admin_client', 'client.fsadmin')),
            io_mounts=io_mounts, testdir=misc.get_testdir(ctx), specs=specs
        )

    def _new_helper(self, name, group, version):
        subvol_class = {
            1: SubvolV1Helper, 2: SubvolV2Helper, 3: SubvolV3Helper,
        }[version]
        sv = subvol_class(
            self.manager, self.admin_mount, VOLNAME, name=name, grp_name=group
        )
        sv.pre_version = version
        sv.data_path = None
        sv.fs_attrs = None
        sv.retained_snaps = False
        sv.io_nsnaps = 0
        return sv

    def _new_from_spec(self, spec):
        sv = self._new_helper(spec.name, spec.group_name, spec.version)
        sv.attrs = spec.attrs
        if sv.attrs.metadata is not None:
            sv.update_attrs(metadata=dict(sv.attrs.metadata))
        sv.io_nsnaps = spec.nsnaps
        return sv

    @property
    def pre_v3_svs(self):
        """Profiled pre-v3 subvolumes (IO, clone source, no-IO attr cases)."""
        return self.io_svs + [self.src] + self.no_io_svs

    def find_subvol(self, name):
        """Look up a created helper by subvolume name."""
        for sv in self.pre_v3_svs + self.clones + self.purges + self.retained:
            if sv.name == name:
                return sv
        raise AssertionError(f'no subvolume named {name!r}')


    # ----- suite setup / teardown -----

    def setup(self):
        """
        On the old release: create mixed v1/v2 subvolumes, start writers,
        hold clones pending, pause purges.
        """
        self.manager.run_ceph_cmd(f'osd pool create {DATA_POOL_2}')
        self.manager.run_ceph_cmd(f'fs add_data_pool {VOLNAME} {DATA_POOL_2}')

        self.create_groups()
        self.create_subvols()
        self.start_io_writers()
        self.setup_evict()
        self.create_clones()
        self.create_purges()

        self.assert_clones_pending()
        for src, snap in self.clone_sources():
            self.assert_pending_clones(src, snap, 'yes')

        for sv in self.pre_v3_svs:
            self.record_fs_attrs(sv)
            if sv.pre_version == 1 and (not self.snaps.get(sv.name)):
                self.assert_pre_v3_layout(sv, strict=True)
            else:
                self.assert_pre_v3(sv)
                sv.record_info()
                self.record_snap_info(sv)

        self.assert_groups()
        self.record_groups()
        self.assert_authorized()
        for c in self.clones:
            self.assert_pre_v3_layout(c)
        self.ops().ls(VOLNAME)

    def teardown(self):
        try:
            self.kill_writers()
        except Exception:
            log.exception('failed to kill writers')
        try:
            self.cleanup_evict_mounts()
        except Exception:
            log.exception('failed to unmount extra sessions')
        remotes = {m.client_remote for m in self.io_mounts + [self.admin_mount]}
        for remote in remotes:
            remote.run(args=[
                'sudo', 'bash', '-c',
                'rm -rf --one-file-system '
                f'{self.testdir}/volumes_upgrade.* '
                f'{self.testdir}/{GenIoLoad.SCRIPT_BASENAME}',
            ], check_status=False)

    def create_groups(self):
        """
        Create every group named by the suite specs once. Groups that any
        spec marks with group_attrs get GRP_* create options.
        """
        want_attrs = {}
        for s in self.specs:
            if not s.group_name:
                continue
            want_attrs[s.group_name] = (
                want_attrs.get(s.group_name, False) or s.attrs.group_attrs)
        for name, with_attrs in sorted(want_attrs.items()):
            g = SubvolGroupHelper(self.manager, VOLNAME, name)
            if with_attrs:
                g.size = GRP_SIZE
                g.uid, g.gid = GRP_UID, GRP_GID
                g.mode = GRP_MODE
                g.pool = DATA_POOL_2
            g.create()
            self.grps[name] = g

    def resolve_pool(self, sv):
        """
        Fill attrs.pool from pool_layout/group_attrs/volume default if needed.
        """
        a = sv.attrs
        updates = {}
        if a.pool_layout is not None:
            updates['pool'] = a.pool_layout
        elif a.group_attrs:
            updates['pool'] = DATA_POOL_2
            if not a.pass_uid_gid:
                updates['uid'] = GRP_UID
                updates['gid'] = GRP_GID
        elif a.pool is None:
            updates['pool'] = self.admin_mount.get_shell_payload_stdout(
                'getfattr --only-values -n ceph.dir.layout.pool .',
                sudo=True).strip()
        if a.mode is None:
            updates['mode'] = DEFAULT_MODE
        if updates:
            sv.update_attrs(**updates)
        if sv.attrs.isolate_ns and not sv.namespace:
            sv.namespace = sv.gen_pool_namespace()

    def set_data_dir_attrs(self, sv):
        """
        Set hand-set data-dir attrs from the helper
        (user_xattr, max_files, acl).
        """
        a = sv.attrs
        cmds = ['set -e']
        if a.user_xattr is not None:
            name, val = a.user_xattr
            cmds.append(f'setfattr -n {name} -v {val} {sv.rel_data_path}')
        if a.max_files is not None:
            cmds.append(
                f'setfattr -n ceph.quota.max_files -v '
                f'{a.max_files} {sv.rel_data_path}'
            )
        if a.acl is not None:
            cmds.append(f'setfacl -m {a.acl} {sv.rel_data_path}')
        cmds.append(f'touch {sv.rel_data_path}/{BOUNDARY_FILE}')
        self.admin_mount.get_shell_payload_stdout('\n'.join(cmds), sudo=True)
        if a.acl is not None:
            acl = self.admin_mount.get_shell_payload_stdout(
                f'getfacl -cpn {sv.rel_data_path}', sudo=True)
            assert 'user:1001:r-x' in acl and  \
                   'default:user:1001:r-x' in acl, \
            f'{sv}: ACL not set:\n{acl}'

    def create_pre_v3(self, sv):
        """
        Create a v1 or v2 subvolume from the helper's create-option fields
        (pre_version selects fabricate vs fs subvolume create).
        """
        self.resolve_pool(sv)
        a = sv.attrs
        log.info(
            f'{sv}: creating v{sv.pre_version} subvolume '
            f'(size={a.size}, mode={a.mode}, pool={a.pool}, '
            f'ns={a.isolate_ns}, earmark={a.earmark})')
        if sv.pre_version == 1:
            sv.custom_create(populate_files=False)
            sv.data_path = sv.gen_mnt_path().lstrip('/')
            meta = self.admin_mount.get_shell_payload_stdout(
                f"cat {sv.gen_base_path().lstrip('/')}/.meta", sudo=True)
            log.info(f'{sv}: created v1 subvolume at {sv.rel_data_path}:\n'
                     f'{meta}')
        else:
            assert sv.pre_version == 2, sv.pre_version
            sv.create(default_mode=False)
            path = sv.getpath()
            sv.set_uuid_from_path(path)
            sv.data_path = path.lstrip('/')
            if sv.attrs.isolate_ns:
                ns = self.admin_mount.get_shell_payload_stdout(
                    f'getfattr --only-values -n '
                    f'ceph.dir.layout.pool_namespace '
                    f'{sv.rel_data_path}', sudo=True
                ).strip()
                assert ns, f'{sv}: no pool namespace'
                assert ns == sv.namespace, (
                    f'{sv}: namespace {ns} != expected {sv.namespace}')
        self.set_data_dir_attrs(sv)
        probe = self.probe_boundary(sv, sv.rel_data_path)
        assert probe['group'] == 'EXDEV', (
            f'{sv}: not marked a subvolume: {probe}')

    def create_pre_v3_from_spec(self, spec):
        """Build helper from spec and create the pre-v3 subvolume on disk."""
        sv = self._new_from_spec(spec)
        self.create_pre_v3(sv)
        return sv

    def create_subvols(self):
        """Create profiled IO / clone-source / no-IO subvolumes on disk."""
        for spec in self.subvols_io:
            self.io_svs.append(self.create_pre_v3_from_spec(spec))
        self.src = self.create_pre_v3_from_spec(self.subvol_no_io_clone_src)
        for spec in self.subvols_no_io:
            self.no_io_svs.append(self.create_pre_v3_from_spec(spec))

    def create_retained(self, sv, nfiles):
        """
        Create a (v2, regardless of the version of the other subvolumes)
        subvolume with a snapshot, to be removed with --retain-snapshots.
        """
        sv.create(default_mode=False)
        path = sv.getpath()
        sv.set_uuid_from_path(path)
        sv.data_path = path.lstrip('/')
        self.populate(sv.rel_data_path, nfiles)
        self.pre_v3_snap_create(sv, SNAPNAME)
        self.record_snap_info(sv)

    def create_clones(self):
        """Populate clone source, hold pending clones through upgrade."""
        sv = self.src
        self.populate(sv.rel_data_path, CLONE_SRC_FILES)
        self.pre_v3_snap_create(sv, SNAPNAME)
        self.admin_mount.get_shell_payload_stdout(
            (f'mkdir {sv.rel_data_path}/extra && '
             f'touch {sv.rel_data_path}/extra/file'), sudo=True
        )
        self.pre_v3_snap_create(sv, SNAPNAME_2)

        self.set_mgr_config_and_wait('max_concurrent_clones',
                                     MAX_CONCURRENT_CLONES)
        self.set_mgr_config_and_wait('snapshot_clone_delay', CLONE_DELAY)

        for spec in self.subvol_clones:
            c = self._new_from_spec(spec)
            assert spec.clone_src_subvol and spec.clone_src_subvol_snap, (
                f'{spec.name}: clone needs clone_src_subvol and '
                f'clone_src_subvol_snap'
            )
            src_sv = self.find_subvol(spec.clone_src_subvol)
            snap = spec.clone_src_subvol_snap
            self.clone(src_sv, snap, c, pending=True)

        rsv = self._new_from_spec(self.subvol_retained_src)
        self.create_retained(rsv, 500)
        self.retained.append(rsv)
        c = self._new_from_spec(self.subvol_retained_clone)
        self.clone(rsv, SNAPNAME, c, pending=True)

        for src, snap in self.clone_sources():
            self.assert_pending_clones(src, snap, 'yes')
        assert len(self.clones) <= MAX_CONCURRENT_CLONES

    def create_purges(self):
        """Create purge targets, catch purges mid-way; retained purge source."""
        for spec in self.subvol_purged:
            sv = self._new_from_spec(spec)
            sv.create(default_mode=False)
            path = sv.getpath()
            sv.set_uuid_from_path(path)
            sv.data_path = path.lstrip('/')
            self.populate(sv.rel_data_path, PURGE_FILES)
            self.purges.append(sv)

        rsv = self._new_from_spec(self.subvol_retained_purge)
        self.create_retained(rsv, PURGE_FILES)
        self.retained.append(rsv)

        self.set_mgr_config_and_wait('pause_purging', 'true')
        for sv in self.purges:
            sv.rm()
        for sv in self.retained:
            sv.rm('--retain-snapshots')
            self.mark_retained(sv)
            self.assert_retained_pre_v3(sv)

        total = self.count_files(TRASH_DIR)
        assert self.trash_entries() == len(self.purges) + len(self.retained)
        self.set_mgr_config_and_wait('pause_purging', 'false')
        self.wait_for(
            'purges to make progress',
            lambda: self.count_files(TRASH_DIR) <= total * 0.9, timeout=600,
            sleep=1
        )
        self.set_mgr_config_and_wait('pause_purging', 'true')

        left = self.count_files(TRASH_DIR)
        log.info(
            f'purges paused with {left}/{total} files and '
            f'{self.trash_entries()} trash entries left'
        )
        assert left > 0, 'purges were not caught mid-way, increase PURGE_FILES'

    def create_late_clones(self, spec, src, snap):
        """Clone after mgr-first (not held pending); append to late_clones."""
        c = self._new_from_spec(spec)
        self.clone(src, snap, c)
        self.wait_for_clone(c)
        version = self.read_meta(c).get('GLOBAL', 'version')
        assert version == '3', f'{c}: version = {version}, expected 3'
        self.assert_clone_data(c, src, snap)
        self.assert_clone_attrs(c, src)
        self.assert_snaps(c)
        self.late_clones.append((c, src, snap))
        return c

    def start_io_writers(self):
        """Remount IO clients, start GenIoLoad writers, take IO snaps."""
        for i, (mount, sv) in enumerate(zip(self.io_mounts, self.io_svs)):
            # The pending clone of snap_v1_0 should still be copying when
            # post-upgrade begins, so that deferral of auto-upgrade of its
            # source gets checked. A snapshot of only the writer's files
            # finishes before that.
            if sv.name == 'subvol_v1_io_attr_group':
                self.populate(sv.rel_data_path, CLONE_SRC_FILES)
            client_id = f'svio{i}'
            keyring = self.pre_v3_authorize(sv, client_id)
            client_mount(
                mount, sv.rel_data_path, client_id=client_id,
                mode=sv.attrs.mode,
                admin=self.admin_mount, client_keyring=keyring
            )
            statedir = f'{self.testdir}/volumes_upgrade.io.{sv.name}'
            writer = GenIoLoad(mount, statedir=statedir, label=str(sv))
            writer.sv = sv
            writer.start()
            self.writers.append(writer)
        for w in self.writers:
            w.poll_progress(20)
            for j in range(w.sv.io_nsnaps):
                self.pre_v3_snap_create(w.sv, f'snap_v{w.sv.pre_version}_{j}')
                w.poll_progress(20)

    def setup_evict(self):
        """
        Authorize an auth ID for each IO subvolume through the old ceph-mgr, and
        mount the subvolume (pre-v3 data dir) with it using ceph-fuse on the
        admin client's node. A v1 subvolume without snapshots is skipped, as
        the old ceph-mgr would upgrade it to v2.
        """
        remote = self.admin_mount.client_remote
        for i, sv in enumerate(self.io_svs):
            if sv.pre_version == 1 and (not self.snaps.get(sv.name)):
                log.info(
                    f'{sv}: v1 without snapshots, not '
                    f'authorizing through ceph-mgr'
                )
                continue
            auth_id = f'svev{i}'
            keyring = sv.authorize(auth_id, access_level='rw', rotate_aes=True)
            keyring_path = f'{self.testdir}/volumes_upgrade.{auth_id}.keyring'
            remote.write_file(keyring_path, keyring)
            mnt = f'{self.testdir}/volumes_upgrade.evict.{i}'
            self.evict[sv.name] = dict(
                auth_id=auth_id, keyring=keyring_path, mnt=mnt,
                root=sv.rel_data_path
            )
            self.fuse_mount(auth_id, keyring_path, sv.rel_data_path, mnt)
            remote.run(args=['sudo', 'stat', f'{mnt}/{BOUNDARY_FILE}'])
            roots = set(self.sessions(auth_id))
            assert roots == {
                f'/{sv.rel_data_path}'
            }, f'{sv}: sessions of {auth_id}: {roots}'


    # ----- IO writers -----

    def poll_progress(self, nfiles=10):
        for w in self.writers:
            w.poll_progress(nfiles)

    def kill_writers(self):
        for w in self.writers:
            w.kill()

    def remount_and_verify(self, w, path, client_id, **creds):
        """
        Remount the client at the subvolume's (new) v3 path with the given
        credentials (client_keyring or client_keyring_path), and verify that all
        the data written by the writer is accessible and intact, and that the
        subvolume is writable.
        """
        mount, sv = (w.mount, w.sv)
        log.info(f'{sv}: remounting as client.{client_id} at /{path}')
        client_mount(
            mount, path, client_id=client_id, mode=sv.attrs.mode,
            admin=self.admin_mount, **creds
        )
        w.verify_data()
        mount.run_shell([
            'sudo', 'bash', '-c',
            (f'echo {client_id} > user-bg-io/post-remount && '
             f'grep -q {client_id} user-bg-io/post-remount && '
             f'rm user-bg-io/post-remount'),
        ])


    # ----- snaps -----

    def pre_v3_snap_create(self, sv, snap):
        direct = sv.pre_version == 1 and (not self.snaps.get(sv.name))
        self.snap_create(sv, snap, pre_v3=True, direct=direct)
        sv.snap_metadata_set(snap, SNAP_METADATA_KEY, snap)

    def snap_create(self, sv, snap, pre_v3=False, direct=False):
        """
        Snapshot the subvolume through ceph-mgr, or directly (pre_v3 only), the
        way ceph-mgr would have. Direct v1 snaps use
        SubvolV1Helper.custom_create_snap
        (mkdir in the data dir's .snap, not via mgr) so the old mgr does
        not upgrade v1 -> v2.
        """
        if direct:
            assert pre_v3 and isinstance(sv, SubvolV1Helper)
            sv.custom_create_snap(snap)
        else:
            sv.snap_create(snap)
        self.snaps.setdefault(sv.name, set()).add(snap)
        if pre_v3:
            path = sv.pre_v3_snap_path(snap)
            out = self.admin_mount.get_shell_payload_stdout(
                f'test -d {path} && echo yes || echo no', sudo=True
            ).strip()
            assert out == 'yes', (
                f'{sv}: v{sv.pre_version} snapshot {snap} not at {path}')
            self.snap_manifests[sv.name, snap] = self.manifest(path)

    def record_snap_info(self, sv):
        for snap in self.snaps.get(sv.name, set()):
            self.snap_info[sv.name, snap] = sv.snap_info(snap)

    def assert_snaps(self, sv, upgraded=False):
        """
        Snapshot listing has exactly the snapshots taken so far (v1/v2 as well
        as v3 ones), and each of them can be queried. upgraded is whether the
        subvolume has been auto-upgraded.
        """
        names = {s['name'] for s in sv.snap_ls()}
        expected = self.snaps.get(sv.name, set())
        assert names == expected, (
            f'{sv}: snapshots = {names}, expected {expected}')
        for snap in names:
            info = sv.snap_info(snap)
            recorded = self.snap_info.get((sv.name, snap))
            if recorded:
                diff = {
                    k: (recorded.get(k), info.get(k))
                    for k in SNAP_INFO_KEPT
                    if recorded.get(k) != info.get(k)
                }
                # after auto-upgrade, created_at (ceph.snap.btime) of a
                # snap was seen to be off by a few ms, so allow a little
                # slack for it.
                if upgraded and 'created_at' in diff and (
                    abs(parse_created_at(info['created_at']) -
                        parse_created_at(recorded['created_at']))
                    <= SNAP_CREATED_AT_SLACK
                ):
                    del diff['created_at']
                assert not diff, (
                    f'{sv}: snapshot {snap} info changed '
                    f'(expected, actual): {diff}'
                )
            if (sv.name, snap) in self.snap_manifests and (
                not sv.retained_snaps
            ):
                metadata = sv.snap_metadata_ls(snap)
                assert metadata == {
                    SNAP_METADATA_KEY: snap
                }, f'{sv}: snapshot {snap} metadata = {metadata}'
            if (sv.name, snap) in self.snap_manifests:
                self.assert_snap_getpath(sv, snap, upgraded)

    def assert_snap_getpath(self, sv, snap, upgraded):
        """
        `fs subvolume snapshot getpath` of a pre-v3 snapshot returns where the
        snapshot is, before and after auto-upgrade, and the snapshot there has
        the data it was taken with. v2 snapshots stay where they are across
        auto-upgrade, also those of a subvolume removed with
        --retain-snapshots (whose helper stays a v2 one).
        """
        if upgraded and not sv.retained_snaps:
            path = sv.verify_snap_getpath_cmd(snap, version=sv.pre_version)
        else:
            path = sv.verify_pre_v3_snap_getpath(snap)
        assert (
            self.manifest(path.lstrip('/'))
            == self.snap_manifests[sv.name, snap]
        ), f'{sv}: data at {path} does not match snapshot {snap}'

    @staticmethod
    def assert_pending_clones(sv, snap, expected):
        info = sv.snap_info(snap)
        assert info.get('has_pending_clones') == expected, (
            f'{sv}: snapshot {snap} info = {info}, '
            f'expected has_pending_clones = {expected}'
        )


    # ----- clones -----

    def clone(self, src, snap, c, pending=False):
        """
        Clone snap of src into c. Source name and snap live on c.
        pending: the clone is held through the upgrade (old mgr, delay set).
        """
        src.snap_clone(snap, c.name, target_grp_name=c.grp_name)
        c.clone_src_name = src.name
        c.clone_snap = snap
        if not pending:
            return
        c.data_path = self.read_meta(c).get('GLOBAL', 'path').lstrip('/')
        c.set_uuid_from_data_path(c.rel_data_path)
        assert self.clone_state(c) == 'pending', c
        self.clones.append(c)

    def clone_sources(self):
        """Unique (source helper, snap) pairs for clones held pending."""
        seen = set()
        pairs = []
        for c in self.clones:
            key = (c.clone_src_name, c.clone_snap)
            if key in seen:
                continue
            seen.add(key)
            pairs.append((self.find_subvol(c.clone_src_name), c.clone_snap))
        return pairs

    def wait_for_clone(self, c):

        def done():
            status = c.clone_status()['status']
            assert status['state'] in (
                'pending', 'in-progress', 'complete'
            ), f'clone {c}: status = {status}'
            return status['state'] == 'complete'

        self.wait_for(f'clone {c} to complete', done, timeout=1800, sleep=10)

    def wait_for_clones(self, verify):
        """
        Wait for the clones held pending through the upgrade to finish, and
        verify their data (verify(c) returns the clone's data dir) and
        attributes.
        """
        for c in self.clones:
            self.wait_for_clone(c)
            src = self.find_subvol(c.clone_src_name)
            snap = c.clone_snap
            self.assert_clone_data(c, src, snap, path=verify(c))
            self.assert_clone_attrs(c, src)
        for src, snap in self.clone_sources():
            self.assert_pending_clones(src, snap, 'no')

    def clone_state(self, sv):
        """
        Read the clone state from the .meta file directly: "fs clone status"
        itself opens the subvolume, triggering auto-upgrade.
        """
        return self.read_meta(sv).get('GLOBAL', 'state')

    def assert_clone_data(self, c, src, snap, path=None):
        if path is None:
            path = c.getpath().lstrip('/')
        assert self.manifest(path) == self.snap_manifests[src.name, snap], \
            f'clone {c}: data does not match snapshot {snap} of {src}'

    def assert_clone_attrs(self, c, src):
        """
        The clone has the attributes of its source (those of the snapshot cloned
        being the same), data pool included, as the old ceph-mgr reported them.
        Not checked for a source without them recorded (e.g., one removed with
        retained snapshots, which `fs subvolume info` doesn't report them for).
        """
        if not src.recorded_info:
            return
        info = c.info()
        expected = {k: src.recorded_info.get(k) for k in CLONE_INFO_KEPT}
        actual = {k: info.get(k) for k in CLONE_INFO_KEPT}
        for d in (expected, actual):
            d['mode'] &= 4095
        diff = self.diff(expected, actual)
        assert not diff, (
            f'clone {c}: attributes differ from source {src} '
            f'(expected, actual): {diff}'
        )

    def assert_clones_pending(self):
        for c in self.clones:
            state = self.clone_state(c)
            copied = self.count_files(c.rel_data_path)
            log.info(f'clone {c}: state = {state}, copied {copied}')
            assert state == 'pending' and copied == 0, (
                f'clone {c} was not held pending '
                f'(state = {state}, copied {copied})'
            )

    def trash_entries(self):
        out = self.admin_mount.get_shell_payload_stdout(
            f'test -d {TRASH_DIR} && find {TRASH_DIR} '
            f'-mindepth 1 -maxdepth 1 | wc -l || echo 0', sudo=True
        )
        return int(out.strip())


    # ----- groups -----

    def assert_groups(self):
        """Groups created with GRP_* attrs still have them (vs recorded)."""
        for g in self.grps.values():
            if g.with_attrs:
                g.assert_info()

    def record_groups(self):
        for g in self.grps.values():
            if g.with_attrs:
                g.record_info()


    # ----- auth / eviction -----

    def pre_v3_authorize(self, sv, auth_id):
        if sv.pre_version == 2:
            return sv.authorize(auth_id, access_level='rw', rotate_aes=True)
        return sv.custom_subvol_auth(
            auth_id, sv.attrs.pool, namespace=sv.namespace, rotate_aes=True
        )

    @staticmethod
    def authorized_ids(sv):
        return {k for e in sv.authorized_list() for k in e}

    @staticmethod
    def mgr_auth_ids(io_svs, evict, i, post=False):
        """
        Auth IDs authorized for IO subvolume i through ceph-mgr (with
        `fs subvolume authorize`): those of the client (v2 only, v1 credentials
        being made by hand), of the extra session (if any), and the client's
        new one (post auto-upgrade).
        """
        sv = io_svs[i]
        ids = set()
        if sv.pre_version == 2:
            ids.add(f'svio{i}')
        if sv.name in evict:
            ids.add(evict[sv.name]['auth_id'])
        if post:
            ids.add(f'svio{i}new')
        return ids

    def assert_authorized(self, post=False):
        for i, sv in enumerate(self.io_svs):
            if (
                sv.pre_version == 1
                and (not self.snaps.get(sv.name))
                and (not post)
            ):
                continue
            ids = self.authorized_ids(sv)
            expected = self.mgr_auth_ids(self.io_svs, self.evict, i, post)
            assert ids == expected, \
                f'{sv}: authorized_list = {ids}, expected {expected}'

    def sessions(self, auth_id):
        """
        Return the roots of the sessions of auth_id across all active ranks.
        """
        out = self.manager.get_ceph_cmd_stdout(
            f'fs get {VOLNAME} --format=json'
        )
        max_mds = loads(out)['mdsmap']['max_mds']
        roots = []
        for rank in range(max_mds):
            out = self.manager.get_ceph_cmd_stdout(
                f'tell mds.{VOLNAME}:{rank} client ls --format=json'
            )
            for session in loads(out):
                md = session.get('client_metadata', {})
                if md.get('entity_id') == auth_id:
                    roots.append(md.get('root'))
        return roots

    def fuse_mount(self, auth_id, keyring_path, root, mnt, check_status=True):
        remote = self.admin_mount.client_remote
        remote.run(args=['mkdir', '-p', mnt])
        p = remote.run(
            args=['sudo', 'timeout', '300', 'ceph-fuse', '-c',
                  '/etc/ceph/ceph.conf', '--id', auth_id, '-k', keyring_path,
                  '-r', f'/{root}', mnt],
            check_status=check_status,
        )
        return p.exitstatus

    def fuse_umount(self, mnt, auth_id=None):
        """
        Unmount an extra session's mount cleanly, so that ceph-fuse closes its
        session. A killed ceph-fuse leaves its session (and the caps it holds,
        e.g. on files the IO clients write) behind until the MDS autocloses it
        (after 300s). So, if it does not go away, evict its session (by
        auth_id).
        """
        remote = self.admin_mount.client_remote
        pattern = f'[c]eph-fuse.*{mnt}'
        remote.run(args=['sudo', 'umount', mnt], check_status=False)

        def gone():
            p = remote.run(args=['pgrep', '-f', pattern],
                            check_status=False)
            return p.exitstatus != 0

        try:
            self.wait_for(f'ceph-fuse at {mnt} to exit', gone, timeout=60)
        except Exception:
            log.warning(
                f'ceph-fuse at {mnt} did not exit after unmount, killing it'
            )
            remote.run(args=['sudo', 'umount', '-l', mnt], check_status=False)
            remote.run(
                args=['sudo', 'pkill', '-KILL', '-f', pattern],
                check_status=False,
            )
            if auth_id:
                self.evict_sessions(auth_id)
        remote.run(args=['rmdir', mnt], check_status=False)

    def evict_sessions(self, auth_id):
        p = self.manager.run_ceph_cmd(
            f'fs get {VOLNAME} --format=json', check_status=False,
            stdout=StringIO()
        )
        max_mds = (
            loads(p.stdout.getvalue())['mdsmap']['max_mds']
            if p.exitstatus == 0
            else 1
        )
        for rank in range(max_mds):
            self.manager.run_ceph_cmd(
                (f'tell mds.{VOLNAME}:{rank} client evict '
                 f'client_metadata.entity_id={auth_id}'),
                check_status=False,
            )

    def cleanup_evict_mounts(self):
        for e in self.evict.values():
            self.fuse_umount(e['mnt'], e['auth_id'])

    def verify_deauthorize_evict(self, i, path):
        """
        After auto-upgrade, deauthorizing the auth ID of the extra session must
        revoke its access to the subvolume (both the pre-v3 and v3 paths), and
        evicting it must evict the session, mounted at the pre-v3 data dir.
        """
        sv = self.io_svs[i]
        e = self.evict.get(sv.name)
        if not e:
            return
        auth_id, remote = (e['auth_id'], self.admin_mount.client_remote)
        roots = set(self.sessions(auth_id))
        assert roots == {
            f"/{e['root']}"
        }, f'{sv}: sessions of {auth_id}: {roots}'
        remote.run(args=[
            'sudo', 'timeout', '300', 'stat',
            f"{e['mnt']}/{BOUNDARY_FILE}",
        ])
        sv.deauthorize(auth_id)
        ids = self.authorized_ids(sv)
        assert auth_id not in ids, (
            f'{sv}: {auth_id} still in authorized_list {ids}')
        p = self.manager.run_ceph_cmd(
            f'auth get client.{auth_id} --format=json', check_status=False,
            stdout=StringIO()
        )
        if p.exitstatus == 0:
            mds_caps = loads(p.stdout.getvalue())[0]['caps'].get('mds', "")
            for root in (e['root'], path):
                assert f'path=/{root}' not in mds_caps, (
                    f'{sv}: deauthorized {auth_id} has caps '
                    f'for /{root}: {mds_caps}'
                )
        sv.evict(auth_id)
        self.wait_for(
            f'sessions of {auth_id} to be evicted',
            lambda: not self.sessions(auth_id), timeout=120
        )
        self.fuse_umount(e['mnt'], auth_id)
        rc = self.fuse_mount(
            auth_id, e['keyring'], path, e['mnt'], check_status=False
        )
        if rc == 0:
            self.fuse_umount(e['mnt'], auth_id)
        assert rc != 0, f'{sv}: deauthorized {auth_id} could mount /{path}'
        self.fuse_umount(e['mnt'], auth_id)
        del self.evict[sv.name]


    # ----- subvol verification -----

    def assert_pre_v3_layout(self, sv, strict=False):
        """
        The subvolume is in its pre-v3 (v1/v2) layout and untouched by any
        (failed) auto-upgrade attempt.

        ceph-mgr has long been upgrading (the metadata of) v1 subvolumes without
        snapshots to v2 on access, the layout being the same. Unless strict,
        such a v1 subvolume may be either.
        """
        ftype = self.admin_mount.get_shell_payload_stdout(
            f"stat -c %F {sv.gen_base_path().lstrip('/')}/.meta", sudo=True
        ).strip()
        assert ftype == 'regular file', f'{sv}: .meta is a {ftype}'
        meta = self.read_meta(sv)
        version = meta.get('GLOBAL', 'version')
        expected = {str(sv.pre_version)}

        if sv.pre_version == 1 and (not strict) and \
           not self.snaps.get(sv.name):
            expected.add('2')
        assert version in expected, \
            f'{sv}: version = {version}, expected {expected}'

        path = meta.get('GLOBAL', 'path')
        assert path == f'/{sv.rel_data_path}', f'{sv}: meta path = {path}'
        out = self.admin_mount.get_shell_payload_stdout(
            f"test -d {sv.rel_data_path} && echo yes; "
            f"test -e {sv.gen_base_path().lstrip('/')}/roots "
            f"&& echo yes || echo no", sudo=True
        )
        assert out.split() == ['yes', 'no'], (
            f'{sv}: half-upgraded subvolume '
            f'(v2 dir, roots dir present?: {out.split()})'
        )

    def assert_pre_v3(self, sv, attrs=True):
        """
        The subvolume is still v1/v2 and subvolume commands on it work as usual.
        Its attributes are checked against those it was created with, unless
        attrs is False (e.g., for a clone, which gets those of its source).
        """
        path = sv.getpath()
        assert path == f'/{sv.rel_data_path}', f'{sv}: getpath returned {path}'
        info = sv.info()
        assert info['path'] == f'/{sv.rel_data_path}', f'{sv}: info = {info}'
        self.assert_snaps(sv)
        self.assert_pre_v3_layout(sv)
        if attrs:
            self.assert_attrs(sv, sv.rel_data_path)

    def assert_attrs(self, sv, path):
        """
        The subvolume (whose data dir is at path) has the attributes it was
        created with: as the file system has them on its data dir (compared with
        those of its pre-v3 data dir at the end of setup), as reported by
        `fs subvolume info` (also compared with what the old ceph-mgr reported,
        if it could be queried), and its user metadata.
        """
        if sv.fs_attrs is not None:
            diff = self.diff(sv.fs_attrs, self.fs_attrs(path))
            assert not diff, (
                f'{sv}: data dir attributes changed on {path} '
                f'(expected, actual): {diff}'
            )
        info = sv.info()
        log.info(f'{sv}: info = {info}')
        expected = sv.expected_info()
        if sv.recorded_info:
            expected.update({k: sv.recorded_info.get(k) for k in INFO_KEPT})
            if sv.pre_version == 2:
                expected['features'] = sv.recorded_info.get('features')
        actual = {k: info.get(k) for k in expected}
        for d in (expected, actual):
            d['mode'] &= 4095
        diff = self.diff(expected, actual)
        assert not diff, f'{sv}: attributes changed (expected, actual): {diff}'
        metadata = sv.metadata_ls()
        expected = sv.attrs.metadata or {}
        assert metadata == expected, (
            f'{sv}: metadata = {metadata}, expected {expected}')

    def fs_attrs(self, path):
        """
        Return the attributes of a data dir as the file system has them: owner
        and mode, the layout and quota vxattrs (empty if not set), and all the
        user xattrs and POSIX ACLs (hex encoded). Times are left out, as are
        security.* xattrs (e.g., SELinux labels), which users don't set.
        """
        vxattrs = "".join(
            (
                f'echo "{x}=$(getfattr --only-values -n {x} '
                f'{path} 2>/dev/null)"\n'
                for x in FS_VXATTRS
            )
        )
        out = self.admin_mount.get_shell_payload_stdout(
            f'stat -c "%u %g %a" {path}\n'
            f'{vxattrs}'
            f'getfattr -d -m - -e hex --absolute-names {path}\n', sudo=True
        )
        lines = out.splitlines()
        uid, gid, mode = lines[0].split()
        attrs = dict(uid=uid, gid=gid, mode=mode)
        for line in lines[1:]:
            name, sep, val = line.partition('=')
            if sep and (
                name in FS_VXATTRS or name.startswith(('user.', 'system.'))
            ):
                attrs[name] = val
        return attrs

    def record_fs_attrs(self, sv):
        """
        Record the attributes of the pre-v3 data dir as the file system has
        them, which must match the helper's create-option / hand-set fields.
        """
        attrs = self.fs_attrs(sv.rel_data_path)
        log.info(f'{sv}: data dir attributes = {attrs}')
        expected = sv.expected_fs_attrs()
        diff = {
            k: (v, attrs.get(k)) for k,
            v in expected.items() if attrs.get(k) != v
        }
        assert not diff, f'{sv}: data dir attributes (expected, actual): {diff}'
        sv.fs_attrs = attrs

    def probe_boundary(self, sv, path):
        """
        Hard link a file in the data dir (at path) to the subvolume group dir,
        the subvolume dir, and (for v3) the incarnation dir, returning whether
        each is allowed ('ok') or crosses a subvolume boundary ('EXDEV'), so as
        to find where the subvolume is marked (ceph.dir.subvolume).
        """
        targets = {
            'group': sv.gen_base_path().lstrip('/').rsplit('/', 1)[0],
            'subvolume': sv.gen_base_path().lstrip('/'),
        }
        if path.endswith('/mnt'):
            targets['incarnation'] = path.rsplit('/', 1)[0]
        result = {}
        for what, d in targets.items():
            dst = f'{d}/{BOUNDARY_FILE}.{sv.name}.link'
            out = self.admin_mount.get_shell_payload_stdout(
                f'ln {path}/{BOUNDARY_FILE} {dst} 2>&1 && '
                f'rm -f {dst} && echo ok || true', sudo=True
            ).strip()
            if out != 'ok':
                assert 'cross-device' in out, f'{sv}: ln to {d}: {out}'
                out = 'EXDEV'
            result[what] = out
        log.info(f'{sv}: subvolume boundary probe from {path}: {result}')
        return result

    def trigger_subvol_auto_upgrade(self, sv):
        """
        First mgr open of a subvolume nothing else has opened since the MDS
        was upgraded. getpath performs the auto-upgrade.
        """
        return self.open_as_v3(sv)

    def open_as_v3(self, sv):
        """
        getpath and rewrap sv as a SubvolV3Helper, repointing park inventories.
        The subvolume is already v3: either created that way, or upgraded when
        the clone worker (or another command) opened it. getpath returns the
        path; it is not the auto-upgrade.

        Returns (v3_helper, absolute getpath).
        """
        if isinstance(sv, SubvolV3Helper):
            v3_path = sv.getpath()
            if sv.uuid is None:
                sv.set_uuid_from_path(v3_path)
            if not sv.get_incar(sv.uuid):
                sv.add_incar(sv.uuid)
            return (sv, v3_path)
        assert isinstance(sv, (SubvolV1Helper, SubvolV2Helper)), type(sv)
        if sv.rel_data_path:
            sv.set_uuid_from_data_path(sv.rel_data_path)
        v3_path = sv.getpath()
        sv.set_uuid_from_path(v3_path)
        sv.snap_names = list(self.snaps.get(sv.name, []))
        if sv.retained_snaps:
            sv.retained = True
        v3 = SubvolV3Helper(subvol=sv)
        self.copy_suite_attrs(sv, v3)
        for name in ('io_svs', 'no_io_svs', 'clones', 'purges', 'retained'):
            lst = getattr(self, name)
            for i, x in enumerate(lst):
                if x is sv:
                    lst[i] = v3
        if self.src is sv:
            self.src = v3
        self.late_clones = [
            (v3 if c is sv else c, v3 if s is sv else s, snap)
            for c, s, snap in self.late_clones
        ]
        for w in self.writers:
            if getattr(w, 'sv', None) is sv:
                w.sv = v3
        return (v3, v3_path)

    @staticmethod
    def mark_retained(sv):
        sv.retained_snaps = True
        if not isinstance(sv, SubvolV3Helper):
            sv.retained = True

    def assert_retained(self, sv, upgraded=False):
        """
        The subvolume, removed with --retain-snapshots, is listed (with its
        snapshots) and reported as such.
        """
        info = sv.info()
        assert info.get('state') == STATE_RETAINED, f'{sv}: info = {info}'
        names = {s['name'] for s in sv.ls()}
        assert sv.name in names, f'{sv}: not in subvolume ls: {names}'
        self.assert_snaps(sv, upgraded)

    def assert_retained_pre_v3(self, sv):
        """
        The subvolume, removed with --retain-snapshots, is still v2 (its data
        dir gone, its snapshots in place), and is reported as such.
        """
        ftype = self.admin_mount.get_shell_payload_stdout(
            f"stat -c %F {sv.gen_base_path().lstrip('/')}/.meta", sudo=True
        ).strip()
        assert ftype == 'regular file', f'{sv}: .meta is a {ftype}'
        glob = dict(self.read_meta(sv).items('GLOBAL'))
        assert (glob.get('version'), glob.get('state'), glob.get('path')) == \
                ('2', STATE_RETAINED, ""), \
            f'{sv}: meta = {glob}'
        out = self.admin_mount.get_shell_payload_stdout(
            f"test -e {sv.rel_data_path} && echo yes || echo no; "
            f"test -e {sv.gen_base_path().lstrip('/')}/roots "
            f"&& echo yes || echo no", sudo=True)
        assert out.split() == ['no', 'no'], \
            f'{sv}: data dir, roots dir present?: {out.split()}'

        for snap in self.snaps[sv.name]:
            path = sv.pre_v3_snap_path(snap)
            out = self.admin_mount.get_shell_payload_stdout(
                f'test -d {path} && echo yes || echo no', sudo=True).strip()
            assert out == 'yes', f'{sv}: retained snapshot {snap} not at {path}'
        self.assert_retained(sv)

    def assert_retained_pre_v3_or_v3(self, sv):
        """
        With only MGR upgraded, a subvolume removed with --retain-snapshots
        may already have been upgraded to v3. Unlike other v2 subvolumes, its
        auto-upgrade isn't deferred until MDS is upgraded: it has no data dir
        to set the prevpath xattr on, which is what an old MDS rejects.
        """
        ftype = self.admin_mount.get_shell_payload_stdout(
            f"stat -c %F {sv.gen_base_path().lstrip('/')}/.meta", sudo=True
        ).strip()
        if ftype == 'regular file':
            self.assert_retained_pre_v3(sv)
        else:
            self.assert_retained_v3_layout(sv)
            self.assert_retained(sv, upgraded=True)

    def assert_retained_v3_layout(self, sv):
        """
        The subvolume, removed with --retain-snapshots before auto-upgrade, has
        been upgraded to v3 as a retained incarnation with the v2 UUID.
        """
        base = sv.gen_base_path().lstrip('/')
        link = self.admin_mount.get_shell_payload_stdout(
            f'readlink {base}/.meta', sudo=True).strip()
        assert link == f'.meta.{sv.uuid}', f'{sv}: .meta -> {link}'
        glob = dict(self.read_meta(sv).items('GLOBAL'))
        assert (glob.get('version'), glob.get('state')) == \
                ('3', STATE_RETAINED), \
            f'{sv}: meta = {glob}'
        incar = f'{base}/roots/{sv.uuid}'
        out = self.admin_mount.get_shell_payload_stdout(
            f"test -d {incar}/.retained && echo yes || echo no; "
            f"test -e {incar}/mnt && echo yes || echo no", sudo=True)
        assert out.split() == ['yes', 'no'], \
            f'{sv}: .retained, mnt dir present?: {out.split()}'

    def verify_retained(self, sv, clone=None):
        """
        After auto-upgrade: the retained snapshot can still be cloned (into
        clone, if given), and removing it, the last one, removes the subvolume.
        Takes the park for snaps mutation and open_as_v3 repoint.
        """
        self.assert_retained(sv, upgraded=True)
        base = sv.gen_base_path().lstrip('/')
        log.info(
            f'{sv}: after auto-upgrade:\n'
            + self.admin_mount.get_shell_payload_stdout(
                f'ls -la {base} {base}/roots 2>&1 || true; cat {base}/.meta',
                sudo=True))
        self.assert_retained_v3_layout(sv)
        if clone:
            self.clone(sv, SNAPNAME, clone)
            self.wait_for_clone(clone)
            v3, v3_path = self.open_as_v3(clone)
            self.assert_clone_data(
                clone, sv, SNAPNAME,
                path=v3.verify_subvol(v3_path, old_data_path=v3.rel_data_path))
            self.assert_pending_clones(sv, SNAPNAME, 'no')
        sv.snap_rm(SNAPNAME)
        self.snaps[sv.name].discard(SNAPNAME)
        assert not sv.exists(), \
            f'{sv}: still exists after removing its last snapshot'
        names = {s['name'] for s in sv.ls()}
        assert sv.name not in names, f'{sv}: still listed: {names}'


    # ----- admin utils -----

    def wait_for(self, desc, pred, timeout, sleep=5):
        with safe_while(
            sleep=sleep, tries=max(1, timeout // sleep),
            action=desc) as proceed:
            while proceed():
                if pred():
                    return

    def set_mgr_config_and_wait(self, name, value):
        self.manager.run_ceph_cmd(f'config set mgr mgr/volumes/{name} {value}')
        sleep(5)

    def count_files(self, path):
        out = self.admin_mount.get_shell_payload_stdout(
            (f'test -d {path} && find {path} -type f | '
             f'wc -l || echo 0'), sudo=True
        )
        return int(out.strip())

    def read_meta(self, sv, meta='.meta'):
        out = self.admin_mount.get_shell_payload_stdout(
            f"cat {sv.gen_base_path().lstrip('/')}/{meta}", sudo=True)
        cp = ConfigParser()
        cp.read_string(out)
        return cp

    def ops(self):
        """SubvolOpsHelper bound to the cluster manager
        (group/clone plumbing)."""
        return SubvolOpsHelper(self.manager)

    @staticmethod
    def diff(expected, actual):
        """
        Return {key: (expected, actual)} for each key whose values differ.
        """
        return {
            k: (expected.get(k), actual.get(k))
            for k in sorted(expected.keys() | actual.keys())
            if expected.get(k) != actual.get(k)
        }

    def manifest(self, path):
        return self.admin_mount.get_shell_payload_stdout(
            f'cd {path} && find . -type f -print0 | '
            f'sort -z | xargs -0 -r md5sum', sudo=True
        )

    def populate(self, path, nfiles, files_per_dir=100):
        ndirs = max(1, nfiles // files_per_dir)
        self.admin_mount.get_shell_payload_stdout(
            dedent(f'''\
                set -e
                cd {path}
                for d in $(seq 1 {ndirs}); do
                    mkdir -p d.$d
                    for f in $(seq 1 {files_per_dir}); do
                        head -c 4096 /dev/urandom > d.$d/f.$f
                    done
                done
                '''),
            timeout=3600, sudo=True
        )

    @staticmethod
    def copy_suite_attrs(src, dst):
        for attr in (
            'data_path', 'recorded_info', 'fs_attrs', 'pre_version',
            'retained_snaps', 'io_nsnaps', 'attrs', 'namespace',
            'clone_src_name', 'clone_snap'
        ):
            if hasattr(src, attr):
                setattr(dst, attr, getattr(src, attr))


    # ----- post-upgrade -----

    def release_pending_clones(self):
        """
        Let the clones held pending (by CLONE_DELAY) start, once no more
        ceph-mgr restarts are expected: a clone that is being copied when
        ceph-mgr restarts fails with EEXIST when the next ceph-mgr resumes it
        (cptree() in cephfs.pyx doesn't allow existing dirs), which isn't
        what this suite tests.

        The cloner sleeps for snapshot_clone_delay, as it was when it picked a
        clone up, so resetting the delay doesn't wake clones picked up
        already. Fail ceph-mgr over to have them picked up again.
        """
        if self.clones_released:
            return
        self.set_mgr_config_and_wait('snapshot_clone_delay', 0)
        self.manager.run_ceph_cmd('mgr fail')
        self.manager.wait_for_mgr_available(timeout=300)

        def volumes_ready():
            p = self.manager.run_ceph_cmd(
                f'fs subvolume ls {VOLNAME}', check_status=False,
                stdout=StringIO())
            return p.exitstatus == 0
        self.wait_for('volumes module after mgr failover', volumes_ready,
                      timeout=300)
        self.clones_released = True

    def assert_upgrade_deferred_while_cloning(self):
        """
        Auto-upgrade is skipped and deferred for a clone that hasn't completed
        and for a v1 subvolume whose snapshot is being cloned (v1 snapshots
        would move with auto-upgrade). Whether clones are still in flight by
        now depends on timing; those that are get checked.

        Clone state is re-read after the check: states only move forward, so a
        clone still in flight then was in flight during the check too.
        """
        in_flight = ('pending', 'in-progress')
        for c in self.clones:
            if self.clone_state(c) not in in_flight:
                log.info(f'clone {c}: not in flight, deferral not checked')
                continue

            src = self.find_subvol(c.clone_src_name)
            if src.pre_version == 1:
                # attempts auto-upgrade of the source
                path = src.getpath()
                if self.clone_state(c) in in_flight:
                    assert path == f'/{src.rel_data_path}', \
                        f'{src}: getpath returned {path} while cloning'
                    self.assert_pre_v3_layout(src)

            # "fs clone status" would upgrade the clone if it completes
            # meanwhile, only check its layout.
            try:
                self.assert_pre_v3_layout(c)
                err = None
            except AssertionError as e:
                err = e
            if err and self.clone_state(c) in in_flight:
                raise err

    def post_upgrade(self):
        self.poll_progress()
        self.set_mgr_config_and_wait('pause_purging', 'false')

        # clones first: auto-upgrade of their (v1) sources is deferred till
        # cloning is over.
        self.release_pending_clones()
        self.assert_upgrade_deferred_while_cloning()

        def upgrade_verify_path(c):
            v3, v3_path = self.open_as_v3(c)
            return v3.verify_subvol(v3_path, old_data_path=v3.rel_data_path)

        self.wait_for_clones(upgrade_verify_path)

        for w in self.writers:
            sv = w.sv
            v3, v3_path = self.trigger_subvol_auto_upgrade(sv)
            self.assert_attrs(
                sv, v3.verify_subvol(v3_path, old_data_path=v3.rel_data_path))
            w.poll_progress(20)
        self.assert_authorized()

        for c, src, snap in self.late_clones:
            v3, v3_path = self.trigger_subvol_auto_upgrade(c)
            self.assert_clone_data(
                c, src, snap,
                path=v3.verify_subvol(v3_path, old_data_path=v3.rel_data_path))
            self.assert_clone_attrs(c, src)

        for sv in [self.src] + self.no_io_svs:
            v3, v3_path = self.trigger_subvol_auto_upgrade(sv)
            self.assert_attrs(
                sv, v3.verify_subvol(v3_path, old_data_path=v3.rel_data_path))
        self.assert_groups()

        fresh = self._new_helper('subvol_fresh_v3', 'group_io', 3)
        fresh.create(default_mode=False)
        v3, v3_path = self.open_as_v3(fresh)
        fresh_path = v3.verify_subvol(v3_path, old_data_path=v3.rel_data_path)
        self.admin_mount.get_shell_payload_stdout(
            f'touch {fresh_path}/{BOUNDARY_FILE}', sudo=True)
        expected = self.probe_boundary(fresh, fresh_path)
        for sv in self.pre_v3_svs:
            probe = self.probe_boundary(sv, sv.getpath().lstrip('/'))
            assert probe == expected, (
                f'{sv}: subvolume boundary {probe}, '
                f'expected {expected} (as for v3)'
            )

        late = [c for c, _, _ in self.late_clones]
        for sv in self.pre_v3_svs + self.clones + late:
            self.assert_snaps(sv, upgraded=True)
            self.snap_create(sv, SNAP_V3)
            self.assert_snaps(sv, upgraded=True)
        io_src = self.io_svs[-1]
        assert io_src.io_nsnaps >= 1, f'{io_src}: need a pre-v3 snap to clone'
        io_snap = f'snap_v{io_src.pre_version}_{io_src.io_nsnaps - 1}'
        for c, src, snap in [
            (self._new_helper('subvol_clone_post_0', None, 3),
             self.src, SNAPNAME),
            (self._new_helper('subvol_clone_post_1', 'group_clone', 3),
             self.src, SNAPNAME_2),
            (self._new_helper('subvol_clone_post_2', 'group_clone', 3),
             io_src, io_snap),
        ]:
            self.clone(src, snap, c)
            self.wait_for_clone(c)
            v3, v3_path = self.open_as_v3(c)
            self.assert_clone_data(
                c, src, snap,
                path=v3.verify_subvol(v3_path, old_data_path=v3.rel_data_path))
            self.assert_clone_attrs(c, src)
        for snap in (SNAPNAME, SNAPNAME_2):
            self.assert_pending_clones(self.src, snap, 'no')
        self.assert_pending_clones(io_src, io_snap, 'no')
        self.wait_for('purges to finish', lambda: self.trash_entries() == 0,
                      timeout=1800, sleep=10)
        for sv in self.purges:
            assert not sv.exists(), f'purged subvolume {sv} still exists'
        self.verify_retained(self.retained[0],
            self._new_helper('subvol_clone_post_retained', 'group_clone', 3),
        )
        self.verify_retained(self.retained[1])
        self.wait_for('subvolumes with retained snapshots to be purged',
                      lambda: self.trash_entries() == 0, timeout=1800, sleep=10)
        for w in self.writers:
            sv = w.sv
            written = w.stop()
            path = sv.getpath().lstrip('/')
            found = self.count_files(f'{path}/user-bg-io')
            log.info(
                f'{sv}: writer wrote {written} files, found {found} at {path}'
            )
            assert found == written, (
                f'{sv}: wrote {written} files, found {found}')
        for i, w in enumerate(self.writers):
            sv, mount = (w.sv, w.mount)
            path = sv.getpath().lstrip('/')
            self.remount_and_verify(
                w, path, mount.client_id,
                client_keyring_path=mount.client_keyring_path
            )
            auth_id = f'svio{i}new'
            keyring = sv.authorize(auth_id, access_level='rw', rotate_aes=True)
            out = self.manager.get_ceph_cmd_stdout(
                f'auth get client.{auth_id} --format=json'
            )
            mds_caps = loads(out)[0]['caps']['mds']
            assert f'path=/{path}' in mds_caps, (
                f'{sv}: caps of client.{auth_id} not for the v3 path: '
                f'{mds_caps}')
            self.remount_and_verify(w, path, auth_id, client_keyring=keyring)
        self.assert_authorized(post=True)
        for i, sv in enumerate(self.io_svs):
            self.verify_deauthorize_evict(i, sv.getpath().lstrip('/'))
        self.ops().ls(VOLNAME)


def _kill_writers_on_failure(func):
    """
    Writers left running (in the subvolume mounts) make the client mounts
    fail to unmount on teardown, as do the extra (ceph-fuse) sessions'
    mounts the test dir removal.
    """

    @wraps(func)
    def wrapper(ctx, config):
        try:
            return func(ctx, config)
        except Exception:
            try:
                p = _park(ctx)
                p.kill_writers()
            except Exception:
                log.exception('failed to kill writers')
            try:
                p = _park(ctx)
                p.cleanup_evict_mounts()
            except Exception:
                log.exception('failed to unmount extra sessions')
            raise

    return wrapper


@contextmanager
def setup(ctx, config):
    """
    On the old release: create mixed v1/v2 subvolumes, start writers, hold
    clones pending and pause purges. Yields while the suite upgrades; tears
    down writers and extra sessions on exit.

    Example::

        tasks:
        - cephfs_volumes_upgrade.setup:
            io_clients: [client.v2_attr_all, client.v1_attr_all,
                         client.v2_attr_group, client.v1_attr_group]
            admin_client: client.fsadmin
    """
    config = dict(config or {})
    overrides = ctx.config.get('overrides', {})
    misc.deep_merge(config, overrides.get('cephfs_volumes_upgrade', {}))
    p = SubvolOrch.from_ctx(ctx, config)
    ctx[PARK_KEY] = p
    try:
        p.setup()
        yield
    finally:
        p.teardown()


@_kill_writers_on_failure
def check_io(ctx, config):
    """Verify that the subvolume clients are still doing IO."""
    _park(ctx).poll_progress()


@_kill_writers_on_failure
def verify_after_mgr_upgrade(ctx, config):
    """
    After a mgr-first upgrade (MDS still old): auto-upgrade cannot set
    ceph.dir.subvolume.prevpath. Verify v1/v2 keep working -- IO, commands,
    clones and purges -- before the rest of the cluster is upgraded.
    """
    p = _park(ctx)
    p.poll_progress()
    for sv in p.pre_v3_svs:
        p.assert_pre_v3(sv)
    p.assert_groups()
    p.assert_authorized()
    p.pre_v3_snap_create(p.src, SNAP_MGR_ONLY)
    p.assert_pre_v3(p.src)
    p.set_mgr_config_and_wait('pause_purging', 'false')
    p.wait_for(
        'purges to finish with old MDS', lambda: p.trash_entries() == 0,
        timeout=1800, sleep=10
    )
    for sv in p.purges:
        assert not sv.exists(), f'purged subvolume {sv} still exists'

    def verify(c):
        # attributes are checked against the source's by wait_for_clones()
        p.assert_pre_v3(c, attrs=False)
        return c.rel_data_path

    # ceph-mgr is upgraded already, upgrading the rest of the cluster won't
    # restart it.
    p.release_pending_clones()
    p.wait_for_clones(verify)
    for sv in p.retained:
        p.assert_retained_pre_v3_or_v3(sv)
    for spec in p.subvol_late_clones:
        p.create_late_clones(spec, p.src, SNAPNAME_2)
    for snap in (SNAPNAME, SNAPNAME_2):
        SubvolOrch.assert_pending_clones(p.src, snap, 'no')
    for sv in p.io_svs:
        p.assert_pre_v3(sv)
    p.poll_progress()


@_kill_writers_on_failure
def post_upgrade(ctx, config):
    """
    Whole cluster upgraded: verify auto-upgrade while clients do IO, that
    clones and purges finish, and that pre- and post-upgrade snapshots list.
    """
    p = _park(ctx)
    p.post_upgrade()
