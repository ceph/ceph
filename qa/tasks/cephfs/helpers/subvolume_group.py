'''
Helper for one CephFS subvolume group (fs subvolumegroup).
'''
from logging import getLogger

from tasks.cephfs.helpers.subvolumes import SubvolOpsHelper

log = getLogger(__name__)


class SubvolGroupHelper(SubvolOpsHelper):
    '''
    Helper for one subvolume group (fs subvolumegroup).
    '''

    # `fs subvolumegroup info` fields compared against a recorded baseline
    INFO_KEPT = ('uid', 'gid', 'mode', 'data_pool', 'bytes_quota', 'created_at')

    def __init__(self, mon_manager, volname, name):
        super().__init__(mon_manager)
        self.volname = volname
        self.name = name
        # Optional create options (same idea as SubvolBase).
        self.size = None
        self.uid = 0
        self.gid = 0
        self.mode = None
        self.pool = None
        self.recorded_info = None
        self.created = False

    def __str__(self):
        return self.name

    @property
    def with_attrs(self):
        """True if create options were set (non-default group)."""
        return self.size is not None or self.mode is not None or \
            self.pool is not None

    def build_create_opts(self):
        parts = []
        if self.size is not None:
            parts.append(f'--size {self.size}')
        if self.pool is not None:
            parts.append(f'--pool_layout {self.pool}')
        if self.mode is not None:
            parts.append(f'--mode {self.mode:o}')
            parts.append(f'--uid {self.uid}')
            parts.append(f'--gid {self.gid}')
        return (' ' + ' '.join(parts)) if parts else ''

    def create(self):
        assert not self.created, f'group {self.name} already created'
        opts = self.build_create_opts()
        super().group_create(self.volname, self.name, opts)
        self.created = True

    def info(self):
        return super().group_info(self.volname, self.name)

    def record_info(self):
        """Snapshot current group info into self.recorded_info."""
        self.recorded_info = self.info()

    def expected_info(self):
        expected = dict(uid=self.uid, gid=self.gid)
        if self.mode is not None:
            expected['mode'] = self.mode
        if self.pool is not None:
            expected['data_pool'] = self.pool
        if self.size is not None:
            expected['bytes_quota'] = self.size
        return expected

    def assert_info(self):
        """
        Current group info matches create-option attrs and, if recorded,
        INFO_KEPT fields from record_info().
        """
        info = self.info()
        log.info(f'group {self.name}: info = {info}')
        expected = self.expected_info()
        if self.recorded_info:
            expected.update({k: self.recorded_info.get(k)
                             for k in self.INFO_KEPT})
        actual = {k: info.get(k) for k in expected}
        for d in (expected, actual):
            if 'mode' in d and d['mode'] is not None:
                d['mode'] &= 0o7777
        diff = {k: (expected.get(k), actual.get(k))
                for k in sorted(expected.keys() | actual.keys())
                if expected.get(k) != actual.get(k)}
        assert not diff, \
            f'group {self.name}: attributes changed (expected, actual): {diff}'

    @classmethod
    def ensure(cls, grps, mon_manager, volname, name, **create_attrs):
        """
        Return the helper for name, creating the group once if needed.
        create_attrs (size, uid, gid, mode, pool) are set before create when
        the group is new; if it already exists with attrs requested, it must
        have been created with attrs.
        """
        want_attrs = bool(create_attrs)
        if name in grps:
            g = grps[name]
            if want_attrs:
                assert g.with_attrs, \
                    f'group {name}: recreated without create attrs'
            return g
        g = cls(mon_manager, volname, name)
        for key, val in create_attrs.items():
            setattr(g, key, val)
        g.create()
        grps[name] = g
        return g
