# NOTE: these tests are not yet compatible with vstart_runner.py.
"""
Tests for the QoS (bandwidth and IOPS control) support of the nfs mgr module:

* cluster level QoS configured with `ceph nfs cluster qos ...`
* cluster level QoS configured through the `cluster_qos_config` of the nfs
  service spec (`ceph orch apply -i`) and `ceph nfs cluster create -i`
* export level QoS configured with `ceph nfs export qos ...` and
  `ceph nfs export apply`
"""
import contextlib
import errno
import json
import logging
import re
from io import BytesIO, StringIO

import yaml

from tasks.mgr.mgr_test_case import MgrTestCase
from teuthology import contextutil
from teuthology.exceptions import CommandFailedError

log = logging.getLogger(__name__)

NFS_POOL_NAME = '.nfs'  # should match mgr_module.py

QOS_TYPES = ['PerShare', 'PerClient', 'PerShare_PerClient']

# (qos_type, combined_rw_bw_ctrl, bandwidth parameters)
BW_CASES = [
    ('PerShare', False, {'max_export_write_bw': '100MiB',
                         'max_export_read_bw': '200MiB'}),
    ('PerClient', False, {'max_client_write_bw': '50MiB',
                          'max_client_read_bw': '60MiB'}),
    ('PerShare_PerClient', False, {'max_export_write_bw': '100MiB',
                                   'max_export_read_bw': '200MiB',
                                   'max_client_write_bw': '50MiB',
                                   'max_client_read_bw': '60MiB'}),
    ('PerShare', True, {'max_export_combined_bw': '300MiB'}),
    ('PerClient', True, {'max_client_combined_bw': '150MiB'}),
    ('PerShare_PerClient', True, {'max_export_combined_bw': '300MiB',
                                  'max_client_combined_bw': '150MiB'}),
]

# qos_type -> IOPS parameters
OPS_CASES = {
    'PerShare': {'max_export_iops': 1000},
    'PerClient': {'max_client_iops': 2000},
    'PerShare_PerClient': {'max_export_iops': 3000, 'max_client_iops': 4000},
}

# what `nfs cluster qos get` returns when QoS is disabled
QOS_DISABLED = {
    'enable_qos': False,
    'enable_bw_control': False,
    'combined_rw_bw_control': False,
    'enable_iops_control': False,
}


def _norm_bw(value):
    """'100MiB' -> '100.0MiB', the format used by `qos get`"""
    m = re.match(r'^(\d+)(KiB|MiB|GiB)$', value)
    assert m, f'unsupported bandwidth format {value}'
    return f'{float(m.group(1))}{m.group(2)}'


def _expected_qos(qos_type, bw=None, ops=None, interval=None):
    """
    Build the expected output of `nfs cluster qos get`.
    :param bw: (combined_rw_bw_ctrl, bandwidth params) if bandwidth control
               is enabled
    :param ops: IOPS params if IOPS control is enabled
    :param interval: cluster QoS message interval if set
    """
    exp = {
        'enable_qos': True,
        'qos_type': qos_type,
        'enable_bw_control': bw is not None,
        'combined_rw_bw_control': bool(bw and bw[0]),
        'enable_iops_control': ops is not None,
    }
    if bw:
        exp.update({k: _norm_bw(v) for k, v in bw[1].items()})
    if ops:
        exp.update(ops)
    if interval:
        exp['cqos_msg_interval'] = interval
    return exp


def _bw_args(bw):
    """CLI arguments for the bandwidth parameters, bw = (combined, params)"""
    combined, params = bw
    args = ['--combined-rw-bw-ctrl'] if combined else []
    for key, value in params.items():
        args += [f'--{key}', str(value)]
    return args


def _ops_args(ops):
    args = []
    for key, value in ops.items():
        args += [f'--{key}', str(value)]
    return args


class NFSQoSTestCase(MgrTestCase):
    CLUSTER_ID = 'test'
    FS_NAME = 'nfs-qos-cephfs'
    PSEUDO_PATH = '/cephfs'

    def setUp(self):
        super(NFSQoSTestCase, self).setUp()
        self._load_module('nfs')
        self.cluster_id = self.CLUSTER_ID
        self.fs_name = self.FS_NAME
        self.pseudo_path = self.PSEUDO_PATH
        self.expected_name = f'nfs.{self.cluster_id}'
        # cleanups run even if setUp of a subclass fails half way, unlike
        # tearDown. They run in reverse order: the cluster is removed first,
        # then the file system.
        self.addCleanup(self._remove_fs)
        self.addCleanup(self._remove_cluster)

    def _remove_cluster(self):
        if self.cluster_id in json.loads(self._nfs_cmd('cluster', 'ls')):
            self._nfs_cmd('cluster', 'rm', self.cluster_id)
            with contextutil.safe_while(sleep=6, tries=10,
                                        _raise=False) as proceed:
                while proceed():
                    if 'No daemons reported' in self._daemons_details():
                        break

    def _remove_fs(self):
        if self.fs_name in [fs['name'] for fs in json.loads(
                self._cmd('fs', 'ls', '--format=json'))]:
            self._cmd('fs', 'volume', 'rm', self.fs_name,
                      '--yes-i-really-mean-it')

    # -- command helpers ---------------------------------------------------

    def _cmd(self, *args):
        return self.get_ceph_cmd_stdout(args)

    def _nfs_cmd(self, *args):
        return self._cmd('nfs', *args)

    def _sys_cmd(self, cmd):
        ret = self.ctx.cluster.run(args=cmd, check_status=False,
                                   stdout=BytesIO(), stderr=BytesIO())
        stdout = ret[0].stdout
        if stdout:
            return stdout.getvalue()

    def _assert_nfs_cmd_fails(self, expected_errno, *args):
        """
        Run `ceph nfs <args>` and check that it fails with expected_errno
        """
        proc = self.run_ceph_cmd(args=['nfs', *args], check_status=False,
                                 stdout=StringIO(), stderr=StringIO())
        self.assertEqual(
            proc.exitstatus, expected_errno,
            f"'ceph nfs {' '.join(args)}' was expected to fail with "
            f"{errno.errorcode[expected_errno]} but returned {proc.exitstatus}")

    # -- cluster helpers ---------------------------------------------------

    def _check_nfs_server_status(self):
        res = self._sys_cmd(['sudo', 'systemctl', 'status', 'nfs-server'])
        if isinstance(res, bytes) and b'Active: active' in res:
            log.info('Disabling NFS')
            self._sys_cmd(['sudo', 'systemctl', 'disable', 'nfs-server',
                           '--now'])

    def _daemons_details(self):
        return self._cmd('orch', 'ps', f'--service_name={self.expected_name}')

    def _daemons_started(self):
        """start times of the nfs daemons, they change when they restart"""
        out = self._cmd('orch', 'ps', f'--service_name={self.expected_name}',
                        '--format=json')
        return sorted(str(d.get('started')) for d in json.loads(out))

    def _wait_nfs_running(self, fail_msg='NFS Ganesha daemons are not running',
                          restarted_from=None):
        """
        Wait for the ganesha daemons to be running. If restarted_from (the
        result of _daemons_started() before the restart) is given, also wait
        for the daemons to have been restarted, so that the old daemons are
        not mistaken for the new ones.
        """
        # ganesha daemons take some time to be (re)deployed
        with contextutil.safe_while(sleep=6, tries=10, _raise=False) as proceed:
            while proceed():
                if 'running' not in self._daemons_details():
                    continue
                if restarted_from is None or \
                        self._daemons_started() != restarted_from:
                    return
        self.fail(fail_msg)

    def _create_cluster(self):
        self._check_nfs_server_status()
        self._nfs_cmd('cluster', 'create', self.cluster_id)
        self._wait_nfs_running('NFS Ganesha cluster deployment failed')

    def _create_cluster_from_file(self, config):
        """`nfs cluster create -i`, config is dumped as yaml"""
        self._check_nfs_server_status()
        self.ctx.cluster.run(
            args=['ceph', 'nfs', 'cluster', 'create', self.cluster_id,
                  '-i', '-'],
            stdin=yaml.safe_dump(config))
        self._wait_nfs_running('NFS Ganesha cluster deployment failed')

    def _delete_cluster(self):
        self._nfs_cmd('cluster', 'rm', self.cluster_id)
        with contextutil.safe_while(sleep=6, tries=10, _raise=False) as proceed:
            while proceed():
                if 'No daemons reported' in self._daemons_details():
                    return
        self.fail('NFS Ganesha cluster could not be deleted')

    def _list_rados_objs(self):
        out = self._sys_cmd(['rados', '-p', NFS_POOL_NAME, '-N',
                             self.cluster_id, 'ls'])
        return out.decode().split() if out else []

    def _read_rados_obj(self, obj):
        out = self._sys_cmd(['rados', '-p', NFS_POOL_NAME, '-N',
                             self.cluster_id, 'get', obj, '-'])
        return out.decode() if out else ''

    def _create_fs(self):
        self._cmd('fs', 'volume', 'create', self.fs_name)
        with contextutil.safe_while(sleep=5, tries=30) as proceed:
            while proceed():
                j = json.loads(self._cmd('orch', 'ls', '-f', 'json',
                                         '--service-name', f'mds.{self.fs_name}'))
                if j and j[0]['status']['running']:
                    break

    def _create_export(self, pseudo_path=None):
        self._nfs_cmd('export', 'create', 'cephfs', '--fsname', self.fs_name,
                      '--cluster-id', self.cluster_id,
                      '--pseudo-path', pseudo_path or self.pseudo_path)

    # -- cluster QoS helpers -----------------------------------------------

    def _qos_get(self, cluster_id=None):
        return json.loads(self._nfs_cmd('cluster', 'qos', 'get',
                                        cluster_id or self.cluster_id))

    def _qos_cmd(self, *args):
        """
        Run a cluster QoS command. Enable/disable/set commands restart the
        nfs daemons, so wait for them to be running again.
        """
        started = self._daemons_started()
        out = self._nfs_cmd('cluster', 'qos', *args)
        self._wait_nfs_running('NFS Ganesha daemons did not come up after a '
                               'QoS config change', restarted_from=started)
        return out

    def _enable_bw(self, qos_type, bw):
        self._qos_cmd('enable', 'bandwidth_control', self.cluster_id,
                      qos_type, *_bw_args(bw))

    def _enable_ops(self, qos_type, ops):
        self._qos_cmd('enable', 'ops_control', self.cluster_id, qos_type,
                      *_ops_args(ops))

    def _disable_bw(self):
        self._qos_cmd('disable', 'bandwidth_control', self.cluster_id)

    def _disable_ops(self):
        self._qos_cmd('disable', 'ops_control', self.cluster_id)

    # -- export QoS helpers (used by the export and data path tests) -------

    def _export_enable_bw(self, bw, pseudo_path=None):
        self._nfs_cmd('export', 'qos', 'enable', 'bandwidth_control',
                      self.cluster_id, pseudo_path or self.pseudo_path,
                      *_bw_args(bw))

    def _export_enable_ops(self, ops, pseudo_path=None):
        self._nfs_cmd('export', 'qos', 'enable', 'ops_control',
                      self.cluster_id, pseudo_path or self.pseudo_path,
                      *_ops_args(ops))

    def _export_disable_bw(self, pseudo_path=None):
        self._nfs_cmd('export', 'qos', 'disable', 'bandwidth_control',
                      self.cluster_id, pseudo_path or self.pseudo_path)

    def _export_disable_ops(self, pseudo_path=None):
        self._nfs_cmd('export', 'qos', 'disable', 'ops_control',
                      self.cluster_id, pseudo_path or self.pseudo_path)

    def _assert_qos(self, expected):
        self.assertDictEqual(self._qos_get(), expected)

    def _assert_bw_fails(self, qos_type, *args, cluster_id=None,
                         expected_errno=errno.EINVAL):
        self._assert_nfs_cmd_fails(
            expected_errno, 'cluster', 'qos', 'enable', 'bandwidth_control',
            cluster_id or self.cluster_id, qos_type, *args)

    def _assert_ops_fails(self, qos_type, *args, cluster_id=None,
                          expected_errno=errno.EINVAL):
        self._assert_nfs_cmd_fails(
            expected_errno, 'cluster', 'qos', 'enable', 'ops_control',
            cluster_id or self.cluster_id, qos_type, *args)


# (qos_type, combined_rw_bw_ctrl) -> bandwidth parameters
BW_PARAMS = {(t, c): p for t, c, p in BW_CASES}


def _half_bw(params):
    """smaller values for the export level, e.g. {'x': '100MiB'} -> {'x': '50MiB'}"""
    return {k: f'{int(v[:-3]) // 2}{v[-3:]}' for k, v in params.items()}


def _half_ops(params):
    return {k: v // 2 for k, v in params.items()}


class TestNFSClusterQoS(NFSQoSTestCase):
    """
    Cluster level QoS configured with `ceph nfs cluster qos ...`
    """

    def setUp(self):
        super(TestNFSClusterQoS, self).setUp()
        self._create_cluster()

    def test_qos_not_configured_by_default(self):
        self._assert_qos({})
        self.assertNotIn(f'qosconf-nfs.{self.cluster_id}',
                         self._list_rados_objs())

    def test_bandwidth_control_all_qos_types(self):
        """
        Enable bandwidth control for every qos type, with and without
        combined read/write bandwidth. Enabling it again switches the qos
        type and replaces the bandwidth parameters.
        """
        for qos_type, combined, params in BW_CASES:
            with self.subTest(qos_type=qos_type, combined=combined):
                self._enable_bw(qos_type, (combined, params))
                self._assert_qos(_expected_qos(qos_type, bw=(combined, params)))
        self._disable_bw()
        self._assert_qos(QOS_DISABLED)

    def test_bandwidth_control_boundary_values(self):
        """128KiB and 100GiB are the lowest and highest allowed bandwidths"""
        self._enable_bw('PerShare', (False, {'max_export_write_bw': '128KiB',
                                             'max_export_read_bw': '100GiB'}))
        self._assert_qos(_expected_qos(
            'PerShare', bw=(False, {'max_export_write_bw': '128KiB',
                                    'max_export_read_bw': '100GiB'})))

    def test_bandwidth_control_value_units(self):
        """Bandwidths accept binary and decimal units and are reported in KiB/MiB/GiB"""
        self._enable_bw('PerShare_PerClient', (False, {
            'max_export_write_bw': '1024MiB',   # 1.0GiB
            'max_export_read_bw': '100MB',      # 95.4MiB
            'max_client_write_bw': '10M',       # 10.0MiB
            'max_client_read_bw': '1048576',    # 1.0MiB
        }))
        self._assert_qos({
            'enable_qos': True,
            'qos_type': 'PerShare_PerClient',
            'enable_bw_control': True,
            'combined_rw_bw_control': False,
            'enable_iops_control': False,
            'max_export_write_bw': '1.0GiB',
            'max_export_read_bw': '95.4MiB',
            'max_client_write_bw': '10.0MiB',
            'max_client_read_bw': '1.0MiB',
        })

    def test_ops_control_all_qos_types(self):
        for qos_type, ops in OPS_CASES.items():
            with self.subTest(qos_type=qos_type):
                self._enable_ops(qos_type, ops)
                self._assert_qos(_expected_qos(qos_type, ops=ops))
        self._disable_ops()
        self._assert_qos(QOS_DISABLED)

    def test_ops_control_boundary_values(self):
        """10 and 1638400 are the lowest and highest allowed IOPS"""
        ops = {'max_export_iops': 10, 'max_client_iops': 1638400}
        self._enable_ops('PerShare_PerClient', ops)
        self._assert_qos(_expected_qos('PerShare_PerClient', ops=ops))

    def test_bandwidth_and_ops_control_all_qos_types(self):
        """
        Enable both controls with the same qos type, and check that disabling
        one control keeps the other one enabled
        """
        # every daemon restart takes a while, the combined and separate
        # bandwidths are covered for every qos type by
        # test_bandwidth_control_all_qos_types
        for qos_type, combined in (('PerShare', False), ('PerClient', True),
                                   ('PerShare_PerClient', False)):
            bw = (combined, BW_PARAMS[(qos_type, combined)])
            ops = OPS_CASES[qos_type]
            with self.subTest(qos_type=qos_type, combined=combined):
                self._enable_bw(qos_type, bw)
                self._enable_ops(qos_type, ops)
                self._assert_qos(_expected_qos(qos_type, bw=bw, ops=ops))

                # disabling bandwidth control keeps qos enabled for IOPS
                self._disable_bw()
                self._assert_qos(_expected_qos(qos_type, ops=ops))

                self._enable_bw(qos_type, bw)
                self._assert_qos(_expected_qos(qos_type, bw=bw, ops=ops))

                # disabling IOPS control keeps qos enabled for bandwidth
                self._disable_ops()
                self._assert_qos(_expected_qos(qos_type, bw=bw))

                # disabling the last control disables qos
                self._disable_bw()
                self._assert_qos(QOS_DISABLED)

    def test_qos_type_change_rules(self):
        """
        Both controls share the qos type of the cluster, so it can only be
        changed while at most one of them is enabled
        """
        bw = (False, BW_PARAMS[('PerShare', False)])
        ops = OPS_CASES['PerShare']
        self._enable_bw('PerShare', bw)
        self._enable_ops('PerShare', ops)
        both = _expected_qos('PerShare', bw=bw, ops=ops)
        self._assert_qos(both)

        # both controls are enabled: neither can use another qos type
        self._assert_ops_fails('PerClient', '--max_client_iops', '1000')
        self._assert_bw_fails('PerClient', '--max_client_write_bw', '100MiB',
                              '--max_client_read_bw', '100MiB')
        self._assert_qos(both)

        # only bandwidth control is enabled: it can use another qos type but
        # IOPS control can't be enabled with a different one
        self._disable_ops()
        client_bw = (False, BW_PARAMS[('PerClient', False)])
        self._enable_bw('PerClient', client_bw)
        self._assert_qos(_expected_qos('PerClient', bw=client_bw))
        self._assert_ops_fails('PerShare', '--max_export_iops', '1000')
        self._assert_qos(_expected_qos('PerClient', bw=client_bw))

        # same qos type works
        client_ops = OPS_CASES['PerClient']
        self._enable_ops('PerClient', client_ops)
        self._assert_qos(_expected_qos('PerClient', bw=client_bw, ops=client_ops))

    def test_message_interval(self):
        """`nfs cluster qos set` sets the QoS message interval (100-300 ms)"""
        ops = OPS_CASES['PerShare']
        self._enable_ops('PerShare', ops)
        for interval in (100, 200, 300):
            with self.subTest(interval=interval):
                self._qos_cmd('set', self.cluster_id, str(interval))
                self._assert_qos(_expected_qos('PerShare', ops=ops,
                                               interval=interval))

        # out of range or invalid intervals are rejected
        for interval in ('99', '301', 'abc'):
            with self.subTest(interval=interval):
                self._assert_nfs_cmd_fails(errno.EINVAL, 'cluster', 'qos',
                                           'set', self.cluster_id, interval)
        self._assert_qos(_expected_qos('PerShare', ops=ops, interval=300))

        # the interval is kept when a control is disabled and the other
        # one is still enabled
        bw = (False, BW_PARAMS[('PerShare', False)])
        self._enable_bw('PerShare', bw)
        self._qos_cmd('set', self.cluster_id, '150')
        self._assert_qos(_expected_qos('PerShare', bw=bw, ops=ops, interval=150))
        self._disable_bw()
        self._assert_qos(_expected_qos('PerShare', ops=ops, interval=150))

    def test_message_interval_without_qos_config(self):
        self._assert_nfs_cmd_fails(errno.EINVAL, 'cluster', 'qos', 'set',
                                   self.cluster_id, '200')
        self._assert_qos({})

    def test_invalid_bandwidth_control_params(self):
        w, r = ('--max_export_write_bw', '100MiB'), ('--max_export_read_bw', '100MiB')
        cw, cr = ('--max_client_write_bw', '100MiB'), ('--max_client_read_bw', '100MiB')
        combined = ('--combined-rw-bw-ctrl',)
        invalid = [
            # parameters required by the qos type are missing
            ('PerShare', [*w]),
            ('PerShare', [*r]),
            ('PerShare', []),
            ('PerClient', [*cw]),
            ('PerClient', []),
            ('PerShare_PerClient', [*w, *r]),
            ('PerShare_PerClient', [*cw, *cr]),
            ('PerShare_PerClient', [*w, *r, *cw]),
            # parameters not allowed for the qos type
            ('PerShare', [*w, *r, *cw]),
            ('PerClient', [*cw, *cr, *r]),
            # combined read/write bandwidth
            ('PerShare', [*combined, *w, *r]),
            ('PerShare', [*combined]),
            ('PerShare', ['--max_export_combined_bw', '100MiB']),
            ('PerClient', [*combined, '--max_export_combined_bw', '100MiB']),
            ('PerShare_PerClient', [*combined, '--max_export_combined_bw', '100MiB']),
            ('PerShare', [*combined, '--max_export_combined_bw', '100MiB', *w]),
            # bandwidth out of range (128KiB - 100GiB)
            ('PerShare', ['--max_export_write_bw', '127KiB', *r]),
            ('PerShare', [*w, '--max_export_read_bw', '101GiB']),
            ('PerShare', [*combined, '--max_export_combined_bw', '1KiB']),
            # invalid bandwidth
            ('PerShare', ['--max_export_write_bw', 'abc', *r]),
            # invalid qos type
            ('PerNothing', [*w, *r]),
        ]
        for qos_type, args in invalid:
            with self.subTest(qos_type=qos_type, args=args):
                self._assert_bw_fails(qos_type, *args)
        self._assert_qos({})

    def test_invalid_ops_control_params(self):
        invalid = [
            # parameters required by the qos type are missing
            ('PerShare', []),
            ('PerClient', []),
            ('PerShare_PerClient', []),
            ('PerShare_PerClient', ['--max_export_iops', '1000']),
            ('PerShare_PerClient', ['--max_client_iops', '1000']),
            ('PerShare', ['--max_export_iops', '0']),
            # parameters not allowed for the qos type
            ('PerShare', ['--max_client_iops', '1000']),
            ('PerShare', ['--max_export_iops', '1000', '--max_client_iops', '1000']),
            ('PerClient', ['--max_export_iops', '1000']),
            ('PerClient', ['--max_export_iops', '1000', '--max_client_iops', '1000']),
            # IOPS out of range (10 - 1638400)
            ('PerShare', ['--max_export_iops', '9']),
            ('PerClient', ['--max_client_iops', '1638401']),
            # invalid IOPS
            ('PerShare', ['--max_export_iops', 'abc']),
            # invalid qos type
            ('PerNothing', ['--max_export_iops', '1000']),
        ]
        for qos_type, args in invalid:
            with self.subTest(qos_type=qos_type, args=args):
                self._assert_ops_fails(qos_type, *args)
        self._assert_qos({})

    def test_non_existing_cluster(self):
        self.assertNotIn('foo', json.loads(self._nfs_cmd('cluster', 'ls')))
        enoent = errno.ENOENT
        self._assert_nfs_cmd_fails(enoent, 'cluster', 'qos', 'get', 'foo')
        self._assert_bw_fails('PerShare', '--max_export_write_bw', '100MiB',
                              '--max_export_read_bw', '100MiB',
                              cluster_id='foo', expected_errno=enoent)
        self._assert_ops_fails('PerShare', '--max_export_iops', '1000',
                               cluster_id='foo', expected_errno=enoent)
        self._assert_nfs_cmd_fails(enoent, 'cluster', 'qos', 'disable',
                                   'bandwidth_control', 'foo')
        self._assert_nfs_cmd_fails(enoent, 'cluster', 'qos', 'disable',
                                   'ops_control', 'foo')

    def test_qos_rados_object(self):
        """The QoS config is stored in its own object, included by the cluster conf"""
        qos_obj = f'qosconf-nfs.{self.cluster_id}'
        for qos_type, ganesha_type in (('PerShare', 'Per_Export'),
                                       ('PerClient', 'Per_Client'),
                                       ('PerShare_PerClient', 'Per_Export_Per_Client')):
            with self.subTest(qos_type=qos_type):
                self._enable_ops(qos_type, OPS_CASES[qos_type])
                self.assertIn(qos_obj, self._list_rados_objs())
                conf = self._read_rados_obj(qos_obj)
                self.assertIn('QOS_DEFAULT_CONFIG', conf)
                self.assertIn(ganesha_type, conf)
                self.assertIn(qos_obj, self._read_rados_obj(f'conf-nfs.{self.cluster_id}'))

    def test_qos_removed_with_cluster(self):
        self._enable_ops('PerShare', OPS_CASES['PerShare'])
        self.assertIn(f'qosconf-nfs.{self.cluster_id}', self._list_rados_objs())
        self._delete_cluster()
        objs = self._list_rados_objs()
        self.assertNotIn(f'qosconf-nfs.{self.cluster_id}', objs)
        self.assertNotIn(f'conf-nfs.{self.cluster_id}', objs)

        # a new cluster with the same id doesn't inherit the old QoS config
        self._create_cluster()
        self._assert_qos({})


class TestNFSExportQoS(NFSQoSTestCase):
    """
    Export level QoS, configured with `ceph nfs export qos ...` and
    `ceph nfs export apply`. Export level QoS depends on the cluster level
    QoS config (it needs the control to be enabled for the cluster and uses
    its qos type).
    """

    def setUp(self):
        super(TestNFSExportQoS, self).setUp()
        self._create_cluster()
        self._create_fs()
        self._create_export()

    # -- export QoS helpers ------------------------------------------------

    def _export_qos_get(self, pseudo_path=None, cluster_id=None):
        return json.loads(self._nfs_cmd('export', 'qos', 'get',
                                        cluster_id or self.cluster_id,
                                        pseudo_path or self.pseudo_path))

    def _assert_export_qos(self, expected, pseudo_path=None):
        """check that the items of expected are in `nfs export qos get`"""
        qos = self._export_qos_get(pseudo_path)
        self.assertDictEqual({k: qos.get(k) for k in expected}, expected,
                             f'export qos: {qos}')

    def _export_bw_expected(self, bw, global_bw=True, global_ops=False):
        combined, params = bw
        exp = {'enable_qos': True,
               'enable_bw_control': True,
               'combined_rw_bw_control': combined,
               'global_enable_qos': True,
               'global_enable_bw_control': global_bw,
               'global_enable_iops_control': global_ops}
        exp.update({k: _norm_bw(v) for k, v in params.items()})
        return exp

    def _export_ops_expected(self, ops, global_bw=False, global_ops=True):
        exp = {'enable_qos': True,
               'enable_iops_control': True,
               'global_enable_qos': True,
               'global_enable_bw_control': global_bw,
               'global_enable_iops_control': global_ops}
        exp.update(ops)
        return exp

    def _assert_export_bw_fails(self, *args, pseudo_path=None, cluster_id=None,
                                expected_errno=errno.EINVAL):
        self._assert_nfs_cmd_fails(
            expected_errno, 'export', 'qos', 'enable', 'bandwidth_control',
            cluster_id or self.cluster_id, pseudo_path or self.pseudo_path,
            *args)

    def _assert_export_ops_fails(self, *args, pseudo_path=None, cluster_id=None,
                                 expected_errno=errno.EINVAL):
        self._assert_nfs_cmd_fails(
            expected_errno, 'export', 'qos', 'enable', 'ops_control',
            cluster_id or self.cluster_id, pseudo_path or self.pseudo_path,
            *args)

    def _get_export(self, pseudo_path=None):
        return json.loads(self._nfs_cmd('export', 'info', self.cluster_id,
                                        pseudo_path or self.pseudo_path))

    def _apply_export(self, export):
        """`nfs export apply`, returns the exit status"""
        ret = self.ctx.cluster.run(
            args=['ceph', 'nfs', 'export', 'apply', self.cluster_id, '-i', '-'],
            check_status=False, stdin=json.dumps(export),
            stdout=StringIO(), stderr=StringIO())
        return ret[0].returncode

    # -- tests -------------------------------------------------------------

    def test_export_qos_not_configured_by_default(self):
        self.assertEqual(self._export_qos_get(), {})
        self.assertNotIn('qos_block', self._get_export())

    def test_export_disable_qos_without_qos_block(self):
        """Disabling a control of an export which has no QoS config works"""
        self._export_disable_bw()
        self._assert_export_qos({'enable_qos': False,
                                 'enable_bw_control': False})
        self._export_disable_ops()
        self._assert_export_qos({'enable_qos': False,
                                 'enable_iops_control': False})

    def test_export_bandwidth_control_all_qos_types(self):
        """
        Export level bandwidth control with the PerShare and PerShare_PerClient
        qos types of the cluster, with and without combined bandwidth. The
        PerClient qos type has no export level QoS.
        """
        for qos_type, combined, params in BW_CASES:
            cluster_bw = (combined, params)
            export_bw = (combined, _half_bw(params))
            with self.subTest(qos_type=qos_type, combined=combined):
                self._enable_bw(qos_type, cluster_bw)
                if qos_type == 'PerClient':
                    # the export keeps the (disabled) QoS block of the
                    # previous iteration, a failed enable must not change it
                    before = self._export_qos_get()
                    self._assert_export_bw_fails(*_bw_args(export_bw))
                    self.assertEqual(self._export_qos_get(), before)
                    continue

                self._export_enable_bw(export_bw)
                self._assert_export_qos(self._export_bw_expected(export_bw))
                self.assertTrue(self._get_export()['qos_block']['enable_bw_control'])

                self._export_disable_bw()
                self._assert_export_qos({'enable_qos': False,
                                         'enable_bw_control': False,
                                         'combined_rw_bw_control': False})

    def test_export_ops_control_all_qos_types(self):
        for qos_type, ops in OPS_CASES.items():
            export_ops = _half_ops(ops)
            with self.subTest(qos_type=qos_type):
                self._enable_ops(qos_type, ops)
                if qos_type == 'PerClient':
                    # the export keeps the (disabled) QoS block of the
                    # previous iteration, a failed enable must not change it
                    before = self._export_qos_get()
                    self._assert_export_ops_fails('--max_client_iops', '1000')
                    self.assertEqual(self._export_qos_get(), before)
                    continue

                self._export_enable_ops(export_ops)
                self._assert_export_qos(self._export_ops_expected(export_ops))

                self._export_disable_ops()
                self._assert_export_qos({'enable_qos': False,
                                         'enable_iops_control': False})

    def test_export_bandwidth_and_ops_control(self):
        """Both controls on an export, disabled independently of each other"""
        for qos_type in ('PerShare', 'PerShare_PerClient'):
            cluster_bw = (False, BW_PARAMS[(qos_type, False)])
            cluster_ops = OPS_CASES[qos_type]
            export_bw = (False, _half_bw(cluster_bw[1]))
            export_ops = _half_ops(cluster_ops)
            with self.subTest(qos_type=qos_type):
                self._enable_bw(qos_type, cluster_bw)
                self._enable_ops(qos_type, cluster_ops)
                self._export_enable_bw(export_bw)
                self._export_enable_ops(export_ops)
                both = {**self._export_bw_expected(export_bw, global_ops=True),
                        **self._export_ops_expected(export_ops, global_bw=True)}
                self._assert_export_qos(both)

                # qos stays enabled for the control that is left
                self._export_disable_bw()
                self._assert_export_qos({'enable_qos': True,
                                         'enable_bw_control': False,
                                         'enable_iops_control': True,
                                         **export_ops})
                self._export_enable_bw(export_bw)
                self._export_disable_ops()
                self._assert_export_qos({'enable_qos': True,
                                         'enable_bw_control': True,
                                         'enable_iops_control': False})
                self._export_disable_bw()
                self._assert_export_qos({'enable_qos': False,
                                         'enable_bw_control': False,
                                         'enable_iops_control': False})

                # both cluster controls must be disabled to change the qos type
                self._disable_bw()
                self._disable_ops()

    def test_export_qos_update_without_disable(self):
        """Updating QoS values directly on an already configured export without disabling first"""
        self._enable_bw('PerShare', (False, BW_PARAMS[('PerShare', False)]))
        self._enable_ops('PerShare', OPS_CASES['PerShare'])

        initial_bw = (False, {'max_export_write_bw': '10MiB', 'max_export_read_bw': '20MiB'})
        initial_ops = {'max_export_iops': 100}
        self._export_enable_bw(initial_bw)
        self._export_enable_ops(initial_ops)
        self._assert_export_qos({
            **self._export_bw_expected(initial_bw, global_ops=True),
            **self._export_ops_expected(initial_ops, global_bw=True),
        })

        updated_bw = (False, {'max_export_write_bw': '30MiB', 'max_export_read_bw': '40MiB'})
        updated_ops = {'max_export_iops': 300}
        self._export_enable_bw(updated_bw)
        self._export_enable_ops(updated_ops)
        self._assert_export_qos({
            **self._export_bw_expected(updated_bw, global_ops=True),
            **self._export_ops_expected(updated_ops, global_bw=True),
        })

        export = self._get_export()
        self.assertEqual(export['qos_block']['max_export_write_bw'], _norm_bw('30MiB'))
        self.assertEqual(export['qos_block']['max_export_read_bw'], _norm_bw('40MiB'))
        self.assertEqual(export['qos_block']['max_export_iops'], 300)

    def test_export_qos_skip_notify_flag(self):
        """Test --skip-notify-nfs-server flag with export qos enable and disable commands"""
        self._enable_bw('PerShare', (False, BW_PARAMS[('PerShare', False)]))
        self._enable_ops('PerShare', OPS_CASES['PerShare'])
        bw = (False, {'max_export_write_bw': '10MiB', 'max_export_read_bw': '10MiB'})
        ops = {'max_export_iops': 100}

        self._nfs_cmd('export', 'qos', 'enable', 'bandwidth_control',
                      self.cluster_id, self.pseudo_path,
                      '--skip-notify-nfs-server', *_bw_args(bw))
        self._nfs_cmd('export', 'qos', 'enable', 'ops_control',
                      self.cluster_id, self.pseudo_path,
                      '--skip-notify-nfs-server', *_ops_args(ops))
        self._assert_export_qos({
            **self._export_bw_expected(bw, global_ops=True),
            **self._export_ops_expected(ops, global_bw=True),
        })

        self._nfs_cmd('export', 'qos', 'disable', 'bandwidth_control',
                      self.cluster_id, self.pseudo_path,
                      '--skip-notify-nfs-server')
        self._nfs_cmd('export', 'qos', 'disable', 'ops_control',
                      self.cluster_id, self.pseudo_path,
                      '--skip-notify-nfs-server')
        self._assert_export_qos({'enable_qos': False,
                                 'enable_bw_control': False,
                                 'enable_iops_control': False})

    def test_export_qos_requires_cluster_level_control(self):
        bw = (False, {'max_export_write_bw': '10MiB', 'max_export_read_bw': '10MiB'})
        ops = {'max_export_iops': 100}

        # no cluster level qos
        self._assert_export_bw_fails(*_bw_args(bw))
        self._assert_export_ops_fails(*_ops_args(ops))

        # only IOPS control is enabled for the cluster
        self._enable_ops('PerShare', {'max_export_iops': 1000})
        self._assert_export_bw_fails(*_bw_args(bw))
        self._export_enable_ops(ops)

        # only bandwidth control is enabled for the cluster
        self._export_disable_ops()
        self._disable_ops()
        self._enable_bw('PerShare', (False, {'max_export_write_bw': '100MiB',
                                             'max_export_read_bw': '100MiB'}))
        self._assert_export_ops_fails(*_ops_args(ops))
        self._export_enable_bw(bw)

        # cluster level qos is disabled again
        self._disable_bw()
        self._assert_export_bw_fails(*_bw_args(bw))
        self._assert_export_ops_fails(*_ops_args(ops))

    def test_export_qos_with_invalid_params(self):
        self._enable_bw('PerShare_PerClient',
                        (False, BW_PARAMS[('PerShare_PerClient', False)]))
        self._enable_ops('PerShare_PerClient', OPS_CASES['PerShare_PerClient'])
        w, r = ('--max_export_write_bw', '10MiB'), ('--max_export_read_bw', '10MiB')
        cw, cr = ('--max_client_write_bw', '10MiB'), ('--max_client_read_bw', '10MiB')
        combined = ('--combined-rw-bw-ctrl',)
        # PerShare_PerClient needs the export and the client parameters
        invalid_bw = [
            [],
            [*w, *r],
            [*cw, *cr],
            [*w, *r, *cw],
            [*combined, '--max_export_combined_bw', '10MiB'],
            [*combined, *w, *r, *cw, *cr],
            [*w, *r, *cw, '--max_client_read_bw', '1KiB'],     # < 128KiB
            [*w, *r, *cw, '--max_client_read_bw', '101GiB'],   # > 100GiB
        ]
        for args in invalid_bw:
            with self.subTest(bw_args=args):
                self._assert_export_bw_fails(*args)
        invalid_ops = [
            [],
            ['--max_export_iops', '100'],
            ['--max_client_iops', '100'],
            ['--max_export_iops', '9', '--max_client_iops', '100'],
            ['--max_export_iops', '100', '--max_client_iops', '1638401'],
        ]
        for args in invalid_ops:
            with self.subTest(ops_args=args):
                self._assert_export_ops_fails(*args)
        self.assertEqual(self._export_qos_get(), {})

        # parameters which are not allowed for the PerShare qos type
        self._disable_bw()
        self._disable_ops()
        self._enable_bw('PerShare', (False, BW_PARAMS[('PerShare', False)]))
        self._enable_ops('PerShare', OPS_CASES['PerShare'])
        self._assert_export_bw_fails(*w, *r, *cw)
        self._assert_export_ops_fails('--max_export_iops', '100',
                                      '--max_client_iops', '100')
        self.assertEqual(self._export_qos_get(), {})

    def test_export_qos_with_non_existing_export_or_cluster(self):
        self._enable_bw('PerShare', (False, BW_PARAMS[('PerShare', False)]))
        self._enable_ops('PerShare', OPS_CASES['PerShare'])
        bw_args = ['--max_export_write_bw', '10MiB', '--max_export_read_bw', '10MiB']
        ops_args = ['--max_export_iops', '100']
        enoent = errno.ENOENT
        for kwargs in ({'pseudo_path': '/nope'}, {'cluster_id': 'foo'}):
            with self.subTest(**kwargs):
                self._assert_export_bw_fails(*bw_args, expected_errno=enoent, **kwargs)
                self._assert_export_ops_fails(*ops_args, expected_errno=enoent, **kwargs)
                cluster_id = kwargs.get('cluster_id', self.cluster_id)
                pseudo_path = kwargs.get('pseudo_path', self.pseudo_path)
                self._assert_nfs_cmd_fails(enoent, 'export', 'qos', 'get',
                                           cluster_id, pseudo_path)
                self._assert_nfs_cmd_fails(enoent, 'export', 'qos', 'disable',
                                           'bandwidth_control', cluster_id, pseudo_path)
                self._assert_nfs_cmd_fails(enoent, 'export', 'qos', 'disable',
                                           'ops_control', cluster_id, pseudo_path)

    def test_export_qos_follows_cluster_qos(self):
        """
        Disabling a control at the cluster level doesn't change the export
        config, it's only reported as globally disabled
        """
        cluster_bw = (False, BW_PARAMS[('PerShare', False)])
        export_bw = (False, _half_bw(cluster_bw[1]))
        self._enable_bw('PerShare', cluster_bw)
        self._export_enable_bw(export_bw)
        self._assert_export_qos(self._export_bw_expected(export_bw))

        # the only control of the cluster is disabled, so qos is off globally
        self._disable_bw()
        self._assert_export_qos({**self._export_bw_expected(export_bw),
                                 'global_enable_qos': False,
                                 'global_enable_bw_control': False})

        self._enable_bw('PerShare', cluster_bw)
        self._assert_export_qos(self._export_bw_expected(export_bw))

    def test_export_qos_is_per_export(self):
        second = '/cephfs2'
        self._create_export(second)
        cluster_bw = (False, BW_PARAMS[('PerShare', False)])
        self._enable_bw('PerShare', cluster_bw)
        export_bw = (False, _half_bw(cluster_bw[1]))
        self._export_enable_bw(export_bw)
        self._assert_export_qos(self._export_bw_expected(export_bw))
        self.assertEqual(self._export_qos_get(second), {})

        other_bw = (False, {'max_export_write_bw': '1MiB', 'max_export_read_bw': '2MiB'})
        self._export_enable_bw(other_bw, second)
        self._assert_export_qos(self._export_bw_expected(other_bw), second)
        self._assert_export_qos(self._export_bw_expected(export_bw))

    def test_export_qos_removed_with_export(self):
        cluster_bw = (False, BW_PARAMS[('PerShare', False)])
        self._enable_bw('PerShare', cluster_bw)
        self._export_enable_bw((False, _half_bw(cluster_bw[1])))
        self.assertNotEqual(self._export_qos_get(), {})
        self._nfs_cmd('export', 'rm', self.cluster_id, self.pseudo_path)
        self._create_export()
        self.assertEqual(self._export_qos_get(), {})

    def test_export_apply_with_qos_block(self):
        """QoS of an export set with the qos_block of `nfs export apply`"""
        self._enable_bw('PerShare_PerClient',
                        (False, BW_PARAMS[('PerShare_PerClient', False)]))
        self._enable_ops('PerShare_PerClient', OPS_CASES['PerShare_PerClient'])
        export = self._get_export()
        self.assertNotIn('qos_block', export)

        qos_block = {
            'enable_qos': True,
            'enable_bw_control': True,
            'combined_rw_bw_control': False,
            'max_export_write_bw': '10MiB',
            'max_export_read_bw': '20MiB',
            'max_client_write_bw': '5MiB',
            'max_client_read_bw': '6MiB',
            'enable_iops_control': True,
            'max_export_iops': 100,
            'max_client_iops': 50,
        }
        self.assertEqual(self._apply_export({**export, 'qos_block': qos_block}), 0)
        self._assert_export_qos({
            'enable_qos': True,
            'enable_bw_control': True,
            'combined_rw_bw_control': False,
            'max_export_write_bw': '10.0MiB',
            'max_export_read_bw': '20.0MiB',
            'max_client_write_bw': '5.0MiB',
            'max_client_read_bw': '6.0MiB',
            'enable_iops_control': True,
            'max_export_iops': 100,
            'max_client_iops': 50,
        })
        self.assertEqual(self._get_export()['qos_block']['max_export_iops'], 100)

        # combined bandwidth and no IOPS control
        qos_block = {
            'enable_qos': True,
            'enable_bw_control': True,
            'combined_rw_bw_control': True,
            'max_export_combined_bw': '30MiB',
            'max_client_combined_bw': '15MiB',
            'enable_iops_control': False,
        }
        self.assertEqual(self._apply_export({**export, 'qos_block': qos_block}), 0)
        self._assert_export_qos({
            'enable_qos': True,
            'enable_bw_control': True,
            'combined_rw_bw_control': True,
            'max_export_combined_bw': '30.0MiB',
            'max_client_combined_bw': '15.0MiB',
            'enable_iops_control': False,
        })

        # invalid qos blocks are rejected and the export is left unchanged
        before = self._export_qos_get()
        invalid_qos_blocks = [
            {'enable_bw_control': True},                          # no enable_qos
            {'enable_qos': 'yes'},                                # not a bool
            {'enable_qos': True, 'enable_bw_control': True},      # no bandwidths
            {'enable_qos': True, 'enable_bw_control': True,       # missing client bw
             'max_export_write_bw': '10MiB', 'max_export_read_bw': '10MiB'},
            {'enable_qos': True, 'enable_bw_control': False,      # bw with disabled ctrl
             'max_export_write_bw': '10MiB'},
            {'enable_qos': True, 'enable_iops_control': True},    # no IOPS
            {'enable_qos': True, 'enable_iops_control': True,     # IOPS out of range
             'max_export_iops': 5, 'max_client_iops': 50},
            {'enable_qos': True, 'enable_iops_control': False,    # IOPS with disabled ctrl
             'max_export_iops': 100},
        ]
        for invalid in invalid_qos_blocks:
            with self.subTest(qos_block=invalid):
                self.assertNotEqual(
                    self._apply_export({**export, 'qos_block': invalid}), 0)
                self.assertDictEqual(self._export_qos_get(), before)

    def test_export_apply_with_qos_block_requires_cluster_level_control(self):
        export = self._get_export()
        self._enable_ops('PerShare', OPS_CASES['PerShare'])
        qos_block = {'enable_qos': True, 'enable_bw_control': True,
                     'max_export_write_bw': '10MiB', 'max_export_read_bw': '10MiB'}
        self.assertNotEqual(
            self._apply_export({**export, 'qos_block': qos_block}), 0)
        self.assertEqual(self._export_qos_get(), {})

        # PerClient qos type doesn't allow export level qos
        self._disable_ops()
        self._enable_ops('PerClient', OPS_CASES['PerClient'])
        qos_block = {'enable_qos': True, 'enable_iops_control': True,
                     'max_export_iops': 100}
        self.assertNotEqual(
            self._apply_export({**export, 'qos_block': qos_block}), 0)
        self.assertEqual(self._export_qos_get(), {})


def _spec_qos(qos_type, bw=None, ops=None, interval=None, **extra):
    """
    Build a `cluster_qos_config` for an nfs service spec
    :param bw: (combined_rw_bw_ctrl, bandwidth params)
    :param ops: IOPS params
    """
    cfg = {'qos_type': qos_type}
    if bw is not None:
        cfg.update({'enable_bw_control': True,
                    'combined_rw_bw_control': bw[0], **bw[1]})
    if ops is not None:
        cfg.update({'enable_iops_control': True, **ops})
    if interval:
        cfg['cqos_msg_interval'] = interval
    cfg.update(extra)
    return cfg


class TestNFSSpecQoS(NFSQoSTestCase):
    """
    Cluster level QoS configured through the `cluster_qos_config` of the nfs
    service spec (`ceph orch apply -i`) and through the input file of
    `ceph nfs cluster create -i`.

    The QoS config of a spec is written to rados by cephadm when it configures
    the nfs service, so it is polled for.
    """

    def _nfs_spec(self, qos_config):
        return yaml.safe_dump({
            'service_type': 'nfs',
            'service_id': self.cluster_id,
            'placement': {'count': 1},
            'spec': {'port': 2049, 'cluster_qos_config': qos_config},
        })

    def _orch_apply(self, spec):
        ret = self.ctx.cluster.run(
            args=['ceph', 'orch', 'apply', '-i', '-'], check_status=False,
            stdin=spec, stdout=StringIO(), stderr=StringIO())
        return ret[0]

    def _apply_spec_qos(self, qos_config):
        """apply a spec with qos_config, which is expected to be accepted"""
        self._check_nfs_server_status()
        ret = self._orch_apply(self._nfs_spec(qos_config))
        self.assertEqual(ret.returncode, 0,
                         f'orch apply failed: {ret.stderr.getvalue()}')
        self._wait_nfs_running('NFS Ganesha cluster deployment failed')

    def _wait_for_apply_spec_fail(self, present):
        """
        Wait for the CEPHADM_APPLY_SPEC_FAIL warning to be raised (present) or
        cleared (not present). This doesn't fail if the state is not reached,
        the caller checks the effect.
        """
        with contextutil.safe_while(sleep=5, tries=18, _raise=False) as proceed:
            while proceed():
                checks = json.loads(self._cmd('health', 'detail',
                                              '--format=json'))['checks']
                if ('CEPHADM_APPLY_SPEC_FAIL' in checks) == present:
                    return

    def _wait_for_qos(self, expected):
        qos = None
        with contextutil.safe_while(sleep=5, tries=36, _raise=False) as proceed:
            while proceed():
                try:
                    qos = self._qos_get()
                except CommandFailedError as e:
                    log.warning(f'{e}, retrying')
                    continue
                if qos == expected:
                    return
        self.assertDictEqual(qos, expected)

    def test_spec_bandwidth_control_all_qos_types(self):
        for qos_type, combined, params in BW_CASES:
            with self.subTest(qos_type=qos_type, combined=combined):
                bw = (combined, params)
                self._apply_spec_qos(_spec_qos(qos_type, bw=bw))
                self._wait_for_qos(_expected_qos(qos_type, bw=bw))

    def test_spec_ops_control_all_qos_types(self):
        for qos_type, ops in OPS_CASES.items():
            with self.subTest(qos_type=qos_type):
                self._apply_spec_qos(_spec_qos(qos_type, ops=ops))
                self._wait_for_qos(_expected_qos(qos_type, ops=ops))

    def test_spec_bandwidth_and_ops_control_all_qos_types(self):
        for qos_type in QOS_TYPES:
            for combined in (False, True):
                bw = (combined, BW_PARAMS[(qos_type, combined)])
                ops = OPS_CASES[qos_type]
                with self.subTest(qos_type=qos_type, combined=combined):
                    self._apply_spec_qos(
                        _spec_qos(qos_type, bw=bw, ops=ops, interval=250))
                    self._wait_for_qos(_expected_qos(
                        qos_type, bw=bw, ops=ops, interval=250))

    def test_spec_qos_update(self):
        """Applying the spec again replaces the cluster level QoS config"""
        ops = OPS_CASES['PerShare']
        self._apply_spec_qos(_spec_qos('PerShare', ops=ops))
        self._wait_for_qos(_expected_qos('PerShare', ops=ops))

        bw = (True, BW_PARAMS[('PerClient', True)])
        self._apply_spec_qos(_spec_qos('PerClient', bw=bw, interval=100))
        self._wait_for_qos(_expected_qos('PerClient', bw=bw, interval=100))

        bw = (False, BW_PARAMS[('PerShare_PerClient', False)])
        ops = OPS_CASES['PerShare_PerClient']
        self._apply_spec_qos(_spec_qos('PerShare_PerClient', bw=bw, ops=ops))
        self._wait_for_qos(_expected_qos('PerShare_PerClient', bw=bw, ops=ops))

    def test_spec_qos_and_qos_commands(self):
        """The QoS set by a spec is managed with the `nfs cluster qos` commands"""
        bw = (False, BW_PARAMS[('PerShare', False)])
        ops = OPS_CASES['PerShare']
        self._apply_spec_qos(_spec_qos('PerShare', bw=bw, ops=ops))
        self._wait_for_qos(_expected_qos('PerShare', bw=bw, ops=ops))

        self._qos_cmd('set', self.cluster_id, '200')
        self._assert_qos(_expected_qos('PerShare', bw=bw, ops=ops, interval=200))
        self._disable_bw()
        self._assert_qos(_expected_qos('PerShare', ops=ops, interval=200))
        # the message interval is dropped with the last control
        self._disable_ops()
        self._assert_qos(QOS_DISABLED)

    def test_spec_qos_cluster_create_input_file(self):
        """QoS set with the yaml input file of `nfs cluster create -i`"""
        for qos_type, combined, params in BW_CASES[:3]:
            with self.subTest(qos_type=qos_type):
                bw = (combined, params)
                ops = OPS_CASES[qos_type]
                self._create_cluster_from_file({
                    'cluster_qos_config': _spec_qos(qos_type, bw=bw, ops=ops,
                                                    interval=150)})
                self._wait_for_qos(_expected_qos(qos_type, bw=bw, ops=ops,
                                                 interval=150))
                self._delete_cluster()
                objs = self._list_rados_objs()
                self.assertNotIn(f'qosconf-nfs.{self.cluster_id}', objs)
                self.assertNotIn(f'conf-nfs.{self.cluster_id}', objs)

    def test_spec_qos_not_created_when_not_enabled(self):
        """
        The spec drops cluster_qos_config if QoS is disabled or neither
        bandwidth nor IOPS control is enabled
        """
        not_enabled = [
            {'enable_qos': False, 'qos_type': 'PerShare',
             'enable_bw_control': True, 'max_export_write_bw': '100MiB',
             'max_export_read_bw': '100MiB'},
            {'enable_qos': False, 'qos_type': 'PerShare',
             'enable_iops_control': True, 'max_export_iops': 1000},
            {'qos_type': 'PerShare', 'max_export_iops': 1000},
            {'qos_type': 'PerShare', 'enable_bw_control': False,
             'enable_iops_control': False},
        ]
        for qos_config in not_enabled:
            with self.subTest(qos_config=qos_config):
                self._apply_spec_qos(qos_config)
                self.assertEqual(self._qos_get(), {})
                self.assertNotIn(f'qosconf-nfs.{self.cluster_id}',
                                 self._list_rados_objs())
                self._delete_cluster()

    def test_spec_qos_enabled_after_deploy(self):
        """A spec with QoS can be applied on top of a running cluster without QoS"""
        self._create_cluster()
        self._assert_qos({})
        ops = OPS_CASES['PerShare']
        self._apply_spec_qos(_spec_qos('PerShare', ops=ops))
        self._wait_for_qos(_expected_qos('PerShare', ops=ops))

    def test_spec_with_invalid_qos_config(self):
        """Specs with an invalid cluster_qos_config are rejected, no cluster is created"""
        w = {'max_export_write_bw': '100MiB', 'max_export_read_bw': '100MiB'}
        invalid = [
            # qos_type is required
            {'enable_bw_control': True, **w},
            {'enable_iops_control': True, 'max_export_iops': 1000},
            # invalid qos_type
            {'qos_type': 'PerNothing', 'enable_iops_control': True,
             'max_export_iops': 1000},
            {'qos_type': 'pershare', 'enable_iops_control': True,
             'max_export_iops': 1000},
            # bandwidth must be a string
            {'qos_type': 'PerShare', 'enable_bw_control': True,
             'max_export_write_bw': 100, 'max_export_read_bw': 100},
            # IOPS must be an integer
            {'qos_type': 'PerShare', 'enable_iops_control': True,
             'max_export_iops': '1000'},
            # the enable flags must be booleans
            {'qos_type': 'PerShare', 'enable_iops_control': 'yes',
             'max_export_iops': 1000},
            {'qos_type': 'PerShare', 'enable_bw_control': 1, **w},
            {'qos_type': 'PerShare', 'enable_bw_control': True,
             'combined_rw_bw_control': 'no', **w},
            {'enable_qos': 'true', 'qos_type': 'PerShare',
             'enable_iops_control': True, 'max_export_iops': 1000},
        ]
        self._check_nfs_server_status()
        for qos_config in invalid:
            with self.subTest(qos_config=qos_config):
                ret = self._orch_apply(self._nfs_spec(qos_config))
                self.assertNotEqual(
                    ret.returncode, 0,
                    f'spec with cluster_qos_config {qos_config} was accepted')
                self.assertEqual(json.loads(self._nfs_cmd('cluster', 'ls')), [])

    def test_spec_with_out_of_range_or_incomplete_qos_params(self):
        """
        Specs which are valid but whose QoS parameters are not (out of range,
        missing or not allowed for the qos type) don't get a QoS config
        """
        invalid = [
            _spec_qos('PerShare', bw=(False, {'max_export_write_bw': '100MiB'})),
            _spec_qos('PerShare', bw=(False, {'max_export_write_bw': '1KiB',
                                              'max_export_read_bw': '100MiB'})),
            _spec_qos('PerShare', bw=(False, {'max_export_write_bw': '101GiB',
                                              'max_export_read_bw': '100MiB'})),
            _spec_qos('PerClient', bw=(False, {'max_export_write_bw': '100MiB',
                                               'max_export_read_bw': '100MiB'})),
            _spec_qos('PerShare', bw=(True, {'max_export_write_bw': '100MiB',
                                             'max_export_read_bw': '100MiB'})),
            _spec_qos('PerShare', ops={}),
            _spec_qos('PerShare', ops={'max_export_iops': 5}),
            _spec_qos('PerShare', ops={'max_export_iops': 1638401}),
            _spec_qos('PerClient', ops={'max_export_iops': 1000}),
            _spec_qos('PerShare', ops={'max_export_iops': 1000}, interval=50),
        ]
        self._check_nfs_server_status()
        for qos_config in invalid:
            with self.subTest(qos_config=qos_config):
                # the warning of a previous spec is cleared by cephadm
                self._wait_for_apply_spec_fail(present=False)
                ret = self._orch_apply(self._nfs_spec(qos_config))
                if ret.returncode == 0:
                    # accepted by the spec validation, but cephadm can't
                    # write the QoS config
                    self._wait_for_apply_spec_fail(present=True)
                    self.assertEqual(self._qos_get(), {})
                    self.assertNotIn(f'qosconf-nfs.{self.cluster_id}',
                                     self._list_rados_objs())
                    self._delete_cluster()


class TestNFSQoSDataPath(NFSQoSTestCase):
    """
    Check that the bandwidth limits are enforced: mount an export and measure
    the throughput of sequential writes and reads with fio.

    The measured throughput is compared with a generous tolerance, it is
    meant to tell a throttled export from an unthrottled one, not to
    benchmark the limit.
    """

    MNT = '/mnt'
    # the bandwidth limit used by the tests
    LIMIT = '5MiB'
    LIMIT_BYTES = 5 * 1024 * 1024
    # size of the file written and read, ~10 seconds at the limit
    FILE_SIZE = '50m'
    # a throttled export may exceed the limit by at most this factor
    TOLERANCE = 1.5
    # the IOPS limit used by the tests, and the one used where the IOPS
    # shouldn't be limited
    IOPS_LIMIT = 50
    IOPS_HIGH = 100000
    # IOPS are measured with small random I/Os for this long, in seconds
    IOPS_RUNTIME = 10
    IOPS_RAMP_TIME = 2
    # without a limit, the throughput must be at least this factor of the limit
    UNLIMITED_FACTOR = 2

    def setUp(self):
        super(TestNFSQoSDataPath, self).setUp()
        self._create_cluster()
        self._create_fs()
        self._create_export()

    # -- mount and fio helpers ---------------------------------------------

    def _get_port_ip_info(self):
        with contextutil.safe_while(sleep=5, tries=6) as proceed:
            while proceed():
                try:
                    info = json.loads(self._nfs_cmd(
                        'cluster', 'info',
                        self.cluster_id))[self.cluster_id]['backend'][0]
                    return info['port'], info['ip']
                except (IndexError, KeyError, CommandFailedError) as e:
                    log.warning(f'no port and/or ip found: {e}, retrying')

    @contextlib.contextmanager
    def _mounted(self, pseudo_path=None):
        """Mount the export on MNT, unmount it when done"""
        port, ip = self._get_port_ip_info()
        opts = f'port={port}'
        nfs_version = self.ctx['config'].get('nfs', {}).get('vers', 'latest')
        if nfs_version != 'latest':
            opts += f',vers={nfs_version}'
        # the daemons may still be loading the export
        with contextutil.safe_while(sleep=5, tries=6) as proceed:
            while proceed():
                try:
                    self.ctx.cluster.run(args=[
                        'sudo', 'mount', '-t', 'nfs', '-o', opts,
                        f'{ip}:{pseudo_path or self.pseudo_path}', self.MNT])
                    break
                except CommandFailedError as e:
                    log.warning(f'mount failed: {e}, retrying')
        try:
            self.ctx.cluster.run(args=['sudo', 'chmod', '1777', self.MNT])
            yield
        finally:
            self.ctx.cluster.run(args=['sudo', 'rm', '-f',
                                       f'{self.MNT}/qos.test'])
            self.ctx.cluster.run(args=['sudo', 'umount', self.MNT])

    def _fio(self, rw):
        """
        Run fio on the mounted export and return the throughput in bytes
        per second. O_DIRECT is used so that the page cache doesn't hide
        the throughput of the server.
        """
        ret = self.ctx.cluster.run(
            args=['sudo', 'fio', '--name=qos', f'--directory={self.MNT}',
                  '--filename=qos.test', f'--rw={rw}', '--bs=1M',
                  f'--size={self.FILE_SIZE}', '--direct=1',
                  '--ioengine=sync', '--output-format=json'],
            stdout=BytesIO(), stderr=BytesIO())
        out = ret[0].stdout.getvalue().decode()
        # fio can print warnings before the json document
        job = json.loads(out[out.index('{'):])['jobs'][0][
            'read' if rw == 'read' else 'write']
        bw = job.get('bw_bytes') or job['bw'] * 1024
        log.info(f'fio {rw}: {bw / 1024 / 1024:.2f} MiB/s')
        return bw

    def _fio_iops(self, rw):
        """
        Run small random I/Os with fio on the mounted export for a fixed time
        and return the IOPS. Several jobs are used so that the IOPS of an
        unthrottled export are far above the limit used by the tests.
        """
        ret = self.ctx.cluster.run(
            args=['sudo', 'fio', '--name=qos', f'--directory={self.MNT}',
                  '--filename=qos.test', f'--rw={rw}', '--bs=4k',
                  '--size=4m', '--direct=1', '--ioengine=psync',
                  '--numjobs=4', '--group_reporting', '--time_based',
                  f'--runtime={self.IOPS_RUNTIME}',
                  f'--ramp_time={self.IOPS_RAMP_TIME}',
                  '--output-format=json'],
            stdout=BytesIO(), stderr=BytesIO())
        out = ret[0].stdout.getvalue().decode()
        job = json.loads(out[out.index('{'):])['jobs'][0]
        iops = job['read' if rw == 'randread' else 'write']['iops']
        log.info(f'fio {rw}: {iops:.1f} IOPS')
        return iops

    def _measure_iops(self):
        """
        Mount the export, do random writes and then random reads.
        :return: (write, read) IOPS
        """
        with self._mounted():
            write = self._fio_iops('randwrite')
            read = self._fio_iops('randread')
        return write, read

    def _assert_iops_limited(self, write, read, limit=None):
        limit = limit or self.IOPS_LIMIT
        for what, iops in (('write', write), ('read', read)):
            self.assertLessEqual(
                iops, limit * self.TOLERANCE,
                f'{what} IOPS {iops:.1f} are above the limit of {limit}')

    def _assert_iops_unlimited(self, write, read):
        floor = self.IOPS_LIMIT * self.UNLIMITED_FACTOR
        self.assertGreater(write, floor, 'write IOPS are limited')
        self.assertGreater(read, floor, 'read IOPS are limited')

    def _measure(self):
        """
        Mount the export, write a file and read it back.
        :return: (write, read) throughput in bytes per second
        """
        with self._mounted():
            write = self._fio('write')
            read = self._fio('read')
        return write, read

    def _assert_limited(self, write, read, write_limit=None, read_limit=None):
        for what, bw, limit in (('write', write, write_limit),
                                ('read', read, read_limit)):
            if limit is None:
                continue
            self.assertLessEqual(
                bw, limit * self.TOLERANCE,
                f'{what} throughput {bw / 1024 / 1024:.2f} MiB/s is above the '
                f'limit of {limit / 1024 / 1024:.2f} MiB/s')

    def _assert_unlimited(self, write, read):
        floor = self.LIMIT_BYTES * self.UNLIMITED_FACTOR
        self.assertGreater(write, floor, 'write throughput is limited')
        self.assertGreater(read, floor, 'read throughput is limited')

    def _limits(self, *names):
        return {name: self.LIMIT for name in names}

    # -- tests -------------------------------------------------------------

    def test_cluster_level_bandwidth_limit(self):
        """
        The bandwidth set for the cluster is applied to an export without QoS
        config, and removed when bandwidth control is disabled
        """
        write, read = self._measure()
        self._assert_unlimited(write, read)

        self._enable_bw('PerShare', (False, self._limits(
            'max_export_write_bw', 'max_export_read_bw')))
        write, read = self._measure()
        self._assert_limited(write, read, self.LIMIT_BYTES, self.LIMIT_BYTES)

        self._disable_bw()
        write, read = self._measure()
        self._assert_unlimited(write, read)

    def test_cluster_level_combined_bandwidth_limit(self):
        self._enable_bw('PerShare', (True, self._limits(
            'max_export_combined_bw')))
        write, read = self._measure()
        self._assert_limited(write, read, self.LIMIT_BYTES, self.LIMIT_BYTES)

    def test_cluster_level_per_client_bandwidth_limit(self):
        self._enable_bw('PerClient', (False, self._limits(
            'max_client_write_bw', 'max_client_read_bw')))
        write, read = self._measure()
        self._assert_limited(write, read, self.LIMIT_BYTES, self.LIMIT_BYTES)

    def test_cluster_level_pershare_perclient_bandwidth_limit(self):
        self._enable_bw('PerShare_PerClient', (False, {
            'max_export_write_bw': '100MiB',
            'max_export_read_bw': '100MiB',
            'max_client_write_bw': self.LIMIT,
            'max_client_read_bw': self.LIMIT,
        }))
        write, read = self._measure()
        self._assert_limited(write, read, self.LIMIT_BYTES, self.LIMIT_BYTES)

    def test_export_level_bandwidth_limit(self):
        """
        The bandwidth of the export overrides the default of the cluster,
        which is much higher
        """
        self._enable_bw('PerShare', (False, {'max_export_write_bw': '100MiB',
                                             'max_export_read_bw': '100MiB'}))
        write, read = self._measure()
        self._assert_unlimited(write, read)

        self._export_enable_bw((False, self._limits(
            'max_export_write_bw', 'max_export_read_bw')))
        write, read = self._measure()
        self._assert_limited(write, read, self.LIMIT_BYTES, self.LIMIT_BYTES)

        # the export has no export specific limit anymore. Whether it then
        # follows the (high) bandwidth of the cluster or is not limited at
        # all depends on the QOS_BLOCK it keeps, both are not throttled.
        self._export_disable_bw()
        write, read = self._measure()
        self._assert_unlimited(write, read)

    def test_export_level_combined_bandwidth_limit(self):
        self._enable_bw('PerShare', (True, {'max_export_combined_bw': '100MiB'}))
        write, read = self._measure()
        self._assert_unlimited(write, read)

        self._export_enable_bw((True, self._limits('max_export_combined_bw')))
        write, read = self._measure()
        self._assert_limited(write, read, self.LIMIT_BYTES, self.LIMIT_BYTES)

        self._export_disable_bw()
        write, read = self._measure()
        self._assert_unlimited(write, read)

    def test_write_and_read_bandwidth_are_independent(self):
        """Only the write bandwidth is low, reading is not throttled"""
        self._enable_bw('PerShare', (False, {
            'max_export_write_bw': self.LIMIT,
            'max_export_read_bw': '100MiB'}))
        write, read = self._measure()
        self._assert_limited(write, read, write_limit=self.LIMIT_BYTES)
        self.assertGreater(read, self.LIMIT_BYTES * self.UNLIMITED_FACTOR,
                           'read throughput is limited')

    def test_cluster_level_iops_limit(self):
        """
        The IOPS set for the cluster are applied to an export without QoS
        config, and removed when IOPS control is disabled
        """
        write, read = self._measure_iops()
        self._assert_iops_unlimited(write, read)

        self._enable_ops('PerShare', {'max_export_iops': self.IOPS_LIMIT})
        write, read = self._measure_iops()
        self._assert_iops_limited(write, read)

        self._disable_ops()
        write, read = self._measure_iops()
        self._assert_iops_unlimited(write, read)

    def test_cluster_level_per_client_iops_limit(self):
        self._enable_ops('PerClient', {'max_client_iops': self.IOPS_LIMIT})
        write, read = self._measure_iops()
        self._assert_iops_limited(write, read)

    def test_cluster_level_pershare_perclient_iops_limit(self):
        self._enable_ops('PerShare_PerClient', {
            'max_export_iops': self.IOPS_HIGH,
            'max_client_iops': self.IOPS_LIMIT,
        })
        write, read = self._measure_iops()
        self._assert_iops_limited(write, read)

    def test_export_level_iops_limit(self):
        """
        The IOPS of the export override the default of the cluster, which is
        much higher
        """
        self._enable_ops('PerShare', {'max_export_iops': self.IOPS_HIGH})
        write, read = self._measure_iops()
        self._assert_iops_unlimited(write, read)

        self._export_enable_ops({'max_export_iops': self.IOPS_LIMIT})
        write, read = self._measure_iops()
        self._assert_iops_limited(write, read)

        # the export has no export specific limit anymore, so it is not
        # throttled, whether it follows the cluster default or not
        self._export_disable_ops()
        write, read = self._measure_iops()
        self._assert_iops_unlimited(write, read)

    def test_iops_limit_with_bandwidth_control(self):
        """
        A low IOPS limit throttles the export when bandwidth control is also
        enabled with a high bandwidth, and the small I/Os don't hit the
        bandwidth limit
        """
        self._enable_bw('PerShare', (False, {'max_export_write_bw': '100MiB',
                                             'max_export_read_bw': '100MiB'}))
        self._enable_ops('PerShare', {'max_export_iops': self.IOPS_LIMIT})
        write, read = self._measure_iops()
        self._assert_iops_limited(write, read)
