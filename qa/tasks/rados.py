"""
Rados modle-based integration tests
"""

import contextlib
import json
import logging
from typing import Any, Dict

import gevent

from teuthology import misc as teuthology
from teuthology.orchestra import run

from .watched_process import WatchedProcess

log = logging.getLogger(__name__)


class CephTestRados(WatchedProcess):
    """
    The WatchedProcess class for ceph_test_rados. This allows us to monitor
    any ceph_test_rados processes for error, and to kill the remote processes when
    the DaemonWatchdog barks.

    It also raises the assert from the watchdog so that the failure reason shown in
    the test result is the reason the watchdog barked.
    """

    def __init__(self, ctx: Dict[Any, Any], config: Dict[Any, Any], cluster: str, sub_processes: Dict[str, Any]):
        super(CephTestRados, self).__init__()

        self._ctx = ctx
        self._config = config
        self._cluster: str = cluster
        self._sub_processes = sub_processes
        self._name: str = f"ceph-test-rados-{self._cluster}"

    @property
    def id(self) -> str:
        return self._name

    def stop(self) -> None:
        debug: str = f"Stopping {self._name}"
        if self._exception:
            debug += f" due to exception {self._exception}"
        log.debug(debug)
        for test_id, proc in self._sub_processes.items():
            log.info("Stopping instance %s", test_id)
            proc.stdin.close()

def _validate_pool_config(config):
    num_zones = config.get('num_zones', 1)
    if num_zones > 1:
        log.info(
            "num_zones=%d detected. Ensure osd_pool_default_flag_ec_optimizations "
            "is set to true in ceph configuration.", num_zones
        )
    
    if 'erasure_code_profile' in config and not config.get('ec_pool', False):
        raise ValueError(
            "erasure_code_profile specified but ec_pool is not true"
        )
    
    if config.get('erasure_code_use_overwrites', False) and not config.get('ec_pool', False):
        raise ValueError(
            "erasure_code_use_overwrites requires ec_pool to be true"
        )
    
    if 'erasure_code_crush' in config and not config.get('ec_pool', False):
        raise ValueError(
            "erasure_code_crush specified but ec_pool is not true"
        )

def io_sequence_pool_args(pool_dump):
    """
    --disable_pool_ec_optimizations for an erasure coded pool without EC
    optimizations: ceph_test_rados_io_sequence turns allow_ec_optimizations
    on for the pool unless told not to, which would undo a legacy EC facet.
    """
    flags = pool_dump.get('flags_names', '').split(',')
    if pool_dump.get('erasure_code_profile') and 'ec_optimizations' not in flags:
        return ['--disable_pool_ec_optimizations']
    return []


def crimson_job(job_config):
    """
    True when the ceph task runs crimson-osd (crimson_compat, which
    qa/osd_type/crimson sets through overrides).
    """
    if job_config.get('overrides', {}).get('ceph', {}).get('crimson_compat'):
        return True
    for t in job_config.get('tasks', []):
        if (t.get('ceph') or {}).get('crimson_compat'):
            return True
    return False


def io_sequence_args(args, crimson):
    """
    crimson-osd has no EC error injects, so --testrecovery would fail on
    its first inject; run the same sequences without them.
    """
    if crimson and '--testrecovery' in args:
        log.info('crimson-osd has no EC error injects: '
                 'running io_sequence without --testrecovery')
        return [a for a in args if a != '--testrecovery']
    return args


@contextlib.contextmanager
def task(ctx, config):
    """
    Run RadosModel-based integration tests.

    The config should be as follows::

        rados:
          clients: [client list]
          ops: <number of ops>
          objects: <number of objects to use>
          max_in_flight: <max number of operations in flight>
          object_size: <size of objects in bytes>
          min_stride_size: <minimum write stride size in bytes>
          max_stride_size: <maximum write stride size in bytes>
          op_weights: <dictionary mapping operation type to integer weight>
          runs: <number of times to run> - the pool is remade between runs
          ec_pool: use an ec pool
          erasure_code_profile: profile to use with the erasure coded pool
          erasure_code_crush: crush rule configuration for erasure coded pool
          fast_read: enable ec_pool's fast_read
          min_size: set the min_size of created pool
          pool_snaps: use pool snapshots instead of selfmanaged snapshots
          write_fadvise_dontneed: write behavior like with LIBRADOS_OP_FLAG_FADVISE_DONTNEED.
                                  This mean data don't access in the near future.
                                  Let osd backend don't keep data in cache.
          pct_update_delay: delay before primary propogates pct on write pause,
                            defaults to 5s if balance_reads is set
          final_verify: after the run, read every object and compare the pool
                        listing with the model
          io_sequence: run ceph_test_rados_io_sequence on the pool instead of
                       ceph_test_rados, with io_sequence['args'] (the op and
                       object options above are ignored)
          compact_before_verify: compact every OSD before the final
                                 verification; set bluestore async db
                                 compaction to false so that it is done
                                 when the OSD answers
          use-pool-config: if true, read pool configuration from overrides/ceph/pool-config
                          instead of from tasks/rados (default: false)

    For example::

        tasks:
        - ceph:
        - rados:
            clients: [client.0]
            ops: 1000
            max_seconds: 0   # 0 for no limit
            objects: 25
            max_in_flight: 16
            object_size: 4000000
            min_stride_size: 1024
            max_stride_size: 4096
            op_weights:
              read: 20
              write: 10
              delete: 2
              snap_create: 3
              rollback: 2
              snap_remove: 0
            ec_pool: create an ec pool, defaults to False
            erasure_code_use_overwrites: test overwrites, default false
            erasure_code_profile:
              name: teuthologyprofile
              k: 2
              m: 1
              crush-failure-domain: osd
            pool_snaps: true
            write_fadvise_dontneed: true
            runs: 10
        - interactive:

    For example (new pool-config style)::

        overrides:
          ceph:
            pool-config:
              ec_pool: true
              erasure_code_profile:
                name: isa42profile
                plugin: isa
                k: 4
                m: 2
                technique: reed_sol_van
                crush-failure-domain: osd
              num_zones: 2
              fast_read: true
        tasks:
        - ceph:
        - rados:
            use-pool-config: true
            clients: [client.0]
            ops: 4000
            objects: 50
            op_weights:
              read: 100
              write: 0
              append: 100
              delete: 50
        - interactive:

    Optionally, you can provide the pool name to run against:

        tasks:
        - ceph:
        - exec:
            client.0:
              - ceph osd pool create foo
        - rados:
            clients: [client.0]
            pools: [foo]
            ...

    Alternatively, you can provide a pool prefix:

        tasks:
        - ceph:
        - exec:
            client.0:
              - ceph osd pool create foo.client.0
        - rados:
            clients: [client.0]
            pool_prefix: foo
            ...

    The tests are run asynchronously, they are not complete when the task
    returns. For instance:

        - rados:
            clients: [client.0]
            pools: [ecbase]
            ops: 4000
            objects: 500
            op_weights:
              read: 100
              write: 100
              delete: 50
              copy_from: 50
        - print: "**** done rados ec-cache-agent (part 2)"

     will run the print task immediately after the rados tasks begins but
     not after it completes. To make the rados task a blocking / sequential
     task, use:

        - sequential:
          - rados:
              clients: [client.0]
              pools: [ecbase]
              ops: 4000
              objects: 500
              op_weights:
                read: 100
                write: 100
                delete: 50
                copy_from: 50
        - print: "**** done rados ec-cache-agent (part 2)"

    """
    log.info('Beginning rados...')
    assert isinstance(config, dict), \
        "please list clients to run on"

    log.info("config is {config}".format(config=str(config)))
    overrides = ctx.config.get('overrides', {})
    log.info("overrides is {overrides}".format(overrides=str(overrides)))
    
    use_pool_config = config.get('use-pool-config', False)
    
    if use_pool_config:
        log.info("Using pool configuration from overrides/ceph/pool-config")
        pool_config = overrides.get('ceph', {}).get('pool-config', {})
        
        if pool_config:
            log.info("pool-config is {pool_config}".format(pool_config=str(pool_config)))

            pool_settings = [
                'ec_pool',
                'erasure_code_use_overwrites',
                'erasure_code_profile',
                'erasure_code_crush',
                'fast_read',
                'min_size',
                'num_zones',
            ]
            
            for setting in pool_settings:
                if setting in pool_config:
                    # Don't override if already set in config (config takes precedence)
                    if setting not in config:
                        config[setting] = pool_config[setting]
                        log.info("Set {setting} from pool-config: {value}".format(
                            setting=setting, value=pool_config[setting]))

            crush_map_config = pool_config.get('crush_map_config', {})
            if crush_map_config and 'osd_failure_domain' not in config:
                failure_domain = crush_map_config.get('failure_domain')
                if failure_domain is not None:
                    config['osd_failure_domain'] = failure_domain
                    log.info("Set osd_failure_domain from crush_map_config: %s",
                             failure_domain)
        else:
            log.warning("use-pool-config is true but no pool-config found in overrides/ceph")
    
    teuthology.deep_merge(config, overrides.get('rados', {}))
    log.info("config after merge is {config}".format(config=str(config)))
    
    _validate_pool_config(config)

    object_size = int(config.get('object_size', 4000000))
    op_weights = config.get('op_weights', {})
    testdir = teuthology.get_testdir(ctx)
    pct_update_delay = None
    args = [
        'adjust-ulimits',
        'ceph-coverage',
        '{tdir}/archive/coverage'.format(tdir=testdir),
        'daemon-helper',
        'kill', 
        'ceph_test_rados']
    if config.get('ec_pool', False):
        if not config.get('erasure_code_use_overwrites', False):
            args.extend(['--ec-pool'])
    if config.get('no_omap', False):
        args.extend(['--no-omap'])
    if config.get('write_fadvise_dontneed', False):
        args.extend(['--write-fadvise-dontneed'])
    if config.get('set_redirect', False):
        args.extend(['--set_redirect'])
    if config.get('set_chunk', False):
        args.extend(['--set_chunk'])
    if config.get('enable_dedup', False):
        args.extend(['--enable_dedup'])
    if config.get('low_tier_pool', None):
        args.extend(['--low_tier_pool', config.get('low_tier_pool', None)])
    if config.get('dedup_chunk_size', False):
        args.extend(['--dedup_chunk_size', config.get('dedup_chunk_size', None)] )
    if config.get('dedup_chunk_algo', False):
        args.extend(['--dedup_chunk_algo', config.get('dedup_chunk_algo', None)])
    if config.get('pool_snaps', False):
        args.extend(['--pool-snaps'])
    if config.get('balance_reads', False):
        args.extend(['--balance-reads'])
        pct_update_delay = config.get('pct_update_delay', 5)
    if config.get('osd_min_split_replica_read_size', None) is not None:
        args.extend(['--min-split-size',
                     str(config.get('osd_min_split_replica_read_size'))])
    if config.get('localize_reads', False):
        args.extend(['--localize-reads'])
    if config.get('max_attr_len', None):
        args.extend(['--max-attr-len', str(config.get('max_attr_len'))])
    if config.get('migrate_pool', False):
        args.extend(['--migrate-pool'])
    if config.get('migration_enable_ec_optimizations', False):
        args.extend(['--migration-enable-ec-optimizations'])
    migration_interval = config.get('migration_interval')
    if migration_interval is not None:
        args.extend(['--migration-interval', str(migration_interval)])
    if config.get('compact_before_verify', False):
        args.extend(['--compact-before-verify'])
    elif config.get('final_verify', False):
        args.extend(['--final-verify'])

    args.extend([
        '--max-ops', str(config.get('ops', 10000)),
        '--objects', str(config.get('objects', 500)),
        '--max-in-flight', str(config.get('max_in_flight', 16)),
        '--size', str(object_size),
        '--min-stride-size', str(config.get('min_stride_size', object_size // 10)),
        '--max-stride-size', str(config.get('max_stride_size', object_size // 5)),
        '--max-seconds', str(config.get('max_seconds', 0))
        ])

    weights = {}
    weights['read'] = 100
    weights['write'] = 100
    weights['delete'] = 10
    # Parallel of the op_types in test/osd/TestRados.cc
    for field in [
        # read handled above
        # write handled above
        # delete handled above
        "snap_create",
        "snap_remove",
        "rollback",
        "setattr",
        "rmattr",
        "watch",
        "copy_from",
        "hit_set_list",
        "is_dirty",
        "undirty",
        "cache_flush",
        "cache_try_flush",
        "cache_evict",
        "append",
        "write",
        "read",
        "delete",
        "set_chunk",
        "tier_promote",
        "tier_evict",
        "tier_promote",
        "tier_flush",
        "remove_create",
        "writesame",
        ]:
        if field in op_weights:
            weights[field] = op_weights[field]

    if config.get('write_append_excl', True):
        if 'write' in weights:
            weights['write'] = weights['write'] // 2
            weights['write_excl'] = weights['write']

        if 'append' in weights:
            weights['append'] = weights['append'] // 2
            weights['append_excl'] = weights['append']

    for op, weight in weights.items():
        args.extend([
            '--op', op, str(weight)
        ])

    io_sequence = config.get('io_sequence')
    if io_sequence is not None:
        # same pools, runs and watchdog; the allow flags stop the tool
        # changing cluster-wide settings under the thrasher
        args = args[:args.index('ceph_test_rados')] + [
            'ceph_test_rados_io_sequence',
            '--allow_pool_autoscaling',
            '--allow_pool_balancer',
            '--allow_pool_scrubbing',
            '--allow_pool_deep_scrubbing',
        ] + io_sequence_args([str(a) for a in io_sequence.get('args', [])],
                             crimson_job(ctx.config))
        

    def thread():
        """Thread spawned by gevent"""
        clients = ['client.{id}'.format(id=id_) for id_ in teuthology.all_roles_of_type(ctx.cluster, 'client')]
        log.info('clients are %s' % clients)
        manager = ctx.managers['ceph']
        if config.get('ec_pool', False):
            profile = config.get('erasure_code_profile', {})
            profile_name = profile.get('name', 'teuthologyprofile')
            crush_prof = config.get('erasure_code_crush', {})
            crush_name = None
            if crush_prof:
                crush_name = crush_prof.get('name', 'teuthologycrush')

        else:
            profile_name = None
            crush_name = None

        cluster = config.get("cluster", "ceph")

        for i in range(int(config.get('runs', '1'))):
            log.info("starting run %s out of %s", str(i), config.get('runs', '1'))
            # the profile and the CRUSH rule of an erasure coded pool are
            # deleted with the last pool that uses them, so set them up for
            # every run
            if profile_name:
                manager.create_erasure_code_profile(profile_name, profile)
            if crush_name:
                manager.create_erasure_code_crush_rule(
                    crush_name, crush_prof,
                    num_zones=config.get('num_zones', None),
                    erasure_code_profile_name=profile_name)
            if config.get('migrate_pool', False):
                # Pool migration needs vampire clients. By now the read
                # balancer (reef), an msr EC profile (squid) or the suite's
                # initial setting may have left it lower. Release names
                # sort alphabetically, so only raise it, never lower it.
                dump = json.loads(manager.raw_cluster_cmd(
                    'osd', 'dump', '--format=json'))
                if dump['require_min_compat_client'] < 'vampire':
                    manager.raw_cluster_cmd(
                        'osd', 'set-require-min-compat-client', 'vampire')
            tests = {}
            existing_pools = config.get('pools', [])
            created_pools = []
            for role in config.get('clients', clients):
                assert isinstance(role, str)
                PREFIX = 'client.'
                assert role.startswith(PREFIX)
                id_ = role[len(PREFIX):]

                pool = config.get('pool', None)
                if not pool and existing_pools:
                    pool = existing_pools.pop()
                else:
                    pool = manager.create_pool_with_unique_name(
                        erasure_code_profile_name=profile_name,
                        erasure_code_crush_rule_name=crush_name,
                        erasure_code_use_overwrites=
                            config.get('erasure_code_use_overwrites', False),
                        num_zones=config.get('num_zones', None),
                        osd_failure_domain=config.get('osd_failure_domain', None),
                    )
                    created_pools.append(pool)
                    if config.get('fast_read', False):
                        manager.raw_cluster_cmd(
                            'osd', 'pool', 'set', pool, 'fast_read', 'true')
                    if pct_update_delay:
                        manager.raw_cluster_cmd(
                            'osd', 'pool', 'set', pool,
                            'pct_update_delay', str(pct_update_delay))
                    min_size = config.get('min_size', None)
                    if min_size is not None:
                        manager.raw_cluster_cmd(
                            'osd', 'pool', 'set', pool, 'min_size', str(min_size))

                pool_args = ["--pool", pool]
                if io_sequence is not None:
                    pool_args += io_sequence_pool_args(manager.get_pool_dump(pool))
                (remote,) = ctx.cluster.only(role).remotes.keys()
                proc = remote.run(
                    args=["CEPH_CLIENT_ID={id_}".format(id_=id_)] + args +
                    pool_args,
                    logger=log.getChild("rados.{id}".format(id=id_)),
                    stdin=run.PIPE,
                    wait=False
                    )
                tests[id_] = proc

            watched_process: CephTestRados = CephTestRados(ctx, config, cluster, tests)
            ctx.ceph[cluster].watched_processes.append(watched_process)
            try:
                run.wait(tests.values())
            except Exception as e:
                watched_process.set_exception(e)

            run.wait(tests.values())

            # If test has failed then don't try to clean up
            if watched_process.exception:
                raise watched_process.exception

            wait_for_all_active_clean_pgs = config.get("wait_for_all_active_clean_pgs", False)
            # usually set when we do min_size testing.
            if wait_for_all_active_clean_pgs:
                # Make sure we finish the test first before deleting the pool.
                # Mainly used for test_pool_min_size
                manager.wait_for_clean()
                manager.wait_for_all_osds_up(timeout=1800)

            for pool in created_pools:
                manager.wait_snap_trimming_complete(pool)
                manager.remove_pool(pool)

    running = gevent.spawn(thread)

    try:
        yield
    finally:
        log.info('joining rados')
        running.get()
