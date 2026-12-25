"""
Rados benchmarking
"""
import contextlib
import logging
import shlex
import time

from teuthology.orchestra import run
from teuthology import misc as teuthology
from teuthology.exceptions import CommandFailedError


log = logging.getLogger(__name__)


def count_objects(manager, pools, tries=3):
    for i in range(tries):
        try:
            return sum(manager.get_pool_df(pool)['objects']
                       for pool in set(pools))
        except Exception as e:
            log.info('cannot read the object count of %s: %s', pools, e)
            time.sleep(10)
    return None


def wait_for_bench(manager, procs, pools, timeout, window=900):
    """
    Wait for the rados bench runs to finish.

    A run's cleanup deletes its objects one by one, which can take longer
    than 'timeout' while its pool is degraded. Once 'timeout' has passed,
    keep waiting for as long as the pools lose objects in each 'window'
    seconds.
    """
    procs = list(procs)
    deadline = time.time() + timeout
    objects = None
    while not all(p.finished for p in procs):
        if time.time() >= deadline:
            now = count_objects(manager, pools)
            if now is None:
                raise RuntimeError(
                    f'radosbench did not finish within {timeout}s, and the '
                    f'object count of its pools {pools} could not be read')
            if objects is not None and now >= objects:
                raise RuntimeError(
                    f'radosbench did not finish within {timeout}s, and its '
                    f'pools {pools} went from {objects} to {now} objects in '
                    f'the last {window}s')
            log.info('radosbench is still cleaning up, %d objects left: '
                     'waiting up to %ds more', now, window)
            objects = now
            deadline = time.time() + window
        time.sleep(6)
    run.wait(procs)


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

@contextlib.contextmanager
def task(ctx, config):
    """
    Run radosbench

    The config should be as follows:

    radosbench:
        extra_args: ...
        auth_exit_on_failure: <int>
        clients: [client list]
        expected_rc: <int>
        time: <seconds to run>
        pool: <pool to use>
        size: write size to use
        concurrency: max number of outstanding writes (16)
        objectsize: object size to use
        max_objects: stop a write run once this many objects have been
                     written, i.e. cap it at max_objects * objectsize bytes.
                     Applies on top of 'time', whichever comes first.
                     0 (the default) means no limit.
        unique_pool: use a unique pool, defaults to False
        ec_pool: create an ec pool, defaults to False
        create_pool: create pool, defaults to True
        erasure_code_profile:
          name: teuthologyprofile
          k: 2
          m: 1
          crush-failure-domain: osd
        erasure_code_crush:
          name: teuthologycrush
          type: erasure
          ...
        erasure_code_use_overwrites: test overwrites, default false
        fast_read: enable ec_pool's fast_read
        min_size: set the min_size of created pool
        num_zones: number of zones for stretched pools
        cleanup: false (defaults to true)
        type: <write|seq|rand> (defaults to write)
        use-pool-config: if true, read pool configuration from overrides/ceph/pool-config
                        instead of from tasks/radosbench (default: false)

    example:

    tasks:
    - ceph:
    - radosbench:
        clients: [client.0]
        time: 360
    - interactive:

    example (new pool-config style):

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
          erasure_code_crush:
            name: teuthologycrush
            type: erasure
          fast_read: true
    tasks:
    - ceph:
    - radosbench:
        use-pool-config: true
        clients: [client.0]
        time: 360
    - interactive:
    """
    log.info('Beginning radosbench...')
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
    
    _validate_pool_config(config)
    
    radosbench = {}
    pools = []

    testdir = teuthology.get_testdir(ctx)
    manager = ctx.managers['ceph']
    runtype = config.get('type', 'write')

    config_extra_args = shlex.split(config.setdefault('extra_args', ''))
    expected_rc = config.setdefault('expected_rc', 0)

    create_pool = config.get('create_pool', True)
    for role in config.get(
            'clients',
            list(map(lambda x: 'client.' + x,
                     teuthology.all_roles_of_type(ctx.cluster, 'client')))):
        assert isinstance(role, str)
        (_, id_) = role.split('.', 1)
        (remote,) = ctx.cluster.only(role).remotes.keys()

        if config.get('ec_pool', False):
            profile = config.get('erasure_code_profile', {})
            profile_name = profile.get('name', 'teuthologyprofile')
            manager.create_erasure_code_profile(profile_name, profile)
            crush_prof = config.get('erasure_code_crush', {})
            crush_name = None
            if crush_prof:
                crush_name = crush_prof.get('name', 'teuthologycrush')
                manager.create_erasure_code_crush_rule(
                    crush_name, crush_prof,
                    num_zones=config.get('num_zones', None),
                    erasure_code_profile_name=profile_name)
        else:
            profile_name = None
            crush_name = None

        cleanup = []
        if not config.get('cleanup', True):
            cleanup = ['--no-cleanup']
        write_to_omap = []
        if config.get('write-omap', False):
            write_to_omap = ['--write-omap']
            log.info('omap writes')

        pool = config.get('pool', 'data')
        if create_pool:
            if pool != 'data':
                manager.create_pool(
                    pool,
                    erasure_code_profile_name=profile_name,
                    erasure_code_crush_rule_name=crush_name,
                    erasure_code_use_overwrites=config.get('erasure_code_use_overwrites', False),
                    num_zones=config.get('num_zones', None),
                    osd_failure_domain=config.get('osd_failure_domain', None),
                )
            else:
                pool = manager.create_pool_with_unique_name(
                    erasure_code_profile_name=profile_name,
                    erasure_code_crush_rule_name=crush_name,
                    erasure_code_use_overwrites=config.get('erasure_code_use_overwrites', False),
                    num_zones=config.get('num_zones', None),
                    osd_failure_domain=config.get('osd_failure_domain', None),
                )
            
            if config.get('fast_read', False):
                manager.raw_cluster_cmd(
                    'osd', 'pool', 'set', pool, 'fast_read', 'true')
            
            min_size = config.get('min_size', None)
            if min_size is not None:
                manager.raw_cluster_cmd(
                    'osd', 'pool', 'set', pool, 'min_size', str(min_size))

        concurrency = config.get('concurrency', 16)

        cmd = [
            'adjust-ulimits',
            'ceph-coverage',
            '{tdir}/archive/coverage',
            'rados',
        ]
        extra_args = [
            *config_extra_args,
            '--no-log-to-stderr',
            f'--name={role}',
            f'--pool={pool}',
        ]
        auth_exit_on_failure = config.get('auth_exit_on_failure', None)
        if auth_exit_on_failure is not None:
            extra_args.append(f'--auth_exit_on_failure={auth_exit_on_failure}')

        bench_args = [
            'bench',
            f'--concurrent-ios={concurrency}',
        ]

        # rados bench only accepts these on a write run; a seq/rand run picks
        # the sizes up from the benchmark metadata written by the write run.
        size_args = []
        osize = config.get('objectsize', 65536)
        if osize > 0:
            size_args.append(f'--object-size={osize}')
        size = config.get('size', 65536)
        if size > 0:
            size_args.append(f'--block-size={size}')
        max_objects = config.get('max_objects', 0)
        if max_objects > 0:
            size_args.append(f'--max-objects={max_objects}')

        # If doing a reading run then populate data
        if runtype == "write":
            bench_args += size_args
        else:
            proc = remote.run(
                args=[
                    "/bin/sh", "-c",
                    " ".join([*cmd,
                              *extra_args,
                              *bench_args,
                              *size_args,
                              str(60),
                              "write",
                              "--no-cleanup"
                          ]).format(tdir=testdir),
                ],
            logger=log.getChild('radosbench.{id}'.format(id=id_)),
            wait=True
            )

        proc = remote.run(
            args=[
                "/bin/sh", "-c",
                " ".join([*cmd,
                          *extra_args,
                          *bench_args,
                          str(config.get('time', 360)),
                          runtype,
                          *write_to_omap,
                          *cleanup,
                          ]).format(tdir=testdir),
                ],
            logger=log.getChild('radosbench.{id}'.format(id=id_)),
            stdin=run.PIPE,
            wait=False
            )
        radosbench[id_] = proc
        pools.append(pool)

    try:
        yield
    finally:
        timeout = config.get('time', 360) * 30 + 300
        log.info('joining radosbench (timing out after %ss)', timeout)
        try:
            wait_for_bench(manager, radosbench.values(), pools, timeout)
        except CommandFailedError:
            for p in radosbench.values():
                if p.exitstatus == expected_rc:
                    pass
                else:
                    raise
        else:
            if expected_rc != 0:
                raise RuntimeError("expected radosbench failure")

        if pool != 'data' and create_pool:
            manager.remove_pool(pool)
