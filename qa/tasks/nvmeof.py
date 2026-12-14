import logging
import random
import time
import json
from collections import defaultdict
from datetime import datetime
from io import StringIO
from textwrap import dedent
from gevent.event import Event
from gevent.greenlet import Greenlet
from teuthology.task import Task
from teuthology import misc, contextutil
from teuthology.exceptions import ConfigError
from teuthology.orchestra import run
from tasks.util import get_remote_for_role
from tasks.cephadm import _shell
from tasks.thrasher import Thrasher

log = logging.getLogger(__name__)

conf_file = '/etc/ceph/nvmeof.env'
gw_yaml_file = '/etc/ceph/nvmeof-gw.yaml'

class Nvmeof(Task):
    """
    Setup nvmeof gateway on client and then share gateway config to target host.
    tasks:
        - nvmeof:
            installer: host.a     // or 'nvmeof.nvmeof.a' 
            version: default
            rbd:
                pool_name: mypool
                rbd_size: 1024
            gateway_config:
                namespaces_count: 10
                cli_version: latest
                create_mtls_secrets: False 

    You can pass extra conf file to override above setup values:

    overrides: 
        nvmeof:
            gw_image: quay.io/ceph/nvmeof:devel
            gateway_config:
                subsystems_count: 3
                namespaces_count: 20
                cli_image: quay.io/ceph/nvmeof-cli:devel
                    
    """

    def setup(self):
        super(Nvmeof, self).setup()
        try:
            host = self.config['installer']
        except KeyError:
            raise ConfigError('nvmeof requires a installer host to deploy service') 
        self.cluster_name, _, _ = misc.split_role(host)
        self.remote = get_remote_for_role(self.ctx, host)  
        overrides = self.ctx.config.get('overrides', {})
        misc.deep_merge(self.config, overrides.get('nvmeof', {}))

    def begin(self):
        super(Nvmeof, self).begin()
        self._set_defaults()
        self.deploy_nvmeof()
        self.set_gateway_cfg()

    def _set_defaults(self):
        self.gateway_image = self.config.get('gw_image', 'default')

        rbd_config = self.config.get('rbd', {})
        self.rbd_poolname = rbd_config.get('pool_name', 'mypool')
        self.image_name_prefix = rbd_config.get('image_name_prefix', 'myimage')
        self.rbd_size = rbd_config.get('rbd_size', 1024*8)

        gateway_config = self.config.get('gateway_config', {})
        self.cli_image = gateway_config.get('cli_image', 'quay.io/ceph/nvmeof-cli:latest')
        self.enable_groups = bool(gateway_config.get('enable_groups', True))
        self.groups_count = gateway_config.get('groups_count', 1)
        self.groups_prefix = gateway_config.get('groups_prefix', 'mygroup') 
        self.nqn_prefix = gateway_config.get('subsystem_nqn_prefix', 'nqn.2016-06.io.spdk:cnode')
        self.subsystems_count = gateway_config.get('subsystems_count', 1) 
        self.namespaces_count = gateway_config.get('namespaces_count', 1) # namepsaces per subsystem
        self.bdev = gateway_config.get('bdev', 'mybdev')
        self.serial = gateway_config.get('serial', 'SPDK00000000000001')
        self.port = gateway_config.get('port', '4420')
        self.srport = gateway_config.get('srport', '5500')
        self.create_mtls_secrets = gateway_config.get('create_mtls_secrets', False)
        self.auto_pool_create = gateway_config.get('auto_pool_create', False)
        self.nvmeof_poolname = self.rbd_poolname
        if self.auto_pool_create:
            self.nvmeof_poolname = ".nvmeof"

    def deploy_nvmeof(self):
        """
        Deploy nvmeof gateway.
        """
        log.info('[nvmeof]: deploying nvmeof gateway...')
        if not hasattr(self.ctx, 'ceph'):
            self.ctx.ceph = {}
        fsid = self.ctx.ceph[self.cluster_name].fsid

        nodes = []
        daemons = {}

        for remote, roles in self.ctx.cluster.remotes.items():
            for role in [r for r in roles
                         if misc.is_type('nvmeof', self.cluster_name)(r)]:
                c_, _, id_ = misc.split_role(role)
                log.info('Adding %s on %s' % (role, remote.shortname))
                nodes.append(remote.shortname + '=' + id_)
                daemons[role] = (remote, id_)

        if nodes:
            gw_image = self.gateway_image
            if (gw_image != "default"):
                log.info(f'[nvmeof]: ceph config set mgr mgr/cephadm/container_image_nvmeof {gw_image}')
                _shell(self.ctx, self.cluster_name, self.remote, [
                    'ceph', 'config', 'set', 'mgr', 
                    'mgr/cephadm/container_image_nvmeof',
                    gw_image
                ])

            poolname = self.rbd_poolname
            nvmeof_poolname = self.nvmeof_poolname

            log.info(f'[nvmeof]: ceph osd pool create {poolname}')
            _shell(self.ctx, self.cluster_name, self.remote, [
                'ceph', 'osd', 'pool', 'create', poolname
            ])

            log.info(f'[nvmeof]: rbd pool init {poolname}')
            _shell(self.ctx, self.cluster_name, self.remote, [
                'rbd', 'pool', 'init', poolname
            ])

            if self.enable_groups:
                group_to_nodes = defaultdict(list)
                for index, node in enumerate(nodes):
                    group_name = self.groups_prefix + str(index % int(self.groups_count))
                    group_to_nodes[group_name] += [node]
                for group_name in group_to_nodes:
                    gp_nodes = group_to_nodes[group_name]
                    if self.auto_pool_create:
                        log.info(f'[nvmeof]: ceph orch apply nvmeof {group_name}') 
                        _shell(self.ctx, self.cluster_name, self.remote, [
                            'ceph', 'orch', 'apply', 'nvmeof', '--group', group_name,
                            '--placement', ';'.join(gp_nodes)
                        ])
                    else:
                        log.info(f'[nvmeof]: ceph orch apply nvmeof {nvmeof_poolname} {group_name}')
                        _shell(self.ctx, self.cluster_name, self.remote, [
                            'ceph', 'orch', 'apply', 'nvmeof', '--pool',nvmeof_poolname, '--group', group_name,
                            '--placement', ';'.join(gp_nodes)
                        ])
            else:
                _shell(self.ctx, self.cluster_name, self.remote, [
                        'ceph', 'orch', 'apply', 'nvmeof', nvmeof_poolname,
                        '--placement', ';'.join(nodes)
                ])

            total_images = int(self.namespaces_count) * int(self.subsystems_count)
            log.info(f'[nvmeof]: creating {total_images} images')
            rbd_create_cmd = []
            for i in range(1, total_images + 1):
                imagename = self.image_name_prefix + str(i)
                rbd_create_cmd += ['rbd', 'create', f'{poolname}/{imagename}', '--size', f'{self.rbd_size}', run.Raw(';')]           
            _shell(self.ctx, self.cluster_name, self.remote, rbd_create_cmd)     

        for role, i in daemons.items():
            remote, id_ = i
            _shell(self.ctx, self.cluster_name, remote, [
                'ceph', 'orch', 'ls', 'nvmeof', '--export', run.Raw('>'), gw_yaml_file
            ])
            self.ctx.daemons.register_daemon(
                remote, 'nvmeof', id_,
                cluster=self.cluster_name,
                fsid=fsid,
                logger=log.getChild(role),
                wait=False,
                started=True,
            )
        log.info("[nvmeof]: executed deploy_nvmeof successfully!")

    def write_mtls_config(self, gateway_ips):
        log.info("[nvmeof]: writing mtls config...")
        allowed_ips = ""
        for ip in gateway_ips:
            allowed_ips += ("IP:" + ip + ",")
        self.remote.run(
            args=[
                "sudo", "openssl", "req", "-x509", "-newkey", "rsa:4096", "-nodes", "-keyout", "/etc/ceph/server.key",
                "-out", "/etc/ceph/server.crt", "-days", "3650", "-subj", "/CN=my.server", "-addext", f"subjectAltName={allowed_ips[:-1]}" 
            ]
        )
        self.remote.run(
            args=[
                "sudo", "openssl", "req", "-x509", "-newkey", "rsa:4096", "-nodes", "-keyout", "/etc/ceph/client.key",
                "-out", "/etc/ceph/client.crt", "-days", "3650", "-subj", "/CN=client1"
            ]
        )
        secrets_files = {"/etc/ceph/server.key": None, 
                 "/etc/ceph/server.crt": None, 
                 "/etc/ceph/client.key": None, 
                 "/etc/ceph/client.crt": None, 
                }
        for file in secrets_files.keys():
            secrets_files[file] = self.remote.read_file(path=file, sudo=True)

        for remote in self.ctx.cluster.remotes.keys():
            for remote_file in secrets_files.keys():
                data = secrets_files[remote_file]
                remote.sudo_write_file(path=remote_file, data=data, mode='0644')
        log.info("[nvmeof]: written mtls config!")

    def set_gateway_cfg(self):
        log.info('[nvmeof]: running set_gateway_cfg...')
        ip_address = self.remote.ip_address
        gateway_names = []
        gateway_ips = []
        nvmeof_daemons = self.ctx.daemons.iter_daemons_of_role('nvmeof', cluster=self.cluster_name)
        for daemon in nvmeof_daemons:
            gateway_names += [daemon.remote.shortname]
            gateway_ips += [daemon.remote.ip_address]
        conf_data = dedent(f"""
            NVMEOF_GATEWAY_IP_ADDRESSES={",".join(gateway_ips)}
            NVMEOF_GATEWAY_NAMES={",".join(gateway_names)}
            NVMEOF_DEFAULT_GATEWAY_IP_ADDRESS={ip_address}
            NVMEOF_DEFAULT_GATEWAY_HOSTNAME={self.remote.shortname}
            NVMEOF_CLI_IMAGE="{self.cli_image}"
            NVMEOF_SUBSYSTEMS_PREFIX={self.nqn_prefix}
            NVMEOF_SUBSYSTEMS_COUNT={self.subsystems_count}
            NVMEOF_NAMESPACES_COUNT={self.namespaces_count}
            NVMEOF_PORT={self.port}
            NVMEOF_SRPORT={self.srport}
            """)
        for remote in self.ctx.cluster.remotes.keys():
            remote.write_file(
                path=conf_file,
                data=conf_data,
                sudo=True
            )
        if self.create_mtls_secrets: 
            self.write_mtls_config(gateway_ips)
        log.info("[nvmeof]: executed set_gateway_cfg successfully!")
    
    def teardown(self):
        log.info("[nvmeof] Disconnecting any nvmeof initiator connections")
        for remote in self.ctx.cluster.remotes.keys():
            remote.sh('sudo nvme disconnect-all', check_status=False)
        log.info("[nvmeof] Removing nvmeof service")
        _shell(self.ctx, self.cluster_name, self.remote, [
            'ceph', 'orch', 'host', 'ls'
        ])
        for i in range(self.groups_count):
            group_name = self.groups_prefix + str(i)
            service_name = f"nvmeof.{self.nvmeof_poolname}.{group_name}"
            _shell(self.ctx, self.cluster_name, self.remote, [
                'ceph', 'orch', 'rm', service_name
            ])
        _shell(self.ctx, self.cluster_name, self.remote, [
            'ceph', 'orch', 'host', 'ls'
        ])
        log.info("[nvmeof] Nvmeof teardown completed!")


class NvmeofThrasher(Thrasher, Greenlet):
    """
    How it works::

    - pick a nvmeof daemon
    - kill it
    - wait for other thrashers to finish thrashing (if switch_thrashers True) 
    - sleep for 'revive_delay' seconds
    - do some checks after thrashing ('do_checks' method) 
    - revive daemons
    - wait for other thrashers to finish reviving (if switch_thrashers True)
    - sleep for 'thrash_delay' seconds
    - do some checks after reviving ('do_checks' method) 

    
    Options::

    seed                Seed to use on the RNG to reproduce a previous
                        behavior (default: None; i.e., not set) 
    checker_host:       Initiator client on which verification tests would 
                        run during thrashing (mandatory option)
    switch_thrashers:   Toggle this to switch between thrashers so it waits until all
                        thrashers are done thrashing before proceeding. And then
                        wait until all thrashers are done reviving before proceeding.
                        (default: false)          
    randomize:          Enables randomization and use the max/min values. (default: true)
    max_thrash:         Maximum number of daemons that can be thrashed at a time. 
                        (default: num_of_daemons-1, minimum of 1 daemon should be up)
    min_thrash_delay:   Minimum number of seconds to delay before thrashing again. 
                        (default: 60)
    max_thrash_delay:   Maximum number of seconds to delay before thrashing again. 
                        (default: min_thrash_delay + 30)
    min_revive_delay:   Minimum number of seconds to delay before bringing back a 
                        thrashed daemon. (default: 100)
    max_revive_delay:   Maximum number of seconds to delay before bringing back a 
                        thrashed daemon. (default: min_revive_delay + 30)

    daemon_max_thrash_times: 
                        For now, NVMeoF daemons have limitation that each daemon can 
                        be thrashed only 5 times in span of 30 mins. This option 
                        allows to set the amount of times it could be thrashed in a period
                        of time. (default: 5)
    daemon_max_thrash_period: 
                        This option goes with the above option. It sets the period of time
                        over which each daemons can be thrashed for daemon_max_thrash_times
                        amount of times. Time period in seconds. (default: 1800, i.e. 30mins)
    

    For example::
    tasks:
    - nvmeof.thrash:
        checker_host: 'client.3'
        switch_thrashers: True

    - mon_thrash:
        switch_thrashers: True

    - workunit:
        clients:
            client.3:
            - nvmeof/fio_test.sh --rbd_iostat
        env:
            RBD_POOL: mypool
            IOSTAT_INTERVAL: '10'
    
    """
    def __init__(self, ctx, config, daemons) -> None:
        super(NvmeofThrasher, self).__init__()

        if config is None:
            self.config = dict()
        self.config = config
        self.ctx = ctx
        self.daemons = daemons
        self.logger = log.getChild('[nvmeof.thrasher]')
        self.stopping = Event()
        if self.config.get("switch_thrashers"): 
            self.switch_thrasher = Event()
        self.checker_host = get_remote_for_role(self.ctx, self.config.get('checker_host'))
        self.devices = self._get_devices(self.checker_host)

        """ Random seed """
        self.random_seed = self.config.get('seed', None)
        if self.random_seed is None:
            self.random_seed = int(time.time())

        self.rng = random.Random()
        self.rng.seed(int(self.random_seed))

        """ Thrashing params """
        self.randomize = bool(self.config.get('randomize', True))
        self.max_thrash_daemons = int(self.config.get('max_thrash', len(self.daemons) - 1))

        # Limits on thrashing each daemon
        self.daemon_max_thrash_times = int(self.config.get('daemon_max_thrash_times', 4))
        self.daemon_max_thrash_period = int(self.config.get('daemon_max_thrash_period', 30 * 60)) # seconds

        self.min_thrash_delay = int(self.config.get('min_thrash_delay', 100))
        self.max_thrash_delay = int(self.config.get('max_thrash_delay', self.min_thrash_delay + 30))
        self.min_revive_delay = int(self.config.get('min_revive_delay', 100))
        self.max_revive_delay = int(self.config.get('max_revive_delay', self.min_revive_delay + 30))

    def _get_devices(self, remote):
        GET_DEVICE_CMD = "sudo nvme list --output-format=json | " \
            "jq -r '.Devices | sort_by(.NameSpace) | .[] | select(.ModelNumber == \"Ceph bdev Controller\") | .DevicePath'"
        devices = remote.sh(GET_DEVICE_CMD).split()
        return devices
    
    def log(self, x):
        self.logger.info(x)

    def _run(self): # overriding 
        try:
            self.do_thrash()
        except Exception as e:
            self.set_thrasher_exception(e)
            self.logger.exception("exception:")
            # allow successful completion so gevent doesn't see an exception...
            # The DaemonWatchdog will observe the error and tear down the test.
    
    def stop(self):
        self.stopping.set()

    def stop_and_join(self):
        """
        Stop the thrashing process and join the thread.
        """
        self.stop()
        return self.join()

    def do_checks(self):
        """
        Run some checks to see if everything is running well during thrashing.
        """
        self.log('display and verify stats:')
        max_retry = 5
        retry_delay = 30
        for retry in range(1, max_retry+1):
            try: 
                random_gateway_host = None
                initiator_host = self.checker_host 
                for d in self.daemons:
                    random_gateway_host = d.remote
                    d.remote.sh(d.status_cmd, check_status=False)
                random_gateway_host.run(args=['ceph', 'orch', 'ls'])
                random_gateway_host.run(args=['ceph', 'orch', 'ps', '--daemon-type', 'nvmeof'])
                random_gateway_host.run(args=['ceph', 'health', 'detail'])
                random_gateway_host.run(args=['ceph', '-s'])

                gw_show = random_gateway_host.sh('ceph nvme-gw show mypool mygroup0')
                gw_show_json = json.loads(gw_show)
                if gw_show_json["num-namespaces"] > 30:
                    retry_delay = int(gw_show_json["num-namespaces"]) / 3
                if '"CREATED"' in gw_show:
                    raise Exception("Some gateway is in CREATED state - in middle of restart")

                initiator_host.run(args=['sudo', 'nvme', 'list'])
                for dev in self.devices:
                    device_check_cmd = [
                        'sudo', 'nvme', 'list-subsys', dev,
                        run.Raw('|'), 'grep', 'live optimized'
                    ]
                    initiator_host.run(args=device_check_cmd)
                break
            except Exception:
                self.log(f"retry do_checks() for {retry} time")
                if retry == max_retry:
                    raise
                time.sleep(retry_delay) # blocking wait

    def switch_task(self):
        """
        Pause nvmeof thrasher till other thrashers are done with their iteration.
        This method would help to sync between multiple thrashers, like:
        1. thrasher-1 and thrasher-2: thrash daemons in parallel
        2. thrasher-1 and thrasher-2: revive daemons in parallel 
        This allows us to run some checks after each thrashing and reviving iteration.
        """
        if not hasattr(self, 'switch_thrasher'):
            return
        self.switch_thrasher.set()
        thrashers = self.ctx.ceph[self.config.get('cluster')].thrashers
        for t in thrashers:
            if not isinstance(t, NvmeofThrasher) and hasattr(t, 'switch_thrasher') and ( 
                isinstance(t.stopping, Event) and not t.stopping.is_set()
            ):
                other_thrasher = t
                self.log('switch_task: waiting for other thrasher')
                other_thrasher.switch_thrasher.wait(600)
                self.log('switch_task: done waiting for the other thrasher')
                other_thrasher.switch_thrasher.clear()

    def kill_daemon(self, daemon):
        kill_methods = [
            "ceph_daemon_stop",
            # "systemctl_stop",
            "daemon_remove",
        ]
        chosen_method = self.rng.choice(kill_methods)
        d_name = '%s.%s' % (daemon.type_, daemon.id_)
        self.log('kill {dname} by {method}'.format(
            dname=d_name, method=chosen_method))
        if chosen_method == "ceph_daemon_stop":
            daemon.remote.run(args=[
                "ceph", "orch", "daemon", "stop", d_name, "--force"
            ])
        elif chosen_method == "systemctl_stop":
            # To bypass is_started logic of CephadmUnit
            daemon.remote.sh(daemon.stop_cmd, check_status=False)
        elif chosen_method == "daemon_remove":
            daemon.remote.run(args=[
                "ceph", "orch", "daemon", "rm", d_name
            ])
            time.sleep(15) # blocking wait
        return chosen_method

    def revive_daemon(self, daemon, killed_method):
        name = '%s.%s' % (daemon.type_, daemon.id_)
        if killed_method == "ceph_daemon_stop":
            daemon.remote.run(args=[
                "ceph", "orch", "daemon", "restart",
                name, "--force"
            ])
        # note: temporarily use 'daemon start' to restart
        # daemons instead of 'systemctl start'
        elif killed_method == "systemctl_stop":
            daemon.remote.run(args=[
                "ceph", "orch", "daemon", "start",
                name
            ])
        elif killed_method == "daemon_remove": 
            self._wait_for_daemon(daemon)
        else:
            daemon.remote.run(args=[
                "ceph", "orch", "daemon", "start",
                name
            ])
    
    def _wait_for_daemon(self, daemon, tries=15):
        dname = '%s.%s' % (daemon.type_, daemon.id_)
        self.log(f'waiting for {dname} to start...') 
        retry = 1
        with contextutil.safe_while(sleep=20, tries=tries) as proceed:
            while proceed():
                out = daemon.remote.sh(daemon.status_cmd, check_status=False)
                if "running" in out:
                    break
                retry += 1
                self.log(f'waiting for {dname} to start (retry: {retry}/{tries})')

    def do_thrash(self):
        self.log('start thrashing')
        self.log(f'seed: {self.random_seed}, , '\
                 f'max thrash delay: {self.max_thrash_delay}, min thrash delay: {self.min_thrash_delay} '\
                 f'max revive delay: {self.max_revive_delay}, min revive delay: {self.min_revive_delay} '\
                 f'daemons: {len(self.daemons)} '\
                )
        daemons_thrash_history = defaultdict(list)
        summary = []

        while not self.stopping.is_set():
            killed_daemons = defaultdict(list)

            thrash_daemon_num = self.rng.randint(1, self.max_thrash_daemons)
            selected_daemons = self.rng.sample(self.daemons, thrash_daemon_num)
            for daemon in self.daemons:
                if daemon not in selected_daemons:
                    self.log(f'skipping daemon {daemon.id_} ...')
                    continue

                # For now, nvmeof daemons can only be thrashed 3 times in last 30mins. 
                # Skip thrashing if daemon was thrashed <daemon_max_thrash_times> 
                # times in last <daemon_max_thrash_period> seconds. 
                thrashed_history = daemons_thrash_history.get(daemon.id_, [])
                history_ptr = len(thrashed_history) - self.daemon_max_thrash_times
                if history_ptr >= 0: 
                    ptr_timestamp = thrashed_history[history_ptr]
                    current_timestamp = datetime.now()
                    if (current_timestamp - ptr_timestamp).total_seconds() < self.daemon_max_thrash_period:
                        self.log(f'skipping daemon {daemon.id_}: thrashed total {len(thrashed_history)} times, '\
                                 f'can only thrash {self.daemon_max_thrash_times} times '\
                                 f'in {self.daemon_max_thrash_period} seconds.')
                        continue

                kill_method = self.kill_daemon(daemon)

                killed_daemons[kill_method].append(daemon)
                daemons_thrash_history[daemon.id_] += [datetime.now()]

            if killed_daemons:
                iteration_summary = "thrashed- "
                for kill_method in killed_daemons:
                    iteration_summary += (", ".join([d.id_ for d in killed_daemons[kill_method]]) + f" (by {kill_method}); ") 
                summary += [iteration_summary]
                # delay before reviving
                revive_delay = self.min_revive_delay
                if self.randomize:
                    revive_delay = random.randrange(self.min_revive_delay, self.max_revive_delay)

                self.log(f'waiting for {revive_delay} secs before reviving')
                time.sleep(revive_delay) # blocking wait
                self.log(f'done waiting before reviving - iteration #{len(summary)}: {iteration_summary}')

                self.do_checks()
                self.switch_task()

                # revive after thrashing
                for kill_method in killed_daemons:
                    for daemon in killed_daemons[kill_method]:
                        self.log('reviving {label} from {kmethod}'.format(
                            label=daemon.id_, kmethod=kill_method))
                        self.revive_daemon(daemon, kill_method)
                
                # delay before thrashing
                thrash_delay = self.min_thrash_delay
                if self.randomize:
                    thrash_delay = random.randrange(self.min_thrash_delay, self.max_thrash_delay)
                if thrash_delay > 0.0:
                    self.log(f'waiting for {thrash_delay} secs before thrashing')
                    time.sleep(thrash_delay) # blocking
                    self.log('done waiting before thrashing - everything should be up now')

                self.do_checks()
                self.switch_task()
        self.log("Thrasher summary: ")
        for daemon in daemons_thrash_history:
            self.log(f'{daemon} was thrashed {len(daemons_thrash_history[daemon])} times')
        for index, string in enumerate(summary):
            self.log(f"Iteration {index}: {string}")

class ThrashTest(Nvmeof):
    name = 'nvmeof.thrash'
    def setup(self):
        if self.config is None:
            self.config = {}
        assert isinstance(self.config, dict), \
            'nvmeof.thrash task only accepts a dict for configuration'

        self.cluster = self.config['cluster'] = self.config.get('cluster', 'ceph')
        daemons = list(self.ctx.daemons.iter_daemons_of_role('nvmeof', self.cluster))
        assert len(daemons) > 1, \
            'nvmeof.thrash task requires at least 2 nvmeof daemon'
        self.thrasher = NvmeofThrasher(self.ctx, self.config, daemons)

    def begin(self):
        self.thrasher.start()
        self.ctx.ceph[self.cluster].thrashers.append(self.thrasher) 

    def end(self):
        log.info('joining nvmeof.thrash')
        self.thrasher.stop()
        if self.thrasher.exception is not None:
            raise RuntimeError('error during thrashing')
        self.thrasher.join()
        log.info('done joining')

    def teardown(self):
        log.info('tearing down nvmeof thrasher...')


def _daemons_started(ctx, cluster_name, service):
    r = _shell(
        ctx=ctx,
        cluster_name=cluster_name,
        remote=ctx.ceph[cluster_name].bootstrap_remote,
        args=['ceph', 'orch', 'ps', '--service-name', service,
              '--refresh', '--format', 'json'],
        stdout=StringIO(),
    )
    return {d['daemon_name']: (d.get('started'), d.get('status_desc'))
            for d in json.loads(r.stdout.getvalue())}


# Keep in sync with redeploy_and_wait() in qa/workunits/nvmeof/nvmeof_helpers.sh
def redeploy_and_wait(ctx, config):
    """
    Redeploy an NVMe-oF service and wait until every daemon has restarted
    and is running. 

      tasks:
        - nvmeof.redeploy_and_wait:
            service: nvmeof.mypool.mygroup0
            timeout: 1800    # seconds, default 1800
    """
    cluster_name = config.get('cluster', 'ceph')
    service = config['service']
    timeout = config.get('timeout', 1800)

    nvmeof_daemons_prev = _daemons_started(ctx, cluster_name, service)
    _shell(ctx, cluster_name, ctx.ceph[cluster_name].bootstrap_remote,
           ['ceph', 'orch', 'redeploy', service])

    with contextutil.safe_while(sleep=10, tries=timeout // 10) as proceed:
        while proceed():
            nvmeof_daemons = _daemons_started(ctx, cluster_name, service)
            redeployed_successful = []
            for name, (started, status) in nvmeof_daemons.items():
                if name not in nvmeof_daemons_prev:
                    continue
                started_prev, _ = nvmeof_daemons_prev[name]
                if started != started_prev and status == 'running':
                    redeployed_successful.append(name)
            log.info(f'{service}: redeployed {redeployed_successful}')
            if len(redeployed_successful) == len(nvmeof_daemons_prev):
                break


task = Nvmeof
thrash = ThrashTest
