"""
Deploy and configure Kafka for Teuthology
"""
import contextlib
import logging
import re
import time
import os
import urllib.request

from teuthology import misc as teuthology
from teuthology import contextutil
from teuthology.exceptions import CommandFailedError
from teuthology.orchestra import run

log = logging.getLogger(__name__)

KAFKA_IMAGE_REPO = 'docker.io/apache/kafka'
CONTAINER_BROKER_PREFIX = 'kafka-failover-broker-'
CONTAINER_ZK_PREFIX = 'kafka-failover-zk-'
KAFKA_CONTAINER_BIN = '/opt/kafka/bin'


def detect_container_engine(remote, preferred=None):
    """Return 'podman' or 'docker' depending on what is installed on remote."""
    candidates = [preferred] if preferred else ['podman', 'docker']
    for engine in candidates:
        try:
            remote.run(args=[engine, '--version'])
            return engine
        except CommandFailedError:
            continue
    raise RuntimeError(
        'Neither podman nor docker is available on {}'.format(remote.name)
    )

def get_kafka_version(config):
    for client, client_config in config.items():
        if 'kafka_version' in client_config:
            kafka_version = client_config.get('kafka_version')
    return kafka_version

def is_kraft_mode(version_str):
    """Kafka 4.0+ removed Zookeeper and uses KRaft consensus instead."""
    return int(version_str.split('.')[0]) >= 4

def resolve_kafka_version(version):
    """
    Resolve a minor version like "4.3" to the current patch release. Fully
    specified versions like "3.9.2" are used as-is.
    """
    if version.count('.') >= 2:
        return version
    with urllib.request.urlopen(
            'https://dlcdn.apache.org/kafka/', timeout=30) as resp:
        html = resp.read().decode()
    pattern = re.compile(r'href="(' + re.escape(version) + r'\.\d+)/"')
    matches = pattern.findall(html)
    if not matches:
        raise RuntimeError(
            "Kafka {v}.x not found on dlcdn.apache.org "
            "the minor line may have been dropped from Apache's "
            "supported set.".format(v=version)
        )
    return max(matches, key=lambda v: tuple(int(p) for p in v.split('.')))

kafka_prefix = 'kafka_2.13-'

KRAFT_CONTROLLER_PORTS = {
    1: 9097,
    2: 9098,
    3: 9099,
}

ZOOKEEPER_BROKER_IDS = (1, 2, 3)


def get_broker_ids(kraft):
    if kraft:
        return tuple(KRAFT_CONTROLLER_PORTS)
    return ZOOKEEPER_BROKER_IDS


def get_kafka_image(config):
    return '{repo}:{ver}'.format(
        repo=KAFKA_IMAGE_REPO,
        ver=get_kafka_version(config),
    )


def get_container_user_args(cengine, remote):
    """Return container flags so bind-mounted dirs stay writable by host user."""
    uid = remote.sh('id -u').strip()
    gid = remote.sh('id -g').strip()
    args = ['--user', '{}:{}'.format(uid, gid)]
    if cengine == 'podman':
        rootless = remote.sh(
            "podman info --format '{{.Host.Security.Rootless}}'"
        ).strip().lower()
        if rootless == 'true':
            args.insert(0, '--userns=keep-id')
    return args


def get_kafka_dir(ctx, config):
    kafka_version = get_kafka_version(config)
    current_version = kafka_prefix + kafka_version
    return '{tdir}/{ver}'.format(tdir=teuthology.get_testdir(ctx),ver=current_version)

def zookeeper_conf(ctx, client, _id, kafka_dir):
    conf = """
    # zookeeper{_id}.properties
    dataDir={tdir}/data/zookeeper{_id}
    clientPort=218{_id}
    maxClientCnxns=0
    admin.enableServer=false
    tickTime=2000
    initLimit=10
    syncLimit=5
    server.1=localhost:2888:3888
    server.2=localhost:2889:3889
    """.format(tdir=kafka_dir, _id=_id)
    file_name = 'zookeeper{_id}.properties'.format(_id=_id)
    log.info("zookeeper conf file: %s", file_name)
    log.info(conf)
    return ctx.cluster.only(client).run(
            args=[
                'cd', kafka_dir, run.Raw('&&'),
                'mkdir', '-p', 'config', run.Raw('&&'),
                'mkdir', '-p', 'data/zookeeper{_id}'.format(_id=_id), run.Raw('&&'),
                'echo', conf, run.Raw('>'), 'config/{file_name}'.format(file_name=file_name), run.Raw('&&'),
                'echo', str(_id), run.Raw('>'), 'data/zookeeper{_id}/myid'.format(_id=_id)
                ],
            )


def broker_conf(ctx, client, _id, kafka_dir, kraft):
    (remote,) = ctx.cluster.only(client).remotes.keys()
    if kraft:
        bootstrap = ','.join(
            'localhost:{}'.format(port)
            for port in KRAFT_CONTROLLER_PORTS.values()
        )
        consensus_config = """
    node.id={_id}
    process.roles=broker,controller
    listeners=PLAINTEXT://0.0.0.0:909{_id},CONTROLLER://0.0.0.0:{controller_port}
    advertised.listeners=PLAINTEXT://{ip}:909{_id}
    listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
    controller.listener.names=CONTROLLER
    controller.quorum.bootstrap.servers={bootstrap}
    inter.broker.listener.name=PLAINTEXT
    """.format(
            _id=_id,
            ip=remote.ip_address,
            controller_port=KRAFT_CONTROLLER_PORTS[_id],
            bootstrap=bootstrap)
    else:
        consensus_config = """
	broker.id={_id}
    listeners=PLAINTEXT://0.0.0.0:909{_id}
    advertised.listeners=PLAINTEXT://{ip}:909{_id}
    zookeeper.connect=localhost:2181,localhost:2182
    zookeeper.connection.timeout.ms=18000
    """.format(_id=_id, ip=remote.ip_address)

    conf = """
    # kafka{_id}.properties
{consensus_config}
    log.dirs={tdir}/data/kafka-logs-{_id}
    num.network.threads=3
    num.io.threads=8
    socket.send.buffer.bytes=102400
    socket.receive.buffer.bytes=102400
    socket.request.max.bytes=369295617
    num.partitions=1
    num.recovery.threads.per.data.dir=1
    offsets.topic.replication.factor=3
    transaction.state.log.replication.factor=3
    transaction.state.log.min.isr=2
    log.retention.hours=168
    log.segment.bytes=1073741824
    log.retention.check.interval.ms=300000
    group.initial.rebalance.delay.ms=0
    metadata.max.age.ms=3000
    """.format(tdir=kafka_dir, _id=_id, consensus_config=consensus_config)
    file_name = 'kafka{_id}.properties'.format(_id=_id)
    log.info("kafka conf file: %s", file_name)
    log.info(conf)
    return ctx.cluster.only(client).run(
            args=[
                'cd', kafka_dir, run.Raw('&&'),
                'mkdir', '-p', 'config', run.Raw('&&'),
                'mkdir', '-p', 'data', run.Raw('&&'),
                'echo', conf, run.Raw('>'), 'config/{file_name}'.format(file_name=file_name)
                ],
            )


@contextlib.contextmanager
def install_kafka(ctx, config):
    """
    Pull Kafka container image and generate broker/controller configs.
    """
    assert isinstance(config, dict)
    log.info('Setting up containerized Kafka...')
    
    cengine = ctx.kafka_container_engine
    image = get_kafka_image(config)

    for (client, _) in config.items():
        (remote,) = ctx.cluster.only(client).remotes.keys()
        current_version = get_kafka_version(config)
        kraft = is_kraft_mode(current_version)
        user_args = get_container_user_args(cengine, remote)
        user_args_str = ' '.join(user_args)

        log.info('Pulling Kafka container image: %s', image)
        ctx.cluster.only(client).run(args=[cengine, 'pull', image])

        kafka_dir = get_kafka_dir(ctx, config)
        ctx.cluster.only(client).run(
            args=['mkdir', '-p', '{tdir}/config'.format(tdir=kafka_dir),
                  '{tdir}/data'.format(tdir=kafka_dir),
                  '{tdir}/logs'.format(tdir=kafka_dir)],
        )

        if not kraft:
            zookeeper_conf(ctx, client, 1, kafka_dir)
            zookeeper_conf(ctx, client, 2, kafka_dir)
        for broker_id in get_broker_ids(kraft):
            broker_conf(ctx, client, broker_id, kafka_dir, kraft)

        if kraft:
            cluster_id = remote.sh(
                '{eng} run --rm {uargs} {img} {kbin}/kafka-storage.sh random-uuid'.format(
                    eng=cengine, uargs=user_args_str, img=image, kbin=KAFKA_CONTAINER_BIN)
            ).strip()
            controller_dirs = {
                broker_id: remote.sh(
                    '{eng} run --rm {uargs} {img} {kbin}/kafka-storage.sh random-uuid'.format(
                        eng=cengine, uargs=user_args_str, img=image, kbin=KAFKA_CONTAINER_BIN)
                ).strip()
                for broker_id in get_broker_ids(kraft)
            }
            initial_controllers = ','.join(
                '{node_id}@localhost:{port}:{directory}'.format(
                    node_id=broker_id,
                    port=KRAFT_CONTROLLER_PORTS[broker_id],
                    directory=controller_dirs[broker_id],
                )
                for broker_id in get_broker_ids(kraft)
            )
            for broker_id in get_broker_ids(kraft):
                ctx.cluster.only(client).run(
                    args=[
                        cengine, 'run', '--rm',
                        *user_args,
                        '--security-opt', 'label=disable',
                        '-e', 'LOG_DIR={tdir}/logs'.format(tdir=kafka_dir),
                        '-v', '{tdir}:{tdir}'.format(tdir=kafka_dir),
                        image,
                        '{kbin}/kafka-storage.sh'.format(kbin=KAFKA_CONTAINER_BIN),
                        'format',
                        '-t', cluster_id,
                        '--initial-controllers', initial_controllers,
                        '-c', '{tdir}/config/kafka{_id}.properties'.format(
                            tdir=kafka_dir, _id=broker_id),
                    ],
                )

    try:
        yield
    finally:
        log.info('Removing Kafka config/data directory...')
        kafka_dir = get_kafka_dir(ctx, config)
        for (client, _) in config.items():
            ctx.cluster.only(client).run(
                args=['rm', '-rf', '{tdir}'.format(tdir=kafka_dir)],
            )


@contextlib.contextmanager
def run_kafka(ctx, config):
    """
    Starts three containerized Kafka brokers in Zookeeper mode (3.x), together
    with two Zookeeper containers. In KRaft mode (4.x), it starts three
    combined broker/controller containers.
    """
    assert isinstance(config, dict)
    kraft = is_kraft_mode(get_kafka_version(config))
    cengine = ctx.kafka_container_engine
    image = get_kafka_image(config)
    log.info('Bringing up Kafka%s containers...',
             '' if kraft else ' and Zookeeper')
    try:
        for (client, _) in config.items():
            (remote,) = ctx.cluster.only(client).remotes.keys()
            kafka_dir = get_kafka_dir(ctx, config)
            user_args = get_container_user_args(cengine, remote)

            if not kraft:
                for zk_id in [1, 2]:
                    cname = '{pfx}{id}'.format(pfx=CONTAINER_ZK_PREFIX, id=zk_id)
                    ctx.cluster.only(client).run(args=[cengine, 'rm', '-f', cname], check_status=False)
                    ctx.cluster.only(client).run(
                        args=[
                            cengine, 'run', '-d',
                            '--name', cname,
                            '--network', 'host',
                            *user_args,
                            '--security-opt', 'label=disable',
                            '-e', 'LOG_DIR={tdir}/logs'.format(tdir=kafka_dir),
                            '-v', '{tdir}:{tdir}'.format(tdir=kafka_dir),
                            image,
                            '{kbin}/zookeeper-server-start.sh'.format(kbin=KAFKA_CONTAINER_BIN),
                            '{tdir}/config/zookeeper{id}.properties'.format(
                                tdir=kafka_dir, id=zk_id),
                        ],
                    )
                time.sleep(5)
                for zk_id in [1, 2]:
                    cname = '{pfx}{id}'.format(pfx=CONTAINER_ZK_PREFIX, id=zk_id)
                    result = ctx.cluster.only(client).run(
                        args=[
                            cengine, 'exec', cname,
                            '{kbin}/zookeeper-shell.sh'.format(kbin=KAFKA_CONTAINER_BIN),
                            'localhost:218{id}'.format(id=zk_id), 'ls', '/',
                        ],
                    )
                    log.info("Checking if Zookeeper %d is started. Result: %s", zk_id, str(result))

            for broker_id in get_broker_ids(kraft):
                cname = '{pfx}{id}'.format(pfx=CONTAINER_BROKER_PREFIX, id=broker_id)
                ctx.cluster.only(client).run(args=[cengine, 'rm', '-f', cname], check_status=False)
                ctx.cluster.only(client).run(
                    args=[
                        cengine, 'run', '-d',
                        '--name', cname,
                        '--network', 'host',
                        *user_args,
                        '--security-opt', 'label=disable',
                        '-e', 'LOG_DIR={tdir}/logs'.format(tdir=kafka_dir),
                        '-v', '{tdir}:{tdir}'.format(tdir=kafka_dir),
                        image,
                        '{kbin}/kafka-server-start.sh'.format(kbin=KAFKA_CONTAINER_BIN),
                        '{tdir}/config/kafka{id}.properties'.format(
                            tdir=kafka_dir, id=broker_id),
                    ],
                )
            time.sleep(5)

        yield
    finally:
        log.info('Stopping Kafka%s containers...',
                 '' if kraft else ' and Zookeeper')
        for (client, _) in config.items():
            for broker_id in get_broker_ids(kraft):
                cname = '{pfx}{id}'.format(pfx=CONTAINER_BROKER_PREFIX, id=broker_id)
                ctx.cluster.only(client).run(args=[cengine, 'rm', '-f', cname], check_status=False)

            if not kraft:
                for zk_id in [1, 2]:
                    cname = '{pfx}{id}'.format(pfx=CONTAINER_ZK_PREFIX, id=zk_id)
                    ctx.cluster.only(client).run(args=[cengine, 'rm', '-f', cname], check_status=False)


@contextlib.contextmanager
def run_admin_cmds(ctx, config):
    """
    Running Kafka Admin commands in order to check the working of producer and consumer and creation of topic.
    """
    assert isinstance(config, dict)
    kraft = is_kraft_mode(get_kafka_version(config))
    bootstrap_servers = ','.join(
        'localhost:909{id}'.format(id=bid) for bid in get_broker_ids(kraft)
    )
    cengine = ctx.kafka_container_engine
    cname = '{pfx}1'.format(pfx=CONTAINER_BROKER_PREFIX)
    log.info('Checking kafka server through producer/consumer commands...')
    for (client, _) in config.items():
        ctx.cluster.only(client).run(
            args=[
                cengine, 'exec', cname,
                '{kbin}/kafka-topics.sh'.format(kbin=KAFKA_CONTAINER_BIN),
                '--create', '--topic', 'quickstart-events',
                '--bootstrap-server', bootstrap_servers,
            ],
        )

        ctx.cluster.only(client).run(
            args=[
                cengine, 'exec', '-i', cname,
                'bash', '-c',
                'echo First | {kbin}/kafka-console-producer.sh --topic quickstart-events --bootstrap-server {bs}'.format(
                    kbin=KAFKA_CONTAINER_BIN, bs=bootstrap_servers),
            ],
        )

        ctx.cluster.only(client).run(
            args=[
                cengine, 'exec', cname,
                '{kbin}/kafka-console-consumer.sh'.format(kbin=KAFKA_CONTAINER_BIN),
                '--topic', 'quickstart-events',
                '--from-beginning',
                '--bootstrap-server', bootstrap_servers, '--max-messages', '1',
            ],
        )

    try:
        yield
    finally:
        pass


@contextlib.contextmanager
def task(ctx, config):
    """
    Following is the way how to run kafka::
    tasks:
    - kafka-failover:
        client.0:
          kafka_version: "4.3"

    A minor version like "4.3" is resolved to the current patch at test
    time via dlcdn.apache.org. A full version like "3.9.2" is used as-is.
    Kafka 4.x is started in KRaft mode automatically; 3.x is started with
    two colocated Zookeepers.
    """
    assert config is None or isinstance(config, list) \
        or isinstance(config, dict), \
        "task kafka only supports a list or dictionary for configuration"

    all_clients = ['client.{id}'.format(id=id_)
                   for id_ in teuthology.all_roles_of_type(ctx.cluster, 'client')]
    if config is None:
        config = all_clients
    if isinstance(config, list):
        config = dict.fromkeys(config)

    preferred_engine = None
    for client_config in config.values():
        if client_config and 'kafka_version' in client_config:
            raw = client_config['kafka_version']
            resolved = resolve_kafka_version(raw)
            if resolved != raw:
                log.info("Kafka version resolved: %s -> %s", raw, resolved)
            client_config['kafka_version'] = resolved
        if client_config and 'container_engine' in client_config:
            preferred_engine = client_config['container_engine']

    log.debug('Kafka config is %s', config)

    first_client = next(iter(config))
    (remote,) = ctx.cluster.only(first_client).remotes.keys()
    cengine = detect_container_engine(remote, preferred=preferred_engine)

    kafka_dir = get_kafka_dir(ctx, config)
    kraft = is_kraft_mode(get_kafka_version(config))
    ctx.kafka_dir = kafka_dir
    ctx.kafka_broker_ids = ','.join(str(bid) for bid in get_broker_ids(kraft))
    ctx.kafka_container_engine = cengine
    ctx.kafka_container_prefix = CONTAINER_BROKER_PREFIX

    with contextutil.nested(
        lambda: install_kafka(ctx=ctx, config=config),
        lambda: run_kafka(ctx=ctx, config=config),
        lambda: run_admin_cmds(ctx=ctx, config=config),
        ):
        yield
