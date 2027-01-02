import asyncio
import concurrent
import json
import errno
import ipaddress
import logging
import re
import shlex
from collections import Counter, defaultdict
from configparser import ConfigParser
from contextlib import contextmanager
from functools import wraps
from tempfile import TemporaryDirectory, NamedTemporaryFile
from urllib.error import HTTPError
from urllib.parse import urlparse
from threading import Event

from ceph.deployment.service_spec import PrometheusSpec
from cephadm.cert_mgr import CertMgr
from cephadm.keyed_lock import KeyedLock
from .utils import get_default_ssh_config
from cephadm.tlsobject_store import TLSObjectScope, TLSObjectException
from ceph.deployment.tls_utils import (
    SSLConfigException,
    contains_private_key,
    contains_multiple_pem_blocks,
    parse_tls_pem_bundle
)

import string
from typing import List, Dict, Optional, Callable, Tuple, TypeVar, \
    Any, Set, TYPE_CHECKING, cast, NamedTuple, Sequence, \
    Awaitable, Iterable, Iterator, Union

import datetime
import os
import random
import multiprocessing.pool
import subprocess
from prettytable import PrettyTable

from ceph.cephadm.images import DefaultImages
from ceph.deployment import inventory
from ceph.deployment.drive_group import DriveGroupSpec, OSDType
from ceph.deployment.hostspec import normalize_hostname
from ceph.deployment.service_spec import (
    ServiceSpec,
    TracingSpec,
    PlacementSpec,
    HostPlacementSpec,
    IngressSpec,
    TunedProfileSpec,
    MgmtGatewaySpec,
    NvmeofServiceSpec,
    NFSServiceSpec,
    CertificateSource
)
from ceph.deployment.drive_group import DeviceSelection
from ceph.utils import str_to_datetime, datetime_to_str, datetime_now
from ceph.cryptotools.select import choose_crypto_caller
from cephadm.serve import CephadmServe
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec, DaemonDeployContext
from cephadm.http_server import CephadmHttpServer
from cephadm.agent import CephadmAgentHelpers
from cephadm.agent_metrics import AgentMetadataStats
from cephadm.services.service_registry import service_registry
from .utils import build_ceph_volume_cmd

from mgr_module import (
    MgrModule,
    HandleCommandResult,
    Option,
    OptionLevel,
    NotifyType,
    MonCommandFailed,
)
from mgr_util import build_url, is_valid_container_image_ref, NvmeofMetadataPoolHelper
import orchestrator
from orchestrator.module import to_format, Format

from orchestrator import OrchestratorError, OrchestratorValidationError, HostSpec, \
    DaemonDescription, DaemonDescriptionStatus, handle_orch_error, \
    service_to_daemon_types
from orchestrator._interface import GenericSpec
from orchestrator._interface import daemon_type_to_service

from . import utils
from . import ssh
from .cli import CephadmCLICommand
from .migrations import Migrations
from .services.mgr import MgrService
from .services.rgw import RgwService
from .services.container import CustomContainerService
from .services.iscsi import IscsiService
from .services.mgmt_gateway import MgmtGatewayService
from .services.osd import OSDRemovalQueue, OSDService, OSD, NotFoundError
from .services.monitoring import AlertmanagerService, PrometheusService
from .services.node_proxy import NodeProxy
from .services.smb import SMBService
from .services.nvmeof import NvmeofService
from .schedule import HostAssignment, placements_share_scheduling_host
from .inventory import (
    Inventory,
    SpecStore,
    HostCache,
    AgentCache,
    EventStore,
    ClientKeyringStore,
    ClientKeyringSpec,
    TunedProfileStore,
    NodeProxyCache,
    OrchSecretNotFound,
)
from .upgrade import CephadmUpgrade
from .template import TemplateMgr
from .utils import CEPH_IMAGE_TYPES, RESCHEDULE_FROM_OFFLINE_HOSTS_TYPES, forall_hosts, \
    cephadmNoImage, SpecialHostLabels, is_fips_enabled
from .configchecks import CephadmConfigChecks
from .offline_watcher import OfflineHostWatcher
from .tuned_profiles import TunedProfileUtils
from .ceph_volume import CephVolume
from .version_tracker import VersionTracker

try:
    import asyncssh
except ImportError as e:
    asyncssh = None  # type: ignore
    asyncssh_import_error = str(e)

logger = logging.getLogger(__name__)

T = TypeVar('T')

DEFAULT_SSH_CONFIG = """
Host *
  User root
  StrictHostKeyChecking no
  UserKnownHostsFile /dev/null
  ConnectTimeout=30
"""

# cherrypy likes to sys.exit on error.  don't let it take us down too!


def os_exit_noop(status: int) -> None:
    pass


os._exit = os_exit_noop   # type: ignore

DEFAULT_IMAGE = 'quay.io/ceph/ceph'

# Pool type constants from include/rados.h / pg_pool_t (CEPH_PG_TYPE_*)
CEPH_POOL_TYPE_REPLICATED = 1
CEPH_POOL_TYPE_ERASURE = 3


class HostCheckResult(NamedTuple):
    """check-host result of a host to add, kept by _check_hosts() for _add_host()."""
    # resolved address of the host
    addr: str = ''
    # check-host completed, and a check failed
    failed: Optional[OrchestratorError] = None
    # the address could not be resolved, or check-host did not complete
    error: Optional[BaseException] = None


def host_exists(hostname_position: int = 1) -> Callable:
    """Check that a hostname exists in the inventory"""
    def inner(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            this = args[0]  # self object
            hostname = normalize_hostname(args[hostname_position])
            if hostname not in this.cache.get_hosts():
                candidates = ','.join([h for h in this.cache.get_hosts() if h.startswith(hostname)])
                help_msg = f"Did you mean {candidates}?" if candidates else ""
                raise OrchestratorError(
                    f"Cannot find host '{hostname}' in the inventory. {help_msg}")

            args = list(args)  # type: ignore
            args[hostname_position] = hostname
            return func(*args, **kwargs)
        return wrapper
    return inner


class CephadmOrchestrator(orchestrator.Orchestrator, MgrModule):
    CLICommand = CephadmCLICommand

    _STORE_HOST_PREFIX = "host"

    instance = None
    NOTIFY_TYPES = [NotifyType.mon_map, NotifyType.pg_summary]
    NATIVE_OPTIONS = []  # type: List[Any]
    MODULE_OPTIONS = [
        Option(
            'ssh_config_file',
            type='str',
            default=None,
            desc='Customized SSH config file to distribute to managed hosts',
        ),
        Option(
            'device_cache_timeout',
            type='secs',
            default=30 * 60,
            desc='Seconds for which to cache device inventory',
        ),
        Option(
            'device_enhanced_scan',
            type='bool',
            default=False,
            desc='Use libstoragemgmt during device scans',
        ),
        Option(
            'inventory_list_all',
            type='bool',
            default=False,
            desc='Whether ceph-volume inventory should report '
            'more devices (mostly mappers (LVs / mpaths), partitions...)',
        ),
        Option(
            'daemon_cache_timeout',
            type='secs',
            default=10 * 60,
            desc='Seconds for which to cache service (daemon) inventory',
        ),
        Option(
            'facts_cache_timeout',
            type='secs',
            default=10 * 60,
            desc='Seconds for which to cache host facts data',
        ),
        Option(
            'allow_lo_routes',
            type='bool',
            default=False,
            desc='If true, cephadm list-networks is run with --allow-lo-routes so '
            'loopback (lo) routes are included in host network facts; if false, '
            'they are omitted (default).',
        ),
        Option(
            'allow_bgp_routes',
            type='bool',
            default=False,
            desc='If true, cephadm list-networks is run with --allow-bgp-routes so '
            'BGP routes from ``ip route ls proto bgp`` and '
            '``ip -6 route ls proto bgp`` are merged into host network facts; if '
            'false (default), only the main IPv4 and IPv6 tables are used.',
        ),
        Option(
            'host_check_interval',
            type='secs',
            default=10 * 60,
            desc='How frequently to perform a host check',
        ),
        Option(
            'upgrade_cpu_isa_check',
            type='bool',
            default=True,
            desc='Before upgrading, verify that host CPUs support the x86-64 '
            'microarchitecture level required by the target release; set to '
            'false to skip the check (e.g. when using custom-built images '
            'targeting an older CPU generation)',
        ),
        Option(
            'stray_daemon_check_interval',
            type='secs',
            default=30 * 60,
            desc='How frequently cephadm should check for the presence of stray daemons',
        ),
        Option(
            'mode',
            type='str',
            enum_allowed=['root', 'cephadm-package'],
            default='root',
            desc='Mode for remote execution of cephadm',
        ),
        Option(
            'container_image_base',
            default=DEFAULT_IMAGE,
            desc='Container image name, without the tag',
            runtime=True,
        ),
        Option(
            'warn_on_stray_hosts',
            type='bool',
            default=True,
            desc='Raise a health warning if daemons are detected on a host '
            'that is not managed by cephadm',
        ),
        Option(
            'warn_on_stray_daemons',
            type='bool',
            default=True,
            desc='Raise a health warning if daemons are detected '
            'that are not managed by cephadm',
        ),
        Option(
            'warn_on_failed_host_check',
            type='bool',
            default=True,
            desc='Raise a health warning if the host check fails'
        ),
        Option(
            'log_to_cluster',
            type='bool',
            default=True,
            desc='Log to the "cephadm" cluster log channel"'
        ),
        Option(
            'allow_ptrace',
            type='bool',
            default=False,
            desc='allow SYS_PTRACE capability on ceph containers',
            long_desc='The SYS_PTRACE capability is needed to attach to a '
            'process with gdb or strace. Enabling this option '
            'can facilitate debugging daemons that encounter runtime problems.'
        ),
        Option(
            'container_init',
            type='bool',
            default=True,
            desc='Run podman/docker with `--init`'
        ),
        Option(
            'prometheus_alerts_path',
            type='str',
            default='/etc/prometheus/ceph/ceph_default_alerts.yml',
            desc='Location of alerts to include in Prometheus Alertmanager'
        ),
        Option(
            'grafana_dashboards_path',
            type='str',
            default='/etc/grafana/dashboards/ceph-dashboard/',
            desc='Location of dashboards to include in Grafana'
        ),
        Option(
            'migration_current',
            type='int',
            default=None,
            desc='Internal - do not modify',
            # used to track spec and other data migrations.
        ),
        Option(
            'config_dashboard',
            type='bool',
            default=True,
            desc='Manage configs like API endpoints in Dashboard.'
        ),
        Option(
            'manage_etc_ceph_ceph_conf',
            type='bool',
            default=False,
            desc='Manage and own /etc/ceph/ceph.conf on hosts.',
        ),
        Option(
            'manage_etc_ceph_ceph_conf_hosts',
            type='str',
            default='*',
            desc='PlacementSpec describing on which hosts to manage /etc/ceph/ceph.conf',
        ),
        # not used anymore
        Option(
            'registry_url',
            type='str',
            default=None,
            desc='Registry URL for login purposes. This is not the default registry.'
        ),
        Option(
            'registry_username',
            type='str',
            default=None,
            desc='Custom repository username. Only used for logging into a registry.'
        ),
        Option(
            'registry_password',
            type='str',
            default=None,
            desc='Custom repository password. Only used for logging into a registry.'
        ),
        ####
        Option(
            'registry_insecure',
            type='bool',
            default=False,
            desc='Registry is to be considered insecure (no TLS available). Only for development purposes.'
        ),
        Option(
            'use_repo_digest',
            type='bool',
            default=True,
            desc='Automatically convert image tags to image digest to ensure that all daemons use the same image'
        ),
        Option(
            'config_checks_enabled',
            type='bool',
            default=False,
            desc='Enable or disable cephadm configuration analysis'
        ),
        Option(
            'check_mtu_on_host_add',
            type='bool',
            default=False,
            desc='Check for an MTU mismatch when a host is added',
            long_desc='When enabled, adding a host sends a don\'t-fragment ping, '
            'sized to the NIC MTU, from the active mgr host to the new host, '
            'and warns when it fails. The check takes a few seconds per host, '
            'and runs for each new host one after the other.'
        ),
        Option(
            'default_registry',
            type='str',
            default='quay.io',
            desc='Search-registry to which we should normalize unqualified image names. '
                 'This is not the default registry',
        ),
        Option(
            'max_count_per_host',
            type='int',
            default=10,
            desc='Max number of daemons per service per host: guard against mistakes and runaways',
        ),
        Option(
            'autotune_memory_target_ratio',
            type='float',
            default=.7,
            desc='Fraction of total system memory to divide among autotuned daemons. '
                 'Converged systems hosting both Ceph and compute should set '
                 'a lower value; systems with more than 10 GiB of memory per '
                 'OSD may benefit from a slightly larger value so that the '
                 'abundance of RAM can be fully utilized',
        ),
        Option(
            'autotune_interval',
            type='secs',
            default=10 * 60,
            desc='How frequently to autotune daemon memory'
        ),
        Option(
            'use_agent',
            type='bool',
            default=False,
            desc='Use the cephadm agent on each host to gather and send metadata'
        ),
        Option(
            'agent_refresh_rate',
            type='int',
            default=-1,
            desc='How often each agent sends metadata. Use -1 to auto-adjust based on cluster size.'
        ),
        Option(
            'agent_avg_concurrency',
            type='int',
            default=-1,
            desc='Target average number of agents sending per second. Used to compute jitter window. Set -1 for auto.'
        ),
        Option(
            'agent_initial_startup_delay_max',
            type='int',
            default=-1,
            desc='Max random startup delay (sec) before agent start sending metadata. Set to -1 for auto (default), or 0 to disable.'
        ),
        Option(
            'agent_jitter_seconds',
            type='int',
            default=-1,
            desc='Max random delay before agent sends metadata; set -1 for auto (default), 0 to disable'
        ),
        Option(
            'agent_starting_port',
            type='int',
            default=4721,
            desc='The first TCP port the agent will try to bind to. Up to 1000 subsequent ports will be attempted if this port cannot be bound'
        ),
        Option(
            'agent_metadata_compresion_enabled',
            type='bool',
            default=False,
            desc='Enable compression of metadata sent from agent to reduce payload size'
        ),
        Option(
            'agent_down_multiplier',
            type='float',
            default=3.0,
            desc='Multiplied by agent refresh rate to calculate how long agent must not report before being marked down'
        ),
        Option(
            'agent_drop_stale_reports',
            type='bool',
            default=True,
            level=OptionLevel.DEV,
            desc='Drop agent metadata reports the agent has stopped waiting for, without processing them',
            long_desc='A report is dropped when it is older than the agent report '
                      'timeout (see "ceph orch agent show-config") plus a margin for '
                      'clock skew, and other requests are queued at the agent endpoint. '
                      'The agent sends a full report again on its next cycle. A dropped '
                      'report does not count as a sign of life from the agent.'
        ),
        Option(
            'hw_monitoring',
            type='bool',
            default=False,
            desc='Whether the hardware monitoring daemon be deployed on every host?'
        ),
        Option(
            'hw_monitoring_vendor',
            type='str',
            default='generic',
            desc='Redfish vendor implementation for node-proxy (generic, dell, atollon).'
        ),
        Option(
            'max_osd_draining_count',
            type='int',
            default=10,
            desc='Max number of OSDs that will be drained simultaneously when OSDs are removed'
        ),
        Option(
            'max_parallel_osd_upgrades',
            type='int',
            default=16,
            desc='Maximum number of OSD daemons upgraded in parallel.'
        ),
        Option(
            'max_gateway_upgrades_per_pass',
            type='int',
            default=16,
            min=0,
            desc='Maximum number of gateway daemons (rgw, iscsi, nfs, nvmeof, smb) '
            'upgraded in a single upgrade pass. For rgw, iscsi, nvmeof and smb this is '
            'a per-daemon cap and a service larger than it is split across passes. nfs '
            'daemons are batched by whole services instead, because restarting one nfs '
            'daemon puts the rest of its service into a grace period, so a pass may '
            'exceed this value when a single nfs service is larger than it.'
        ),
        Option(
            'upgrade_prepull_image',
            type='bool',
            default=False,
            desc='Pre-pull the upgrade target image to in-scope hosts from the '
                 'cluster registry before any daemon is upgraded. Requires '
                 'registry reachability from hosts.',
        ),
        Option(
            'upgrade_prepull_max_parallel',
            type='int',
            default=8,
            desc='Maximum number of hosts pulling the upgrade image in parallel '
                 'when upgrade_prepull_image is true.',
        ),
        Option(
            'upgrade_prepull_timeout',
            type='int',
            default=7200,
            desc='Timeout in seconds for each cephadm image pull while '
                 'upgrade_prepull_image is true. Multi-GB images on slow '
                 'links may need a higher value.',
        ),
        Option(
            'pg_autoscale_during_upgrade',
            type='bool',
            default=False,
            desc='Opt-in to keep PG autoscaling enabled during OSD upgrades. '
            'When False (default), cephadm disables pool autoscaling (sets noautoscale) '
            'before OSD upgrades and restores it on completion/stop/failure. '
            'Set to true to keep autoscaling on during upgrade.'
        ),
        Option(
            'service_discovery_port',
            type='int',
            default=8765,
            desc='Cephadm service discovery port'
        ),
        Option(
            'cgroups_split',
            type='bool',
            default=True,
            desc='Pass --cgroups=split when cephadm creates containers (currently Podman only)'
        ),
        Option(
            'log_refresh_metadata',
            type='bool',
            default=False,
            desc='Log all refresh metadata. Includes daemon, device, and host info collected regularly. Only has effect if logging at the debug level'
        ),
        Option(
            'certificate_check_debug_mode',
            level=OptionLevel.DEV,
            type='bool',
            default=False,
            desc='FOR TESTING ONLY: This flag forces the certificate check instead of waiting for certificate_check_period.',
        ),
        Option(
            'certificate_automated_rotation_enabled',
            type='bool',
            default=True,
            desc='This flag controls whether cephadm automatically rotates certificates upon expiration.',
        ),
        Option(
            'certificate_check_period',
            type='int',
            default=1,  # Default to checking certificates once per day
            desc='Specifies how often (in days) the certificate should be checked for validity.',
            min=0,  # 0 will disable the certificate checking
            max=30,  # must be less than the min of certificate_renewal_threshold_days.
        ),
        Option(
            'certificate_duration_days',
            type='int',
            default=(3 * 365),
            desc='Specifies the duration of self-signed certificates generated and signed by the cephadm root CA',
            min=90,
            max=(10 * 365)
        ),
        Option(
            'certificate_renewal_threshold_days',
            type='int',
            default=30,
            desc='Specifies the lead time in days to initiate certificate renewal before expiration.',
            min=10,
            max=90
        ),
        Option(
            'secure_monitoring_stack',
            type='bool',
            default=False,
            desc='Enable TLS security for all monitoring stack daemons'
        ),
        Option(
            'default_cephadm_command_timeout',
            type='int',
            default=15 * 60,
            desc='Default timeout applied to cephadm commands run directly on '
            'the host (in seconds)'
        ),
        Option(
            'max_parallel_host_checks',
            type='int',
            default=10,
            min=1,
            desc='Maximum number of hosts checked at the same time when a spec '
            'adds several hosts',
            long_desc='Adding a host runs "cephadm check-host" on it over SSH. '
            'When a spec applied with "ceph orch apply -i" adds several hosts, '
            'up to this many of those checks run at the same time.'
        ),
        Option(
            'ssh_keepalive_interval',
            type='int',
            default=7,
            desc='How often SSH connections are checked for liveness'
        ),
        Option(
            'ssh_keepalive_count_max',
            type='int',
            default=3,
            desc='How many sequential SSH connection liveness check failures '
            'before the host is marked offline'
        ),
        Option(
            'cephadm_log_destination',
            type='str',
            default='',
            desc="Destination for cephadm command persistent logging",
            enum_allowed=['file', 'syslog', 'file,syslog'],
        ),
        Option(
            'cephadm_binary_logging_level',
            type='str',
            default='debug',
            desc='Logging verbosity for the cephadm binary when invoked by the mgr (e.g. check-host, gather-facts).',
            enum_allowed=['info', 'debug', 'error', 'warning']
        ),
        Option(
            'oob_default_addr',
            type='str',
            default='169.254.1.1',
            desc="Default IP address for RedFish API (OOB management)."
        ),
        Option(
            'sudo_hardening',
            type='bool',
            default=False,
            desc='Enable sudo hardening by routing all command execution through invoker.py. '
                 'When enabled, cephadm and bash commands are validated and executed via '
                 'the secure invoker wrapper.'
        ),
        Option(
            'log_deploy_configuration',
            type='bool',
            default=False,
            desc=(
                'Whether to log deploy config for daemons cephadm deploys in both the cephadm mgr '
                'module and cephadm.log on individual hosts. Useful for debugging and developers, '
                'but these log statements may contain sensitive info such as cephx keys. Only relevant '
                'when logging at debug level'
            )
        ),
        Option(
            'asyncssh_log_level',
            type='str',
            default='INFO',
            desc=(
                'asyncssh library log level. Controls the verbosity of the SSH log that '
                'cephadm captures per connection attempt and writes to the mgr log when a '
                'connection fails. Default is INFO, WARNING or ERROR reduce the captured '
                'output. Set to DEBUG only when actively diagnosing SSH connectivity issues.'
            ),
            enum_allowed=['DEBUG', 'INFO', 'WARNING', 'ERROR'],
        ),
        Option(
            'asyncssh_debug_level',
            type='int',
            default=0,
            desc=(
                'asyncssh library debug verbosity level. Set asyncssh_log_level to DEBUG '
                'first to see any debug output. 1-3 produce increasing detail (Use 3 = full '
                'debug cautiously as it may expose passwords in clear text). 0 restores the '
                'minimum verbosity (asyncssh level 1). To turn debug output off, set '
                'asyncssh_log_level to INFO, WARNING, or ERROR.'
            ),
            min=0,
            max=3,  # 3 is the maximum level for asyncssh
        ),
        Option(
            'ceph_volume_log_level',
            type='str',
            default='info',
            enum_allowed=['debug', 'info', 'warning', 'error', 'critical'],
            desc='Change log level for ceph-volume commands '
            'executed by cephadm',
        ),
    ]
    for image in DefaultImages:
        MODULE_OPTIONS.append(Option(image.key, default=image.image_ref, desc=image.desc))

    def __init__(self, *args: Any, **kwargs: Any):
        super(CephadmOrchestrator, self).__init__(*args, **kwargs)
        self._cluster_fsid: str = self.get('mon_map')['fsid']
        self.last_monmap: Optional[datetime.datetime] = None
        # cephadm module always needs access to the real cryptography module
        # for asyncssh. It is always permitted to use the internal
        # cryptocaller.
        choose_crypto_caller('internal')

        # for serve()
        self.run = True
        self.event = Event()
        # per-name locks, see named_lock()
        self._named_locks: KeyedLock[str] = KeyedLock()
        # ephemeral D3N device allocations, keyed by (service, host) (see
        # rgw_d3n.D3NDevicePlanner). Created here rather than on first use:
        # the per-host lock below cannot guard the creation of the map it
        # lives in, so two hosts planned concurrently on a fresh mgr would
        # each build their own map and one set of allocations would be lost.
        self._d3n_device_alloc: Dict[Tuple[str, str], Dict[str, str]] = {}
        # guards _d3n_device_alloc. One lock per host: both the conflict check
        # and the allocations it guards are per host, so daemons on different
        # hosts can be planned at the same time.
        self.d3n_alloc_locks: KeyedLock[str] = KeyedLock()
        self.ssh = ssh.SSHManager(self)

        if self.get_store('pause'):
            self.paused = True
        else:
            self.paused = False

        self.sudo_hardening = False
        self.invoker_path = '/usr/libexec/cephadm_invoker.py'

        # for mypy which does not run the code
        if TYPE_CHECKING:
            self.ssh_config_file = None  # type: Optional[str]
            self.device_cache_timeout = 0
            self.daemon_cache_timeout = 0
            self.facts_cache_timeout = 0
            self.allow_lo_routes = False
            self.allow_bgp_routes = False
            self.host_check_interval = 0
            self.upgrade_cpu_isa_check = True
            self.stray_daemon_check_interval = 0
            self.max_count_per_host = 0
            self.mode = ''
            self.container_image_base = ''
            self.container_image_prometheus = ''
            self.container_image_nvmeof = ''
            self.container_image_grafana = ''
            self.container_image_alertmanager = ''
            self.container_image_node_exporter = ''
            self.container_image_loki = ''
            self.container_image_promtail = ''
            self.container_image_alloy = ''
            self.container_image_haproxy = ''
            self.container_image_keepalived = ''
            self.container_image_snmp_gateway = ''
            self.container_image_nginx = ''
            self.container_image_oauth2_proxy = ''
            self.container_image_pushgateway = ''
            self.container_image_elasticsearch = ''
            self.container_image_jaeger = ''
            self.container_image_samba = ''
            self.container_image_samba_metrics = ''
            self.warn_on_stray_hosts = True
            self.warn_on_stray_daemons = True
            self.warn_on_failed_host_check = True
            self.allow_ptrace = False
            self.container_init = True
            self.prometheus_alerts_path = ''
            self.grafana_dashboards_path = ''
            self.migration_current: Optional[int] = None
            self.config_dashboard = True
            self.manage_etc_ceph_ceph_conf = True
            self.manage_etc_ceph_ceph_conf_hosts = '*'
            self.registry_url: Optional[str] = None
            self.registry_username: Optional[str] = None
            self.registry_password: Optional[str] = None
            self.registry_insecure: bool = False
            self.use_repo_digest = True
            self.config_checks_enabled = False
            self.check_mtu_on_host_add = False
            self.default_registry = ''
            self.autotune_memory_target_ratio = 0.0
            self.autotune_interval = 0
            self.pg_autoscale_during_upgrade = False
            self.ssh_user: Optional[str] = None
            self._ssh_options: Optional[str] = None
            self.tkey = NamedTemporaryFile()
            self.ssh_config_fname: Optional[str] = None
            self.ssh_config: Optional[str] = None
            self._temp_files: List = []
            self.ssh_key: Optional[str] = None
            self.ssh_pub: Optional[str] = None
            self.ssh_cert: Optional[str] = None
            self.use_agent = False
            self.agent_refresh_rate = 0
            self.agent_avg_concurrency = 0
            self.agent_initial_startup_delay_max = 0
            self.agent_jitter_seconds = 0
            self.agent_down_multiplier = 0.0
            self.agent_drop_stale_reports = True
            self.agent_starting_port = 0
            self.agent_metadata_compresion_enabled = True
            self.hw_monitoring = False
            self.hw_monitoring_vendor = 'generic'
            self.service_discovery_port = 0
            self.secure_monitoring_stack = False
            self.apply_spec_fails: List[Tuple[str, str]] = []
            self.max_osd_draining_count = 10
            self.max_parallel_osd_upgrades = 16
            self.max_gateway_upgrades_per_pass = 16
            self.upgrade_prepull_image = False
            self.upgrade_prepull_max_parallel = 8
            self.upgrade_prepull_timeout = 7200
            self.device_enhanced_scan = False
            self.inventory_list_all = False
            self.cgroups_split = True
            self.log_refresh_metadata = False
            self.default_cephadm_command_timeout = 0
            self.max_parallel_host_checks = 10
            self.cephadm_log_destination = ''
            self.oob_default_addr = ''
            self.ceph_volume_log_level = 'info'
            self.ssh_keepalive_interval = 0
            self.ssh_keepalive_count_max = 0
            self.sudo_hardening = False
            self.invoker_path = '/usr/libexec/cephadm_invoker.py'
            self.certificate_duration_days = 0
            self.certificate_renewal_threshold_days = 0
            self.certificate_automated_rotation_enabled = False
            self.certificate_check_debug_mode = False
            self.certificate_check_period = 0
            self.cephadm_binary_logging_level = 'debug'
            self.log_deploy_configuration = False
            self.asyncssh_log_level = 'INFO'
            self.asyncssh_debug_level = 0

        self.notify(NotifyType.mon_map, None)
        self.config_notify()

        path = self.get_ceph_option('cephadm_path')
        try:
            assert isinstance(path, str)
            with open(path, 'rb') as f:
                self._cephadm = f.read()
        except (IOError, TypeError) as e:
            raise RuntimeError("unable to read cephadm at '%s': %s" % (
                path, str(e)))

        self.cephadm_binary_path = self._get_cephadm_binary_path()

        self._worker_pool = multiprocessing.pool.ThreadPool(10)

        self.ssh._reconfig_ssh()

        CephadmOrchestrator.instance = self

        self.version_tracker = VersionTracker(self)

        self.upgrade = CephadmUpgrade(self)

        self.health_checks: Dict[str, dict] = {}

        self.inventory = Inventory(self)

        self.cache = HostCache(self)
        self.cache.load()

        self.node_proxy_cache = NodeProxyCache(self)
        self.node_proxy_cache.load()

        self.agent_cache = AgentCache(self)
        self.agent_cache.load()

        self.to_remove_osds = OSDRemovalQueue(self)
        self.to_remove_osds.load_from_store()

        self.spec_store = SpecStore(self)
        self.spec_store.load()

        self.keys = ClientKeyringStore(self)
        self.keys.load()

        self.tuned_profiles = TunedProfileStore(self)
        self.tuned_profiles.load()

        self.tuned_profile_utils = TunedProfileUtils(self)

        # ensure the host lists are in sync
        for h in self.inventory.keys():
            if h not in self.cache.daemons:
                self.cache.prime_empty_host(h)
        for h in self.cache.get_hosts():
            if h not in self.inventory:
                self.cache.rm_host(h)

        # in-memory only.
        self.events = EventStore(self)
        self.offline_hosts: Set[str] = set()

        service_registry.init_services(self)
        self._init_cert_mgr()

        self.migration = Migrations(self)

        self.mgr_service: MgrService = cast(MgrService, service_registry.get_service('mgr'))
        self.osd_service: OSDService = cast(OSDService, service_registry.get_service('osd'))
        self.rgw_service: RgwService = cast(RgwService, service_registry.get_service('rgw'))
        self.node_proxy_service: NodeProxy = cast(NodeProxy, service_registry.get_service('node-proxy'))
        self.iscsi_service: IscsiService = cast(IscsiService, service_registry.get_service('iscsi'))  # used for UT only

        self.scheduled_async_actions: List[Callable] = []

        self.template = TemplateMgr(self)

        self.need_connect_dashboard_rgw = False

        self.config_checker = CephadmConfigChecks(self)

        # In-memory diagnostics for the cephadm-agent HTTP/persistence path.
        # These stats are intentionally process-local and reset on mgr restart/failover.
        self.agent_metadata_stats = AgentMetadataStats(self.log)

        self.http_server = CephadmHttpServer(self)
        self.http_server.start()

        self.node_proxy = NodeProxy(self)

        self.agent_helpers = CephadmAgentHelpers(self)
        if self.use_agent:
            self.agent_helpers._apply_agent()

        self.offline_watcher = OfflineHostWatcher(self)
        self.offline_watcher.start()

        # Maps daemon names to timestamps (creation/removal time) for recently created or
        # removed daemons. Daemons are added to the dict upon creation or removal and cleared
        # as part of the handling of stray daemons
        self.recently_altered_daemons: Dict[str, datetime.datetime] = {}

        self.ceph_volume: CephVolume = CephVolume(self)

        self.last_stray_daemon_check: Optional[datetime.datetime] = None

    def shutdown(self) -> None:
        self.log.debug('shutdown')
        self._worker_pool.close()
        self._worker_pool.join()
        self.http_server.shutdown()
        self.offline_watcher.shutdown()
        self.run = False
        self.event.set()

    def get_fqdn(self, hostname: str) -> str:
        """Get a host's FQDN with its hostname.

           If the FQDN can't be resolved, the address from the inventory will
           be returned instead.
        """
        return self.inventory.get_fqdn(hostname) or self.inventory.get_addr(hostname)

    def _init_cert_mgr(self) -> None:

        self.cert_mgr = CertMgr(self)

        for svc in service_registry.get_all_services():
            if svc.allows_user_certificates:
                if svc.SCOPE == TLSObjectScope.UNKNOWN:
                    OrchestratorError(f"Service {svc.TYPE} requieres certificates but it has not defined its svc.SCOPE field.")
                self.cert_mgr.register_cert_key_pair(svc.TYPE, svc.cert_name, svc.key_name, svc.SCOPE, svc.ca_cert_name)

        self.cert_mgr.register_cert_key_pair('nvmeof', 'nvmeof_client_cert', 'nvmeof_client_key', TLSObjectScope.SERVICE)
        self.cert_mgr.register_cert('nvmeof', 'nvmeof_root_ca_cert', TLSObjectScope.SERVICE)
        # register haproxy monitor ssl cert and key
        self.cert_mgr.register_cert_key_pair('ingress', 'haproxy_monitor_ssl_cert', 'haproxy_monitor_ssl_key', TLSObjectScope.SERVICE)
        # register per-feature SMB TLS cert names
        for _smb_feature in ['remote_control', 'keybridge']:
            self.cert_mgr.register_cert_key_pair(
                'smb',
                f'smb_{_smb_feature}_ssl_cert',
                f'smb_{_smb_feature}_ssl_key',
                TLSObjectScope.SERVICE,
                f'smb_{_smb_feature}_ca_cert',
            )

        self.cert_mgr.init_tlsobject_store()

    def _get_mgr_ips(self) -> List[str]:
        return [self.inventory.get_addr(d.hostname)
                for d in self.cache.get_daemons_by_service('mgr')
                if d.hostname is not None]

    def _get_security_config(self) -> Tuple[bool, bool, bool]:
        oauth2_proxy_enabled = len(self.cache.get_daemons_by_service('oauth2-proxy')) > 0
        mgmt_gw_enabled = len(self.cache.get_daemons_by_service('mgmt-gateway')) > 0
        security_enabled = self.secure_monitoring_stack or mgmt_gw_enabled
        return security_enabled, mgmt_gw_enabled, oauth2_proxy_enabled

    def _get_mgmt_gw_endpoint(self, is_internal: bool) -> Optional[str]:
        mgmt_gw_daemons = self.cache.get_daemons_by_service('mgmt-gateway')
        if not mgmt_gw_daemons:
            return None

        dd = mgmt_gw_daemons[0]
        assert dd.hostname is not None
        mgmt_gw_spec = cast(MgmtGatewaySpec, self.spec_store['mgmt-gateway'].spec)
        mgmt_gw_addr = mgmt_gw_spec.virtual_ip if mgmt_gw_spec.virtual_ip is not None else self.get_fqdn(dd.hostname)

        if is_internal:
            mgmt_gw_port: Optional[int] = MgmtGatewayService.INTERNAL_SERVICE_PORT
            protocol = 'https'
            endpoint_suffix = '/internal'
        else:
            mgmt_gw_port = dd.ports[0] if dd.ports else None
            protocol = 'https' if mgmt_gw_spec.ssl else 'http'
            endpoint_suffix = ''

        mgmt_gw_endpoint = build_url(scheme=protocol, host=mgmt_gw_addr, port=mgmt_gw_port)
        return f'{mgmt_gw_endpoint}{endpoint_suffix}'

    def get_mgmt_gw_internal_endpoint(self) -> Optional[str]:
        return self._get_mgmt_gw_endpoint(is_internal=True)

    def get_mgmt_gw_external_endpoint(self) -> Optional[str]:
        return self._get_mgmt_gw_endpoint(is_internal=False)

    def _get_cephadm_binary_path(self) -> str:
        import hashlib
        m = hashlib.sha256()
        m.update(self._cephadm)
        return f'/var/lib/ceph/{self._cluster_fsid}/cephadm.{m.hexdigest()}'

    def _kick_serve_loop(self) -> None:
        self.log.debug('_kick_serve_loop')
        self.event.set()

    def serve(self) -> None:
        """
        The main loop of cephadm.

        A command handler will typically change the declarative state
        of cephadm. This loop will then attempt to apply this new state.
        """
        # for ssh in serve
        self.event_loop = ssh.EventLoopThread()

        serve = CephadmServe(self)
        serve.serve()

    def wait_async(self, coro: Awaitable[T], timeout: Optional[int] = None) -> T:
        if not timeout:
            timeout = self.default_cephadm_command_timeout
            # put a lower bound of 60 seconds in case users
            # accidentally set it to something unreasonable.
            # For example if they though it was in minutes
            # rather than seconds
            if timeout < 60:
                self.log.info(f'Found default timeout set to {timeout}. Instead trying minimum of 60.')
                timeout = 60
        return self.event_loop.get_result(coro, timeout)

    def _any_inventory_host(self) -> Optional[str]:
        """Return an arbitrary inventory host (the first one), or None."""
        return next(iter(self.inventory.keys()), None)

    def update_host_timeout_error(self, host: str, remove: bool = False) -> None:
        if 'CEPHADM_HOST_TIMEOUT_ERROR' in self.health_checks:
            hosts = self.health_checks['CEPHADM_HOST_TIMEOUT_ERROR'].get('detail', [])
        else:
            hosts = []
        if remove and host not in hosts:
            # If the host being removed isn't in the host list, there's no way we'd be removing
            # the last host from the list, so no need to worry about clearing the warning
            return
        elif remove:
            hosts.remove(host)
        elif not remove and host in hosts:
            # If the host was in the host list we got, the warning must already exist and
            # include the host, so nothing to be done
            return
        else:  # not remove and host is not in list case
            hosts.append(host)

        if not hosts:
            self.remove_health_warning('CEPHADM_HOST_TIMEOUT_ERROR')
        else:
            self.set_health_warning(
                'CEPHADM_HOST_TIMEOUT_ERROR',
                f'SSH command execution failed with TimeoutError for {len(hosts)} hosts',
                len(hosts),
                hosts
            )
        return

    @contextmanager
    def async_timeout_handler(self, host: Optional[str] = '',
                              cmd: Optional[str] = '',
                              timeout: Optional[int] = None) -> Iterator[None]:
        # this is meant to catch asyncio.TimeoutError and convert it into an
        # OrchestratorError which much of the cephadm codebase is better equipped to handle.
        # If the command being run, the host it is run on, or the timeout being used
        # are provided, that will be included in the OrchestratorError's message
        try:
            yield
        except (asyncio.TimeoutError, concurrent.futures.TimeoutError):
            # raise health warning for timeout issue
            if host:
                self.update_host_timeout_error(host)
            err_str: str = ''
            if cmd:
                err_str = f'Command "{cmd}" timed out '
            else:
                err_str = 'Command timed out '
            if host:
                err_str += f'on host {host} '
            if timeout:
                err_str += f'(non-default {timeout} second timeout)'
            else:
                err_str += (f'(default {self.default_cephadm_command_timeout} second timeout)')
            raise OrchestratorError(err_str)
        except concurrent.futures.CancelledError as e:
            err_str = ''
            if cmd:
                err_str = f'Command "{cmd}" failed '
            else:
                err_str = 'Command failed '
            if host:
                err_str += f'on host {host} '
            err_str += f' - {str(e)}'
            raise OrchestratorError(err_str)
        else:
            if host:
                self.update_host_timeout_error(host, remove=True)

    def set_container_image(self, entity: str, image: str) -> None:
        self.check_mon_command({
            'prefix': 'config set',
            'name': 'container_image',
            'value': image,
            'who': entity,
        })

    def config_notify(self) -> None:
        """
        This method is called whenever one of our config options is changed.

        TODO: this method should be moved into mgr_module.py
        """
        for opt in self.MODULE_OPTIONS:
            setattr(self,
                    opt['name'],  # type: ignore
                    self.get_module_option(opt['name']))  # type: ignore
            self.log.debug(' mgr option %s = %s',
                           opt['name'], getattr(self, opt['name']))  # type: ignore
        for opt in self.NATIVE_OPTIONS:
            setattr(self,
                    opt,  # type: ignore
                    self.get_ceph_option(opt))
            self.log.debug(' native option %s = %s', opt, getattr(self, opt))  # type: ignore

        self.event.set()

    def notify(self, notify_type: NotifyType, notify_id: Optional[str]) -> None:
        if notify_type == NotifyType.mon_map:
            # get monmap mtime so we can refresh configs when mons change
            monmap = self.get('mon_map')
            self.last_monmap = str_to_datetime(monmap['modified'])
            if self.last_monmap and self.last_monmap > datetime_now():
                self.last_monmap = None  # just in case clocks are skewed
            if getattr(self, 'manage_etc_ceph_ceph_conf', False):
                # getattr, due to notify() being called before config_notify()
                self._kick_serve_loop()
        if notify_type == NotifyType.pg_summary:
            self._trigger_osd_removal()

    def _trigger_osd_removal(self) -> None:
        remove_queue = self.to_remove_osds.as_osd_ids()
        if not remove_queue:
            return
        data = self.get("osd_stats")
        for osd in data.get('osd_stats', []):
            if osd.get('num_pgs') == 0:
                # if _ANY_ osd that is currently in the queue appears to be empty,
                # start the removal process
                if int(osd.get('osd')) in remove_queue:
                    self.log.debug('Found empty osd. Starting removal process')
                    # if the osd that is now empty is also part of the removal queue
                    # start the process
                    self._kick_serve_loop()

    def pause(self) -> None:
        if not self.paused:
            self.log.info('Paused')
            self.set_store('pause', 'true')
            self.paused = True
            # wake loop so we update the health status
            self._kick_serve_loop()

    def resume(self) -> None:
        if self.paused:
            self.log.info('Resumed')
            self.paused = False
            self.set_store('pause', None)
        # unconditionally wake loop so that 'orch resume' can be used to kick
        # cephadm
        self._kick_serve_loop()

    def get_unique_name(
            self,
            daemon_type: str,
            host: str,
            existing: List[orchestrator.DaemonDescription],
            prefix: Optional[str] = None,
            forcename: Optional[str] = None,
            rank: Optional[int] = None,
            rank_generation: Optional[int] = None,
    ) -> str:
        """
        Generate a unique random service name
        """
        suffix = daemon_type not in [
            'mon', 'crash', 'ceph-exporter', 'node-proxy',
            'prometheus', 'node-exporter', 'grafana', 'alertmanager',
            'container', 'agent', 'snmp-gateway', 'loki', 'promtail', 'alloy',
            'elasticsearch', 'jaeger', 'mgmt-gateway', 'oauth2-proxy'
        ]
        if forcename:
            if len([d for d in existing if d.daemon_id == forcename]):
                raise orchestrator.OrchestratorValidationError(
                    f'name {daemon_type}.{forcename} already in use')
            return forcename

        if '.' in host:
            host = host.split('.')[0]
        while True:
            if prefix:
                name = prefix + '.'
            else:
                name = ''
            if rank is not None and rank_generation is not None:
                name += f'{rank}.{rank_generation}.'
            name += host
            if suffix:
                name += '.' + ''.join(random.choice(string.ascii_lowercase)
                                      for _ in range(6))
            if len([d for d in existing if d.daemon_id == name]):
                if not suffix:
                    raise orchestrator.OrchestratorValidationError(
                        f'name {daemon_type}.{name} already in use')
                self.log.debug('name %s exists, trying again', name)
                continue
            return name

    def validate_ssh_config_content(self, ssh_config: Optional[str]) -> None:
        if ssh_config is None or len(ssh_config.strip()) == 0:
            raise OrchestratorValidationError('ssh_config cannot be empty')
        # StrictHostKeyChecking is [yes|no] ?
        res = re.findall(r'StrictHostKeyChecking\s+.*', ssh_config)
        if not res:
            raise OrchestratorValidationError('ssh_config requires StrictHostKeyChecking')
        for s in res:
            if 'ask' in s.lower():
                raise OrchestratorValidationError(f'ssh_config cannot contain: \'{s}\'')

    def validate_ssh_config_fname(self, ssh_config_fname: str) -> None:
        if not os.path.isfile(ssh_config_fname):
            raise OrchestratorValidationError("ssh_config \"{}\" does not exist".format(
                ssh_config_fname))

    def _process_ls_output(self, host: str, ls: List[Dict[str, Any]]) -> None:
        def _as_datetime(value: Optional[str]) -> Optional[datetime.datetime]:
            return str_to_datetime(value) if value is not None else None

        dm = {}
        for d in ls:
            if not d['style'].startswith('cephadm'):
                continue
            if d['fsid'] != self._cluster_fsid:
                continue
            if '.' not in d['name']:
                continue
            daemon_type = d['name'].split('.')[0]
            if daemon_type not in orchestrator.KNOWN_DAEMON_TYPES:
                logger.warning(f"Found unknown daemon type {daemon_type} on host {host}")
                continue

            container_id = d.get('container_id')
            if container_id:
                # shorten the hash
                container_id = container_id[0:12]
            rank = int(d['rank']) if d.get('rank') is not None else None
            rank_generation = int(d['rank_generation']) if d.get(
                'rank_generation') is not None else None
            status, status_desc = None, 'unknown'
            if 'state' in d:
                status_desc = d['state']
                status = {
                    'running': DaemonDescriptionStatus.running,
                    'stopped': DaemonDescriptionStatus.stopped,
                    'error': DaemonDescriptionStatus.error,
                    'unknown': DaemonDescriptionStatus.unknown,
                }[d['state']]

            cached_dd = None
            try:
                cached_dd = self.cache.get_daemon(d['name'], host)
            except OrchestratorError:
                self.log.debug(f'Could not find daemon {d["name"]} in cache')

            sd = orchestrator.DaemonDescription(
                daemon_type=daemon_type,
                daemon_id='.'.join(d['name'].split('.')[1:]),
                hostname=host,
                container_id=container_id,
                container_image_id=d.get('container_image_id'),
                container_image_name=d.get('container_image_name'),
                container_image_digests=d.get('container_image_digests'),
                version=d.get('version'),
                status=status,
                status_desc=status_desc,
                created=_as_datetime(d.get('created')),
                started=_as_datetime(d.get('started')),
                last_refresh=datetime_now(),
                last_configured=_as_datetime(d.get('last_configured')),
                last_deployed=_as_datetime(d.get('last_deployed')),
                memory_usage=d.get('memory_usage'),
                memory_request=d.get('memory_request'),
                memory_limit=d.get('memory_limit'),
                cpu_percentage=d.get('cpu_percentage'),
                service_name=d.get('service_name'),
                ports=d.get('ports'),
                ip=d.get('ip'),
                deployed_by=d.get('deployed_by'),
                systemd_unit=d.get('systemd_unit'),
                rank=rank,
                rank_generation=rank_generation,
                extra_container_args=d.get('extra_container_args'),
                extra_entrypoint_args=d.get('extra_entrypoint_args'),
                pending_daemon_config=cached_dd.pending_daemon_config if cached_dd else False,
                user_stopped=cached_dd.user_stopped if cached_dd else False,
            )

            dm[sd.name()] = sd
        self.log.debug('Refreshed host %s daemons (%d)' % (host, len(dm)))
        self.cache.update_host_daemons(host, dm)
        self.cache.save_host(host)
        return None

    def update_watched_hosts(self) -> None:
        # currently, we are watching hosts with nfs daemons
        hosts_to_watch = [d.hostname for d in self.cache.get_daemons(
        ) if d.daemon_type in RESCHEDULE_FROM_OFFLINE_HOSTS_TYPES]
        self.offline_watcher.set_hosts(list(set([h for h in hosts_to_watch if h is not None])))

    def offline_hosts_remove(self, host: str) -> None:
        host = normalize_hostname(host)
        if host in self.offline_hosts:
            self.offline_hosts.remove(host)
            self._invalidate_all_host_metadata_and_kick_serve(host)

    def update_failed_daemon_health_check(self) -> None:
        failed_daemons = []
        for dd in self.cache.get_error_daemons():
            if dd.daemon_type == 'agent':  # agents tracked by CEPHADM_AGENT_DOWN
                continue
            assert dd.daemon_type is not None
            svc_type = daemon_type_to_service(dd.daemon_type)
            if (svc_type in ServiceSpec.REQUIRES_SERVICE_ID
                    and dd.service_name() in self.spec_store.spec_deleted):
                # Service is being removed; daemon failure will be
                # resolved by orphan cleanup. Don't raise a health
                # alert that clears itself once removal completes.
                continue
            failed_daemons.append('daemon %s on %s is in %s state' % (
                dd.name(), dd.hostname, dd.status_desc
            ))
        self.remove_health_warning('CEPHADM_FAILED_DAEMON')
        if failed_daemons:
            self.set_health_warning('CEPHADM_FAILED_DAEMON', f'{len(failed_daemons)} failed cephadm daemon(s)', len(
                failed_daemons), failed_daemons)

    def get_first_matching_network_ip(
        self,
        host: str,
        sspec: ServiceSpec,
        sspec_networks: Optional[List[str]] = None
    ) -> Optional[str]:
        if not sspec_networks:
            sspec_networks = sspec.networks
        for subnet, ifaces in self.cache.networks.get(host, {}).items():
            host_network = ipaddress.ip_network(subnet)
            for spec_network_str in sspec_networks:
                spec_network = ipaddress.ip_network(spec_network_str)
                if host_network.overlaps(spec_network):
                    return list(ifaces.values())[0][0]
                logger.error(f'{spec_network} from {sspec.service_name()} spec does not overlap with {host_network} on {host}')
        return None

    def get_bond_members(self, host: str, iface: str) -> Set[str]:
        """Return the member devices of iface on host, empty if it is not a bond.

        Read from the interface metadata already collected by 'cephadm
        gather-facts', which reports a bond's member devices as its
        lower_devs_list.
        """
        nic = self.cache.get_facts(host).get('interfaces', {}).get(iface, {})
        if nic.get('nic_type') != 'bonding':
            return set()
        return set(nic.get('lower_devs_list') or [])

    @staticmethod
    def can_run() -> Tuple[bool, str]:
        if asyncssh is not None:
            return True, ""
        else:
            return False, "loading asyncssh library:{}".format(
                asyncssh_import_error)

    def available(self) -> Tuple[bool, str, Dict[str, Any]]:
        """
        The cephadm orchestrator is always available.
        """
        ok, err = self.can_run()
        if not ok:
            return ok, err, {}
        if not self.ssh_key or not self.ssh_pub:
            return False, 'SSH keys not set. Use `ceph cephadm set-priv-key` and `ceph cephadm set-pub-key` or `ceph cephadm generate-key`', {}

        # mypy is unable to determine type for _processes since it's private
        worker_count: int = self._worker_pool._processes  # type: ignore
        ret = {
            "workers": worker_count,
            "paused": self.paused,
        }

        return True, err, ret

    def _setup_user_on_host(self, host: str, user: str, ssh_pub_key: str,
                            addr: Optional[str] = None) -> None:
        """
        Setup sudoers and copy SSH key by calling cephadm setup-ssh-user.
        User must already exist on the host.
        For root user, only SSH key is copied (sudoers setup is skipped).
        """
        self.log.debug('Setting up user %s on host %s', user, host)
        try:
            out, err, code = self.wait_async(
                CephadmServe(self)._run_cephadm(
                    host,
                    cephadmNoImage,
                    'setup-ssh-user',
                    ['--ssh-user', user, '--ssh-pub-key', ssh_pub_key],
                    addr=addr,
                    error_ok=False,
                    no_fsid=True
                )
            )
            if code != 0:
                msg = f'Failed to setup user {user} on host {host}: {err}'
                self.log.error(msg)
                raise OrchestratorError(msg)
            self.log.info('Successfully set up user %s on host %s', user, host)
        except OrchestratorError:
            raise
        except Exception as e:
            msg = f'Failed to setup user {user} on host {host}: {e}'
            self.log.exception(msg)
            raise OrchestratorError(msg)

    def _setup_user_on_all_hosts(self, user: str) -> None:
        """
        Setup sudoers and copy SSH key on all hosts in the cluster.
        For root user, only SSH key is copied (sudoers setup is skipped).
        """
        if not self.ssh_pub:
            raise OrchestratorError(
                'No SSH public key configured. '
                'Please generate or set SSH keys first using '
                '`ceph cephadm generate-key` or `ceph cephadm set-pub-key`.'
            )

        hosts = self.cache.get_hosts()
        if not hosts:
            self.log.warning('No hosts in inventory, skipping user setup')
            return

        self.log.info('Setting up user %s on %s host(s)', user, len(hosts))

        @forall_hosts
        def setup_user_on_host(host: str) -> Tuple[str, Optional[str]]:
            """Returns (host, error_message) tuple. error_message is None on success."""
            try:
                assert self.ssh_pub
                self._setup_user_on_host(host, user, self.ssh_pub)
                return (host, None)
            except Exception as e:
                self.log.error('Failed to setup user %s on host %s: %s', user, host, e)
                return (host, str(e))

        results = setup_user_on_host(hosts)
        failed_hosts = [(host, error) for host, error in results if error is not None]
        if failed_hosts:
            self.log.error('Failed to setup user %s on %s of %s host(s)', user, len(failed_hosts), len(hosts))
            error_parts = [f'Failed to setup user {user} on the following hosts:']
            for host, error in failed_hosts:
                error_parts.append(f'  - {host}: {error}')
            error_parts.extend([
                f'\nPlease ensure user {user} exists on these hosts and retry:',
                f'  1. Create user: useradd -m -s /bin/bash {user}',
                f'  2. Retry: ceph cephadm set-user {user}',
                '\nOr manually complete the setup:',
                f'  1. Setup sudoers: echo "{user} ALL=(ALL) NOPASSWD: ALL" > /etc/sudoers.d/{user}',
                f'  2. Set permissions: chmod 440 /etc/sudoers.d/{user}',
                '  3. Copy SSH key: ceph cephadm get-pub-key > ~/ceph.pub',
                f'  4. Add key: ssh-copy-id -f -i ~/ceph.pub {user}@HOST',
                '\nAnd use --skip-pre-steps flag to skip automatic setup.'
            ])
            raise OrchestratorError('\n'.join(error_parts))

        self.log.info('Successfully set up user %s on all %s host(s)', user, len(hosts))

    def _validate_and_set_ssh_val(self, what: str, new: Optional[str], old: Optional[str]) -> None:
        self.set_store(what, new)
        self.ssh._reconfig_ssh()
        if self.cache.get_hosts():
            # Can't check anything without hosts
            host = self.cache.get_hosts()[0]
            r = CephadmServe(self)._check_host(host)
            if r is not None:
                # connection failed reset user
                self.set_store(what, old)
                self.ssh._reconfig_ssh()
                raise OrchestratorError('ssh connection %s@%s failed' % (self.ssh_user, host))
        self.log.info(f'Set ssh {what}')

    @CephadmCLICommand.Write(
        prefix='cephadm set-ssh-config')
    def _set_ssh_config(self, inbuf: Optional[str] = None) -> Tuple[int, str, str]:
        """
        Set the ssh_config file (use -i <ssh_config>)
        """
        # Set an ssh_config file provided from stdin

        old = self.ssh_config
        if inbuf == old:
            return 0, "value unchanged", ""
        self.validate_ssh_config_content(inbuf)
        self._validate_and_set_ssh_val('ssh_config', inbuf, old)
        return 0, "", ""

    @CephadmCLICommand.Write('cephadm clear-ssh-config')
    def _clear_ssh_config(self) -> Tuple[int, str, str]:
        """
        Clear the ssh_config file
        """
        # Clear the ssh_config file provided from stdin
        self.set_store("ssh_config", None)
        self.ssh_config_tmp = None
        self.log.info('Cleared ssh_config')
        self.ssh._reconfig_ssh()
        return 0, "", ""

    @CephadmCLICommand.Read('cephadm get-ssh-config')
    def _get_ssh_config(self) -> HandleCommandResult:
        """
        Returns the ssh config as used by cephadm
        """
        if self.ssh_config_file:
            self.validate_ssh_config_fname(self.ssh_config_file)
            with open(self.ssh_config_file) as f:
                return HandleCommandResult(stdout=f.read())
        ssh_config = self.get_store("ssh_config")
        if ssh_config:
            return HandleCommandResult(stdout=ssh_config)
        return HandleCommandResult(stdout=get_default_ssh_config())

    @CephadmCLICommand.Read('cephadm agent-stats')
    def _agent_stats(self, format: Format = Format.plain) -> HandleCommandResult:
        """Show in-memory cephadm-agent request and persistence diagnostics."""
        if format not in [Format.plain, Format.json, Format.json_pretty]:
            return HandleCommandResult(
                retval=1,
                stderr='Requested format is not supported for cephadm agent stats',
            )

        mgr_name = f'mgr.{self.get_mgr_id()}'
        if format == Format.plain:
            return HandleCommandResult(
                stdout=self.agent_metadata_stats.format_plain(mgr_name)
            )

        stats = self.agent_metadata_stats.snapshot(mgr_name)
        return HandleCommandResult(
            stdout=json.dumps(stats, indent=2 if format == Format.json_pretty else None,
                              sort_keys=True) + '\n'
        )

    @CephadmCLICommand.Write('cephadm agent-stats reset')
    def _agent_stats_reset(self) -> HandleCommandResult:
        """Reset in-memory cephadm-agent diagnostics."""
        self.agent_metadata_stats.reset()
        return HandleCommandResult(stdout='cephadm agent stats reset\n')

    @CephadmCLICommand.Write('cephadm generate-key')
    def _generate_key(self) -> Tuple[int, str, str]:
        """
        Generate a cluster SSH key (if not present)
        """
        if not self.ssh_pub or not self.ssh_key:
            fips_enabled = is_fips_enabled()
            key_type = 'rsa' if fips_enabled else 'ed25519'
            self.log.info(
                'Generating %s ssh key%s...',
                key_type,
                ' for FIPS mode' if fips_enabled else '',
            )
            tmp_dir = TemporaryDirectory()
            path = tmp_dir.name + '/key'
            args = [
                '/usr/bin/ssh-keygen',
                '-t', key_type,
            ]

            if fips_enabled:
                args.extend(['-b', '4096'])

            args.extend([
                '-C', 'ceph-%s' % self._cluster_fsid,
                '-N', '',
                '-f', path,
            ])

            try:
                subprocess.check_call(args)
                with open(path, 'r') as f:
                    secret = f.read()
                with open(path + '.pub', 'r') as f:
                    pub = f.read()
            finally:
                os.unlink(path)
                os.unlink(path + '.pub')
                tmp_dir.cleanup()
            self.set_store('ssh_identity_key', secret)
            self.set_store('ssh_identity_pub', pub)
            self.ssh._reconfig_ssh()
        return 0, '', ''

    @CephadmCLICommand.Write(
        'cephadm set-priv-key')
    def _set_priv_key(self, inbuf: Optional[str] = None) -> Tuple[int, str, str]:
        """Set cluster SSH private key (use -i <private_key>)"""
        if inbuf is None or len(inbuf) == 0:
            return -errno.EINVAL, "", "empty private ssh key provided"
        old = self.ssh_key
        if inbuf == old:
            return 0, "value unchanged", ""
        self._validate_and_set_ssh_val('ssh_identity_key', inbuf, old)
        self.log.info('Set ssh private key')
        return 0, "", ""

    @CephadmCLICommand.Write(
        'cephadm set-pub-key')
    def _set_pub_key(self, inbuf: Optional[str] = None) -> Tuple[int, str, str]:
        """Set cluster SSH public key (use -i <public_key>)"""
        if inbuf is None or len(inbuf) == 0:
            return -errno.EINVAL, "", "empty public ssh key provided"
        old = self.ssh_pub
        if inbuf == old:
            return 0, "value unchanged", ""
        self._validate_and_set_ssh_val('ssh_identity_pub', inbuf, old)
        return 0, "", ""

    @CephadmCLICommand.Write(
        'cephadm set-signed-cert')
    def _set_signed_cert(self, inbuf: Optional[str] = None) -> Tuple[int, str, str]:
        """Set a signed cert if CA signed keys are being used (use -i <cert_filename>)"""
        if inbuf is None or len(inbuf) == 0:
            return -errno.EINVAL, "", "empty cert file provided"
        old = self.ssh_cert
        if inbuf == old:
            return 0, "value unchanged", ""
        self._validate_and_set_ssh_val('ssh_identity_cert', inbuf, old)
        return 0, "", ""

    @CephadmCLICommand.Write(
        'cephadm clear-key')
    def _clear_key(self) -> Tuple[int, str, str]:
        """Clear cluster SSH key"""
        self.set_store('ssh_identity_key', None)
        self.set_store('ssh_identity_pub', None)
        self.set_store('ssh_identity_cert', None)
        self.ssh._reconfig_ssh()
        self.log.info('Cleared cluster SSH key')
        return 0, '', ''

    @CephadmCLICommand.Read(
        'cephadm get-pub-key')
    def _get_pub_key(self) -> Tuple[int, str, str]:
        """Show SSH public key for connecting to cluster hosts"""
        if self.ssh_pub:
            return 0, self.ssh_pub, ''
        else:
            return -errno.ENOENT, '', 'No cluster SSH key defined'

    @CephadmCLICommand.Read(
        'cephadm get-signed-cert')
    def _get_signed_cert(self) -> Tuple[int, str, str]:
        """Show SSH signed cert for connecting to cluster hosts using CA signed keys"""
        if self.ssh_cert:
            return 0, self.ssh_cert, ''
        else:
            return -errno.ENOENT, '', 'No signed cert defined'

    @CephadmCLICommand.Read(
        'cephadm get-user')
    def _get_user(self) -> Tuple[int, str, str]:
        """
        Show user for SSHing to cluster hosts
        """
        if self.ssh_user is None:
            return -errno.ENOENT, '', 'No cluster SSH user configured'
        else:
            return 0, self.ssh_user, ''

    @CephadmCLICommand.Read(
        'cephadm set-user')
    def set_ssh_user(self, user: str, skip_pre_steps: bool = False) -> Tuple[int, str, str]:
        """
        Set user for SSHing to cluster hosts, passwordless sudo will be needed for non-root users.

        This command will automatically setup passwordless sudo for the user and
        copy SSH public key to the user's authorized_keys.
        Use --skip-pre-steps if you have already manually configured the user on all hosts.
        """
        current_user = self.ssh_user
        if user == current_user:
            return 0, "value unchanged", ""

        if user != 'root' and not skip_pre_steps:
            self.log.info('Setting up SSH user %s on all cluster hosts', user)
            try:
                self._setup_user_on_all_hosts(user)
            except OrchestratorError as e:
                self.log.error('Failed to setup user %s: %s', user, e)
                return -errno.EINVAL, '', str(e)
            except Exception as e:
                msg = f'Failed to setup user {user} on all hosts: {e}'
                self.log.exception(msg)
                return -errno.EINVAL, '', msg

        self._validate_and_set_ssh_val('ssh_user', user, current_user)
        current_ssh_config = self._get_ssh_config()
        new_ssh_config = re.sub(r"(\s{2}User\s)(.*)", r"\1" + user, current_ssh_config.stdout)
        self._set_ssh_config(new_ssh_config)

        msg = 'ssh user set to %s' % user
        if user != 'root':
            msg += '. sudo will be used'
        self.log.info(msg)
        return 0, msg, ''

    @CephadmCLICommand.Read(
        'cephadm registry-login')
    def registry_login(self, url: Optional[str] = None, username: Optional[str] = None, password: Optional[str] = None, inbuf: Optional[str] = None) -> Tuple[int, str, str]:
        """
        Set custom registry login info by providing url, username and password or json file with login info (-i <file>)
        """
        # if password not given in command line, get it through file input
        if not (url and username and password) and (inbuf is None or len(inbuf) == 0):
            return -errno.EINVAL, "", ("Invalid arguments. Please provide arguments <url> <username> <password> "
                                       "or -i <login credentials json file>")
        elif (url and username and password):
            registry_json = {'registry_credentials': [{'url': url, 'username': username, 'password': password}]}
        else:
            assert isinstance(inbuf, str)
            registry_json = json.loads(inbuf)
            registry_creds = registry_json.get('registry_credentials')
            if not registry_creds:
                if isinstance(registry_json, dict) and all(
                    isinstance(k, str) and isinstance(v, str) for k, v in registry_json.items()
                ):
                    registry_creds = [registry_json]  # type: ignore[list-item]
                    registry_json = {'registry_credentials': registry_creds}
                else:
                    return -errno.EINVAL, "", "Invalid login credentials json file"
            for d in registry_creds:
                if "url" not in d or "username" not in d or "password" not in d:
                    return -errno.EINVAL, "", ("json provided for custom registry login did not include all necessary fields. "
                                               "Please setup json file as\n"
                                               "{\n"
                                               " \"url\": \"REGISTRY_URL\",\n"
                                               " \"username\": \"REGISTRY_USERNAME\",\n"
                                               " \"password\": \"REGISTRY_PASSWORD\"\n"
                                               "}\n")

        # verify login info works by attempting login on random host
        host = None
        for host_name in self.inventory.keys():
            host = host_name
            break
        if not host:
            raise OrchestratorError('no hosts defined')
        with self.async_timeout_handler(host, 'cephadm registry-login'):
            r = self.wait_async(CephadmServe(self)._registry_login(host, registry_json))
        if r is not None:
            return 1, '', r
        # if logins succeeded, store info
        self.log.debug("Host logins successful. Storing login info.")
        self.set_store('registry_credentials', json.dumps(registry_json))
        # distribute new login info to all hosts
        self.cache.distribute_new_registry_login_info()
        return 0, "registry login scheduled", ''

    @CephadmCLICommand.Read('cephadm check-host')
    def check_host(self, host: str, addr: Optional[str] = None) -> Tuple[int, str, str]:
        """Check whether we can access and manage a remote host"""
        try:
            try:
                with self.async_timeout_handler(host, f'cephadm check-host --expect-hostname {host}'):
                    out, err, code = self.wait_async(
                        CephadmServe(self)._run_cephadm(
                            host, cephadmNoImage, 'check-host', ['--expect-hostname', host],
                            addr=addr, error_ok=True, no_fsid=True))
            finally:
                self._close_unmanaged_host_con(host)
            if code:
                return 1, '', ('check-host failed:\n' + '\n'.join(err))
        except ssh.HostConnectionError as e:
            self.log.exception(
                f"check-host failed for '{host}' at addr ({e.addr}) due to connection failure: {str(e)}")
            return 1, '', ('check-host failed:\n'
                           + f"Failed to connect to {host} at address ({e.addr}): {str(e)}")
        except OrchestratorError:
            self.log.exception(f"check-host failed for '{host}'")
            return 1, '', ('check-host failed:\n'
                           + f"Host '{host}' not found. Use 'ceph orch host ls' to see all managed hosts.")
        # if we have an outstanding health alert for this host, give the
        # serve thread a kick
        if 'CEPHADM_HOST_CHECK_FAILED' in self.health_checks:
            for item in self.health_checks['CEPHADM_HOST_CHECK_FAILED']['detail']:
                if item.startswith('host %s ' % host):
                    self.event.set()
        return 0, '%s (%s) ok' % (host, addr), '\n'.join(err)

    @CephadmCLICommand.Read(
        'cephadm prepare-host')
    def _prepare_host(self, host: str, addr: Optional[str] = None) -> Tuple[int, str, str]:
        """Prepare a remote host for use with cephadm"""
        try:
            with self.async_timeout_handler(host, 'cephadm prepare-host'):
                out, err, code = self.wait_async(
                    CephadmServe(self)._run_cephadm(
                        host, cephadmNoImage, 'prepare-host', ['--expect-hostname', host],
                        addr=addr, error_ok=True, no_fsid=True))
        finally:
            self._close_unmanaged_host_con(host)
        if code:
            return 1, '', ('prepare-host failed:\n' + '\n'.join(err))
        # if we have an outstanding health alert for this host, give the
        # serve thread a kick
        if 'CEPHADM_HOST_CHECK_FAILED' in self.health_checks:
            for item in self.health_checks['CEPHADM_HOST_CHECK_FAILED']['detail']:
                if item.startswith('host %s ' % host):
                    self.event.set()
        return 0, '%s (%s) ok' % (host, addr), '\n'.join(err)

    def _prepare_host_for_sudo_hardening(
        self,
        host: str,
        cephadm_args: List[str],
        addr: Optional[str] = None
    ) -> Tuple[str, bool, str]:
        """
        Prepare a host for sudo hardening by executing cephadm prepare-host-sudo-hardening.
        """
        try:
            self.log.debug('Preparing host %s for sudo hardening...', host)
            addr = addr or (self.inventory.get_addr(host) if host in self.inventory else None)

            with self.async_timeout_handler(host, 'cephadm prepare-host-sudo-hardening'):
                out, err, code = self.wait_async(
                    CephadmServe(self)._run_cephadm(
                        host,
                        cephadmNoImage,
                        'prepare-host-sudo-hardening',
                        cephadm_args,
                        addr=addr, error_ok=True, no_fsid=True))
            if code:
                error_msg = '\n'.join(err) if err else 'Unknown error'
                self.log.error('Failed to prepare host %s: %s', host, error_msg)
                return (host, False, error_msg)
            self.log.debug('Successfully prepared host %s', host)
            return (host, True, '')
        except Exception as e:
            error_msg = str(e)
            self.log.exception('Exception while preparing host %s: %s', host, error_msg)
            return (host, False, error_msg)

    @forall_hosts
    def _prepare_hosts_for_sudo_hardening(
        self,
        host: str,
        cephadm_args: List[str],
        addr: Optional[str] = None
    ) -> Tuple[str, bool, str]:
        return self._prepare_host_for_sudo_hardening(host, cephadm_args, addr)

    @CephadmCLICommand.Write('cephadm prepare-host-and-enable-sudo-hardening')
    def _prepare_host_and_enable_sudo_hardening(
        self,
        user: str,
        host_label: Optional[str] = None
    ) -> Tuple[int, str, str]:
        """
        Prepare hosts and enable sudo hardening for the cluster.
        This command performs a complete sudo hardening setup:
        1. Prepare each host for sudo hardening (install cephadm, configure sudoers) - executed on all hosts
        2. Set SSH user to the specified user for cluster operations (without pre-steps)
        3. Enable sudo hardening globally for the cluster
        """
        if not self.ssh_pub:
            return 1, '', 'Error: No SSH public key configured. Run "ceph cephadm generate-key" first.'
        if host_label:
            hosts_to_prepare = [h for h in self.cache.get_hosts()
                                if self.inventory.has_label(h, host_label)]
        else:
            hosts_to_prepare = self.cache.get_hosts()
        if not hosts_to_prepare:
            return 1, '', 'Error: No hosts found'
        self.log.debug('Preparing %s host(s) in the cluster: %s', len(hosts_to_prepare), ", ".join(hosts_to_prepare))

        # Prepare arguments for the cephadm command
        args = []
        args.extend(['--ssh-user', user])
        args.extend(['--ssh-pub-key', self.ssh_pub])
        ceph_version = self._get_cephadm_version_for_host_prep()
        if ceph_version:
            args.extend(['--cephadm-version', ceph_version])

        # Step 1: Prepare each host for sudo hardening (executed on all target hosts in parallel)
        self.log.debug('Step 1: Preparing %s host(s) for sudo hardening in parallel', len(hosts_to_prepare))
        host_args = [(host, args) for host in hosts_to_prepare]
        try:
            host_results = self._prepare_hosts_for_sudo_hardening(host_args)
        except Exception as e:
            self.log.exception('Failed to prepare hosts in parallel: %s', e)
            return 1, '', f'Failed to prepare hosts: {str(e)}'
        failed_hosts = []
        for hostname, success, error_msg in host_results:
            if not success:
                failed_hosts.append(hostname)
        if failed_hosts:
            return 1, '', f'Failed to prepare {len(failed_hosts)} host(s): {", ".join(failed_hosts)}'
        self.log.debug('All %s hosts prepared successfully', len(hosts_to_prepare))

        # Step 2: Enable sudo hardening globally
        self.log.debug('Step 2: Enabling sudo hardening...')
        try:
            if not self.sudo_hardening:
                self.set_module_option('sudo_hardening', True)
                self.sudo_hardening = True
        except Exception as e:
            error_msg = f'Failed to enable sudo hardening: {e}'
            self.log.exception(error_msg)
            return 1, '', error_msg

        # Step 3: Set SSH user for cluster operations
        self.log.debug('Step 3: Setting SSH user to %s for cluster operations', user)
        try:
            # Call set_ssh_user with skip_pre_steps=True since we've already prepared the hosts
            current_user = self.ssh_user
            if current_user != user:
                retval, out_msg, err_msg = self.set_ssh_user(user, skip_pre_steps=True)
                if retval != 0:
                    error_msg = f'Failed to set SSH user: {err_msg}'
                    self.log.error(error_msg)
                    return 1, '', error_msg
        except Exception as e:
            error_msg = f'Failed to set SSH user: {e}'
            self.log.exception(error_msg)
            return 1, '', error_msg

        success_msg = (
            f'Sudo hardening is now active for all cluster operations.\n'
            f'Affected hosts: {", ".join(hosts_to_prepare)}\n'
        )
        self.log.debug(success_msg)
        return 0, success_msg, ''

    @CephadmCLICommand.Write(
        prefix='cephadm set-extra-ceph-conf')
    def _set_extra_ceph_conf(self, inbuf: Optional[str] = None) -> HandleCommandResult:
        """
        Text that is appended to all daemon's ceph.conf.
        Mainly a workaround, till `config generate-minimal-conf` generates
        a complete ceph.conf.

        Warning: this is a dangerous operation.
        """
        if inbuf:
            # sanity check.
            cp = ConfigParser()
            cp.read_string(inbuf, source='<infile>')

        self.set_store("extra_ceph_conf", json.dumps({
            'conf': inbuf,
            'last_modified': datetime_to_str(datetime_now())
        }))
        self.log.info('Set extra_ceph_conf')
        self._kick_serve_loop()
        return HandleCommandResult()

    @CephadmCLICommand.Read(
        'cephadm get-extra-ceph-conf')
    def _get_extra_ceph_conf(self) -> HandleCommandResult:
        """
        Get extra ceph conf that is appended
        """
        return HandleCommandResult(stdout=self.extra_ceph_conf().conf)

    @CephadmCLICommand.Read('cephadm config-check ls')
    def _config_checks_list(self, format: Format = Format.plain) -> HandleCommandResult:
        """List the available configuration checks and their current state"""

        if format not in [Format.plain, Format.json, Format.json_pretty]:
            return HandleCommandResult(
                retval=1,
                stderr="Requested format is not supported when listing configuration checks"
            )

        if format in [Format.json, Format.json_pretty]:
            return HandleCommandResult(
                stdout=to_format(self.config_checker.health_checks,
                                 format,
                                 many=True,
                                 cls=None))

        # plain formatting
        table = PrettyTable(
            ['NAME',
             'HEALTHCHECK',
             'STATUS',
             'DESCRIPTION'
             ], border=False)
        table.align['NAME'] = 'l'
        table.align['HEALTHCHECK'] = 'l'
        table.align['STATUS'] = 'l'
        table.align['DESCRIPTION'] = 'l'
        table.left_padding_width = 0
        table.right_padding_width = 2
        for c in self.config_checker.health_checks:
            table.add_row((
                c.name,
                c.healthcheck_name,
                c.status,
                c.description,
            ))

        return HandleCommandResult(stdout=table.get_string())

    @CephadmCLICommand.Read('cephadm config-check status')
    def _config_check_status(self) -> HandleCommandResult:
        """Show whether the configuration checker feature is enabled/disabled"""
        status = self.config_checks_enabled
        return HandleCommandResult(stdout="Enabled" if status else "Disabled")

    @CephadmCLICommand.Write('cephadm config-check enable')
    def _config_check_enable(self, check_name: str) -> HandleCommandResult:
        """Enable a specific configuration check"""
        if not self._config_check_valid(check_name):
            return HandleCommandResult(retval=1, stderr="Invalid check name")

        err, msg = self._update_config_check(check_name, 'enabled')
        if err:
            return HandleCommandResult(
                retval=err,
                stderr=f"Failed to enable check '{check_name}' : {msg}")

        return HandleCommandResult(stdout="ok")

    @CephadmCLICommand.Write('cephadm config-check disable')
    def _config_check_disable(self, check_name: str) -> HandleCommandResult:
        """Disable a specific configuration check"""
        if not self._config_check_valid(check_name):
            return HandleCommandResult(retval=1, stderr="Invalid check name")

        err, msg = self._update_config_check(check_name, 'disabled')
        if err:
            return HandleCommandResult(retval=err, stderr=f"Failed to disable check '{check_name}': {msg}")
        else:
            # drop any outstanding raised healthcheck for this check
            config_check = self.config_checker.lookup_check(check_name)
            if config_check:
                if config_check.healthcheck_name in self.health_checks:
                    self.health_checks.pop(config_check.healthcheck_name, None)
                    self.set_health_checks(self.health_checks)
            else:
                self.log.error(
                    f"Unable to resolve a check name ({check_name}) to a healthcheck definition?")

        return HandleCommandResult(stdout="ok")

    def _config_check_valid(self, check_name: str) -> bool:
        return check_name in [chk.name for chk in self.config_checker.health_checks]

    def _update_config_check(self, check_name: str, status: str) -> Tuple[int, str]:
        checks_raw = self.get_store('config_checks')
        if not checks_raw:
            return 1, "config_checks setting is not available"

        checks = json.loads(checks_raw)
        checks.update({
            check_name: status
        })
        self.log.info(f"updated config check '{check_name}' : {status}")
        self.set_store('config_checks', json.dumps(checks))
        return 0, ""

    class ExtraCephConf(NamedTuple):
        conf: str
        last_modified: Optional[datetime.datetime]

    def extra_ceph_conf(self) -> 'CephadmOrchestrator.ExtraCephConf':
        data = self.get_store('extra_ceph_conf')
        if not data:
            return CephadmOrchestrator.ExtraCephConf('', None)
        try:
            j = json.loads(data)
        except ValueError:
            msg = 'Unable to load extra_ceph_conf: Cannot decode JSON'
            self.log.exception('%s: \'%s\'', msg, data)
            return CephadmOrchestrator.ExtraCephConf('', None)
        return CephadmOrchestrator.ExtraCephConf(j['conf'], str_to_datetime(j['last_modified']))

    def extra_ceph_conf_is_newer(self, dt: datetime.datetime) -> bool:
        conf = self.extra_ceph_conf()
        if not conf.last_modified:
            return False
        return conf.last_modified > dt

    @CephadmCLICommand.Write(
        'cephadm osd activate'
    )
    def _osd_activate(self, host: List[str]) -> HandleCommandResult:
        """
        Start OSD containers for existing OSDs
        """

        @forall_hosts
        def run(h: str) -> str:
            with self.async_timeout_handler(h, 'cephadm deploy (osd daemon)'):
                return self.wait_async(
                    self.osd_service.deploy_osd_daemons_for_existing_osds(
                        h, DriveGroupSpec(service_type='osd', service_id='')
                    )
                )

        return HandleCommandResult(stdout='\n'.join(run(host)))

    @CephadmCLICommand.Read('cephadm systemd-unit ls')
    def _systemd_unit_ls(
        self,
        hostname: Optional[str] = None,
        daemon_type: Optional[str] = None,
        daemon_id: Optional[str] = None
    ) -> HandleCommandResult:
        daemons = self.systemd_unit_ls(hostname, daemon_type, daemon_id)
        return HandleCommandResult(stdout=json.dumps(daemons, indent=4))

    @CephadmCLICommand.Read('cephadm systemd-unit ls')
    def systemd_unit_ls(
        self,
        hostname: Optional[str] = None,
        daemon_type: Optional[str] = None,
        daemon_id: Optional[str] = None
    ) -> HandleCommandResult:
        # First, some filtering
        if hostname and daemon_type:
            daemons = self.cache.get_daemons_by_type(daemon_type, hostname)
        elif hostname:
            daemons = self.cache.get_daemons_by_host(hostname)
        elif daemon_type:
            daemons = self.cache.get_daemons_by_type(daemon_type)
        else:
            daemons = self.cache.get_daemons()
        if daemon_id:
            daemons = [d for d in daemons if d.daemon_id == daemon_id]
        # intended structure for the dict is
        # {
        #     <host>: {
        #         <daemon_type>: {
        #             <daemon_name>: systemd unit
        #         }
        #     }
        # }
        systemd_unit_dict: Dict[str, Dict[str, Dict[str, str]]] = {}
        for d in daemons:
            # for mypy
            host = d.hostname
            d_type = d.daemon_type
            systemd_unit = d.systemd_unit
            assert host is not None
            assert d_type is not None
            assert systemd_unit is not None
            if host not in systemd_unit_dict:
                systemd_unit_dict[host] = {}
            if d_type not in systemd_unit_dict[host]:
                systemd_unit_dict[host][d_type] = {}
            systemd_unit_dict[host][d_type][d.name()] = systemd_unit
        return HandleCommandResult(stdout=json.dumps(systemd_unit_dict, indent=4))

    @CephadmCLICommand.Read('orch client-keyring ls')
    def _client_keyring_ls(self, format: Format = Format.plain) -> HandleCommandResult:
        """
        List client keyrings under cephadm management
        """
        if format != Format.plain:
            output = to_format(self.keys.keys.values(), format, many=True, cls=ClientKeyringSpec)
        else:
            table = PrettyTable(
                ['ENTITY', 'PLACEMENT', 'MODE', 'OWNER', 'PATH', 'INCLUDE_CEPH_CONF'],
                border=False)
            table.align = 'l'
            table.left_padding_width = 0
            table.right_padding_width = 2
            for ks in sorted(self.keys.keys.values(), key=lambda ks: ks.entity):
                table.add_row((
                    ks.entity, ks.placement.pretty_str(),
                    utils.file_mode_to_str(ks.mode),
                    f'{ks.uid}:{ks.gid}',
                    ks.path,
                    ks.include_ceph_conf
                ))
            output = table.get_string()
        return HandleCommandResult(stdout=output)

    @CephadmCLICommand.Write('orch client-keyring set')
    def _client_keyring_set(
            self,
            entity: str,
            placement: str,
            owner: Optional[str] = None,
            mode: Optional[str] = None,
            no_ceph_conf: bool = False,
    ) -> HandleCommandResult:
        """
        Add or update client keyring under cephadm management
        """
        if not entity.startswith('client.'):
            raise OrchestratorError('entity must start with client.')
        if owner:
            try:
                uid, gid = map(int, owner.split(':'))
            except Exception:
                raise OrchestratorError('owner must look like "<uid>:<gid>", e.g., "0:0"')
        else:
            uid = 0
            gid = 0
        if mode:
            try:
                imode = int(mode, 8)
            except Exception:
                raise OrchestratorError('mode must be an octal mode, e.g. "600"')
        else:
            imode = 0o600
        pspec = PlacementSpec.from_string(placement)
        ks = ClientKeyringSpec(
            entity,
            pspec,
            mode=imode,
            uid=uid,
            gid=gid,
            include_ceph_conf=(not no_ceph_conf)
        )
        self.keys.update(ks)
        self._kick_serve_loop()
        return HandleCommandResult()

    @CephadmCLICommand.Write('orch client-keyring rm')
    def _client_keyring_rm(
            self,
            entity: str,
    ) -> HandleCommandResult:
        """
        Remove client keyring from cephadm management
        """
        self.keys.rm(entity)
        self._kick_serve_loop()
        return HandleCommandResult()

    def get_container_image(
        self,
        daemon_name: str,
        use_current_daemon_image: bool = False,
        force_ceph_image: bool = False,
    ) -> Optional[str]:
        """Return an image for the given daemon_name.
        If `use_current_daemon_image` is set the function will try to re-use
        the image for an existing service.
        If force_ceph_image is true the daemon_name will be ignored and the
        main ceph container image will be returned.
        """
        daemon_type = daemon_name.split('.', 1)[0]
        image: Optional[str] = None
        # Try to use current image if specified. This is necessary
        # because, if we're reconfiguring the daemon, we can
        # run into issues during upgrade. For example if the default grafana
        # image is changing and we pass the new image name when doing
        # the reconfig, we could end up using the UID required by the
        # new image as owner for the config files we write, while the
        # unit.run will still reference the old image that requires those
        # config files to be owned by a different UID
        # Note that "current image" just means the one we picked up
        # when we last ran "cephadm ls" on the host
        if use_current_daemon_image:
            try:
                dd = self.cache.get_daemon(daemon_name=daemon_name)
                if dd.container_image_name:
                    return dd.container_image_name
            except OrchestratorError:
                self.log.debug(f'Could not find daemon {daemon_name} in cache '
                               'while searching for its image')
        if daemon_type in CEPH_IMAGE_TYPES or force_ceph_image:
            # get container image
            image = str(self.get_foreign_ceph_option(
                utils.name_to_config_section(daemon_name),
                'container_image'
            )).strip()
        else:
            images = {
                'alertmanager': self.container_image_alertmanager,
                'elasticsearch': self.container_image_elasticsearch,
                'grafana': self.container_image_grafana,
                'haproxy': self.container_image_haproxy,
                'jaeger': self.container_image_jaeger,
                'keepalived': self.container_image_keepalived,
                'loki': self.container_image_loki,
                'node-exporter': self.container_image_node_exporter,
                'nvmeof': self.container_image_nvmeof,
                'prometheus': self.container_image_prometheus,
                'promtail': self.container_image_promtail,
                'pushgateway': self.container_image_pushgateway,
                'alloy': self.container_image_alloy,
                'snmp-gateway': self.container_image_snmp_gateway,
                'mgmt-gateway': self.container_image_nginx,
                'oauth2-proxy': self.container_image_oauth2_proxy,
                # The image can't be resolved here, the necessary information
                # is only available when a container is deployed (given
                # via spec).
                CustomContainerService.TYPE: None,
                SMBService.TYPE: self.container_image_samba,
            }
            try:
                image = images[daemon_type]
            except KeyError:
                raise ValueError(f'no image for {daemon_type}')

        self.log.debug('%s container image %s' % (daemon_name, image))

        return image

    def _check_valid_addr(self, host: str, addr: str) -> str:
        ip_addr = self._resolve_host_addr(host, addr)
        try:
            with self.async_timeout_handler(host, f'cephadm check-host --expect-hostname {host}'):
                failed = self.wait_async(self._check_host(host, addr))
        except ssh.HostConnectionError as e:
            raise OrchestratorError(str(e))
        # outside async_timeout_handler(): check-host completed, so a timeout
        # warning for the host is cleared even if a check failed
        if failed:
            raise failed
        return ip_addr

    async def _check_host(self, host: str, addr: str) -> Optional[OrchestratorError]:
        """Run 'cephadm check-host' on a host to add.

        Returns the error to report when a check failed, None when all
        passed. Raises only when check-host did not complete (connection
        error, timeout).
        """
        out, err, code = await CephadmServe(self)._run_cephadm(
            host, cephadmNoImage, 'check-host',
            ['--expect-hostname', host],
            addr=addr,
            error_ok=True, no_fsid=True)
        if code:
            msg = 'check-host failed:\n' + '\n'.join(err)
            # err will contain stdout and stderr, so we filter on the message text to
            # only show the errors
            errors = [_i.replace("ERROR: ", "") for _i in err if _i.startswith('ERROR')]
            if errors:
                msg = f'Host {host} ({addr}) failed check(s): {errors}'
            return OrchestratorError(msg)
        return None

    def _check_hosts(self, specs: List[HostSpec]) -> Dict[str, HostCheckResult]:
        """Run the checks of _check_valid_addr() for several hosts at once.

        Adding a host waits for 'cephadm check-host' on it, so adding many
        hosts one after the other keeps the orchestrator busy for the sum of
        all those checks. Run the checks concurrently instead, at most
        max_parallel_host_checks at a time, each with the usual timeout.

        Returns, per hostname, the result of the check, for _add_host(),
        which reports it as _check_valid_addr() would.
        Invalid specs, hostnames that appear more than once and known hosts
        re-added with a new address are left out, and checked by _add_host()
        as before.
        """
        counts = Counter(spec.hostname for spec in specs)
        results: Dict[str, HostCheckResult] = {}
        to_check: Dict[str, Tuple[str, str]] = {}  # hostname -> (addr, resolved address)
        for spec in specs:
            if counts[spec.hostname] > 1:
                continue
            try:
                HostSpec.validate(spec)
            except Exception:
                continue
            # A known host re-added with a new address is checked by
            # _add_host(), on its own. While its check runs, the connection to
            # the new address is cached for the hostname, and other commands
            # for the host, from the serve loop, reuse it although the
            # inventory still has the old address. Checked on its own, that
            # lasts for one check, as before. In the batch, it would last
            # until every host is checked.
            if spec.hostname in self.inventory and self.inventory.get_addr(spec.hostname) != spec.addr:
                continue
            try:
                ip_addr = self._resolve_host_addr(spec.hostname, spec.addr)
            except Exception as e:
                results[spec.hostname] = HostCheckResult(error=e)
                continue
            to_check[spec.hostname] = (spec.addr, ip_addr)
        if not to_check:
            return results

        timeout = max(self.default_cephadm_command_timeout, 60)
        max_parallel = max(self.max_parallel_host_checks, 1)

        async def _check_all() -> Sequence[Union[HostCheckResult, BaseException]]:
            sem = asyncio.Semaphore(max_parallel)

            async def _check_one(host: str, addr: str, ip_addr: str) -> HostCheckResult:
                async with sem:
                    failed = await asyncio.wait_for(self._check_host(host, addr), timeout)
                # check-host completed, whether a check failed or not
                return HostCheckResult(ip_addr, failed=failed)

            # an exception in the results: check-host did not complete
            return await asyncio.gather(
                *(_check_one(host, addr, ip_addr) for host, (addr, ip_addr) in to_check.items()),
                return_exceptions=True)

        # Every check is bounded by its own timeout above, so wait for all of
        # them without an overall one. Not wait_async(): it would apply
        # default_cephadm_command_timeout to the whole batch.
        outcomes = self.event_loop.get_result(_check_all(), None)
        for (host, (_, ip_addr)), outcome in zip(to_check.items(), outcomes):
            # _add_host() reports the result as _check_valid_addr() does, and
            # only for the hosts apply() gets to.
            if isinstance(outcome, HostCheckResult):
                results[host] = outcome
                if outcome.failed is None:
                    continue
            elif isinstance(outcome, asyncio.CancelledError):
                results[host] = HostCheckResult(ip_addr, error=OrchestratorError(
                    f'cephadm check-host on host {host} was cancelled'))
            else:
                results[host] = HostCheckResult(ip_addr, error=outcome)
            # as in _add_host(): a failed check may have added the host to
            # offline_hosts. Undo that now for hosts we never registered, as
            # apply() may stop before reaching this host's _add_host().
            if host not in self.inventory:
                self.offline_hosts_remove(host)
        return results

    def _use_host_check(self, host: str, check: HostCheckResult) -> str:
        """Return the address checked by _check_hosts(), or raise its error,
        the way _check_valid_addr() does: a timeout raises the health warning,
        a completed check-host clears it, even if a check failed."""
        try:
            with self.async_timeout_handler(host, f'cephadm check-host --expect-hostname {host}'):
                if check.error is not None:
                    raise check.error
        except ssh.HostConnectionError as e:
            raise OrchestratorError(str(e))
        if check.failed is not None:
            raise check.failed
        return check.addr

    def _resolve_host_addr(self, host: str, addr: str) -> str:
        """Resolve the address of a host to add, without connecting to it."""
        # make sure hostname is resolvable before trying to make a connection
        try:
            ip_addr = utils.resolve_ip(addr)
        except OrchestratorError as e:
            msg = str(e) + f'''
You may need to supply an address for {addr}

Please make sure that the host is reachable and accepts connections using the cephadm SSH key
To add the cephadm SSH key to the host:
> ceph cephadm get-pub-key > ~/ceph.pub
> ssh-copy-id -f -i ~/ceph.pub {self.ssh_user}@{addr}

To check that the host is reachable open a new shell with the --no-hosts flag:
> cephadm shell --no-hosts

Then run the following:
> ceph cephadm get-ssh-config > ssh_config
> ceph config-key get mgr/cephadm/ssh_identity_key > ~/cephadm_private_key
> chmod 0600 ~/cephadm_private_key
> ssh -F ssh_config -i ~/cephadm_private_key {self.ssh_user}@{addr}'''
            raise OrchestratorError(msg)

        if ipaddress.ip_address(ip_addr).is_loopback and host == addr:
            # if this is a re-add, use old address. otherwise error
            if host not in self.inventory or self.inventory.get_addr(host) == host:
                raise OrchestratorError(
                    (f'Cannot automatically resolve ip address of host {host}. Ip resolved to loopback address: {ip_addr}\n'
                     + f'Please explicitly provide the address (ceph orch host add {host} --addr <ip-addr>)'))
            self.log.debug(
                f'Received loopback address resolving ip for {host}: {ip_addr}. Falling back to previous address.')
            ip_addr = self.inventory.get_addr(host)
        return ip_addr

    def _check_host_mtu(self, hostname: str, addr: str) -> Optional[str]:
        """Advisory MTU check: DF ping from the active mgr host to the new host.

        Returns a warning string on mismatch or None on success/skip. Never
        raises, so an upgrade does not break clusters where ICMP is filtered
        or the path MTU differs.
        """
        ref_host = self.get_active_mgr().hostname
        if not ref_host or ref_host == hostname or ref_host not in self.inventory:
            return None
        try:
            with self.async_timeout_handler(ref_host, f'cephadm check-mtu --target-ip {addr}'):
                out, err, code = self.wait_async(CephadmServe(self)._run_cephadm(
                    ref_host, cephadmNoImage, 'check-mtu',
                    ['--target-ip', addr],
                    error_ok=True, no_fsid=True))
        except Exception as e:
            self.log.debug(f'MTU check from {ref_host} to {addr} not run: {e}')
            return None
        if code:
            err_str = '; '.join(err) if err else ''
            if 'MTU validation failed' in err_str:
                msg = (f'MTU check from {ref_host} to {hostname} ({addr}) failed, '
                       f'possible MTU mismatch: {err_str}')
                self.log.warning(msg)
                return msg
            # Any other failure (route lookup, SSH, missing ping, etc.) means
            # the probe didn't run — log at debug and skip.
            self.log.debug('MTU check from %s to %s not run: %s',
                           ref_host, addr, err_str or 'unknown error')
        return None

    def _maybe_check_host_mtu(self, spec: HostSpec, addr: str) -> Optional[str]:
        """Run _check_host_mtu() for a host being added, when it applies.

        Only when check_mtu_on_host_add is enabled, and only for new hosts
        and hosts re-added with a new address; routine re-applies are
        skipped to avoid two 3-packet pings per existing host. Returns the
        warning to report, or None.
        """
        if not self.check_mtu_on_host_add:
            return None
        if spec.hostname in self.inventory and self.inventory.get_addr(spec.hostname) == spec.addr:
            return None
        return self._check_host_mtu(spec.hostname, addr)

    def _get_cephadm_version_for_host_prep(self) -> Optional[str]:
        """Extract cephadm version from cluster version string."""
        try:
            if self.version:
                parts = self.version.split()
                if len(parts) > 2 and parts[0] == 'ceph' and parts[1] == 'version':
                    return parts[2]
        except Exception as e:
            self.log.debug(f'Could not determine cluster version: {e}')
        return None

    def _prepare_new_host_for_sudo_hardening(self, hostname: str, addr: str) -> None:
        """
        Prepare a new host for sudo hardening before adding to inventory.
        Raises OrchestratorError on failure.
        """
        if not self.ssh_pub:
            raise OrchestratorError('No SSH public key configured')
        if not self.ssh_user:
            raise OrchestratorError('No SSH user configured')

        self.log.info('Preparing new host %s for sudo hardening with root', hostname)

        # Build arguments
        ceph_version = self._get_cephadm_version_for_host_prep()
        if ceph_version:
            self.log.debug('Will install cephadm version %s on %s', ceph_version, hostname)
        cephadm_args = ['--ssh-user', self.ssh_user, '--ssh-pub-key', self.ssh_pub]
        if ceph_version:
            cephadm_args.extend(['--cephadm-version', ceph_version])

        # Execute preparation
        _, success, error_msg = self._prepare_host_for_sudo_hardening(
            hostname, cephadm_args, addr
        )
        if not success:
            raise OrchestratorError(
                f'Failed to prepare host {hostname} for sudo hardening: {error_msg}'
            )
        self.log.info('Successfully prepared host %s for sudo hardening', hostname)

    def _close_unmanaged_host_con(self, host: str) -> None:
        """Close the SSH connection to a host that is not in the inventory
        (a host that failed to be added, or a host only checked or prepared),
        instead of keeping it open until the mgr restarts."""
        if host not in self.inventory:
            self.ssh.reset_con(host)

    def _add_host(self, spec: HostSpec, precheck: Optional[HostCheckResult] = None) -> str:
        """
        Add a host to be managed by the orchestrator.

        :param spec: host spec
        :param precheck: result of the host check, when it was already run
            by _check_hosts()
        """
        try:
            return self._do_add_host(spec, precheck)
        except Exception:
            # Whatever failed, if the host was not added, close the SSH
            # connection opened to check it: nothing else will use it.
            self._close_unmanaged_host_con(spec.hostname)
            raise

    def _do_add_host(self, spec: HostSpec, precheck: Optional[HostCheckResult] = None) -> str:
        HostSpec.validate(spec)
        # Drop the cached SSH connection when re-adding a host with a new
        # address. Otherwise check-host may reuse the old connection and
        # validate the wrong machine. _check_hosts() leaves such hosts out,
        # so they are always checked here.
        addr_changed = spec.hostname in self.inventory and self.inventory.get_addr(spec.hostname) != spec.addr
        if addr_changed:
            self.ssh.reset_con(spec.hostname)
        try:
            if precheck is None:
                ip_addr = self._check_valid_addr(spec.hostname, spec.addr)
            else:
                ip_addr = self._use_host_check(spec.hostname, precheck)
        except Exception:
            # Validation failed. Clear the connection we just created to the
            # wrong address so future operations use a fresh connection.
            if addr_changed:
                self.ssh.reset_con(spec.hostname)
            # The SSH failure in _check_valid_addr may have added the hostname
            # to offline_hosts. Only undo that for hosts we never registered.
            # An existing inventory host that just failed SSH should stay offline.
            if spec.hostname not in self.inventory:
                self.offline_hosts_remove(spec.hostname)
            raise
        if spec.addr == spec.hostname and ip_addr:
            spec.addr = ip_addr

        mtu_warning = self._maybe_check_host_mtu(spec, ip_addr or spec.addr)

        if spec.hostname in self.inventory and self.inventory.get_addr(spec.hostname) != spec.addr:
            self.cache.refresh_all_host_info(spec.hostname)

        if spec.oob:
            if not spec.oob.get('addr'):
                spec.oob['addr'] = self.oob_default_addr
            if not spec.oob.get('port'):
                spec.oob['port'] = '443'
            host_oob_info = dict()
            host_oob_info['addr'] = spec.oob['addr']
            host_oob_info['port'] = spec.oob['port']
            host_oob_info['username'] = spec.oob['username']
            host_oob_info['password'] = spec.oob['password']
            self.node_proxy_cache.update_oob(spec.hostname, host_oob_info)

        # prime crush map?
        if spec.location:
            self.check_mon_command({
                'prefix': 'osd crush add-bucket',
                'name': spec.hostname,
                'type': 'host',
                'args': [f'{k}={v}' for k, v in spec.location.items()],
            })

        if spec.hostname not in self.inventory:
            self.cache.prime_empty_host(spec.hostname)
        self.inventory.add_host(spec)
        self.cache.registry_login_queue.add(spec.hostname)
        self.offline_hosts_remove(spec.hostname)
        if spec.status == 'maintenance':
            self.update_maintenance_healthcheck()
        self.event.set()  # refresh stray health check
        self.log.info('Added host %s' % spec.hostname)

        if self.sudo_hardening and self.ssh_user and self.ssh_user != 'root':
            try:
                self._prepare_new_host_for_sudo_hardening(spec.hostname, spec.addr)
            except Exception as e:
                self.log.exception('Sudo hardening preparation failed for %s: %s', spec.hostname, e)
                raise OrchestratorError(
                    f'Failed to prepare host {spec.hostname} for sudo hardening. '
                    f'Host was not added to the cluster. Error: {e}'
                )
        res = "Added host '{}' with addr '{}'".format(spec.hostname, spec.addr)
        if mtu_warning:
            res += f'\nWARNING: {mtu_warning}'
        return res

    @handle_orch_error
    def add_host(self, spec: HostSpec) -> str:
        return self._add_host(spec)

    @handle_orch_error
    def hardware_light(self, light_type: str, action: str, hostname: str, device: Optional[str] = None) -> Dict[str, Any]:
        try:
            result = self.node_proxy.led(light_type=light_type,
                                         action=action,
                                         hostname=hostname,
                                         device=device)
        except RuntimeError as e:
            self.log.error(e)
            raise OrchestratorValidationError(f'Make sure the node-proxy agent is deployed and running on {hostname}')
        except HTTPError as e:
            self.log.error(e)
            raise OrchestratorValidationError(f"http error while querying node-proxy API: {e}")
        return result

    @handle_orch_error
    def hardware_shutdown(self, hostname: str, force: Optional[bool] = False, yes_i_really_mean_it: bool = False) -> str:
        if not yes_i_really_mean_it:
            raise OrchestratorError("you must pass --yes-i-really-mean-it")

        try:
            self.node_proxy.shutdown(hostname, force)
        except RuntimeError as e:
            self.log.error(e)
            raise OrchestratorValidationError(f'Make sure the node-proxy agent is deployed and running on {hostname}')
        except HTTPError as e:
            self.log.error(e)
            raise OrchestratorValidationError(f"Can't shutdown node {hostname}: {e}")
        return f'Shutdown scheduled on {hostname}'

    @handle_orch_error
    def hardware_powercycle(self, hostname: str, yes_i_really_mean_it: bool = False) -> str:
        if not yes_i_really_mean_it:
            raise OrchestratorError("you must pass --yes-i-really-mean-it")

        try:
            self.node_proxy.powercycle(hostname)
        except RuntimeError as e:
            self.log.error(e)
            raise OrchestratorValidationError(f'Make sure the node-proxy agent is deployed and running on {hostname}')
        except HTTPError as e:
            self.log.error(e)
            raise OrchestratorValidationError(f"Can't perform powercycle on node {hostname}: {e}")
        return f'Powercycle scheduled on {hostname}'

    @handle_orch_error
    def node_proxy_list_hosts(self) -> List[str]:
        # Returns hosts with a complete node-proxy report; no blobs loaded.
        return self.node_proxy_cache.list_hosts()

    @handle_orch_error
    def node_proxy_fullreport(self, hostname: Optional[str] = None) -> Dict[str, Any]:
        return self.node_proxy_cache.fullreport(hostname=hostname)

    @handle_orch_error
    def node_proxy_summary(self, hostname: Optional[str] = None) -> Dict[str, Any]:
        return self.node_proxy_cache.summary(hostname=hostname)

    @handle_orch_error
    def node_proxy_firmware(self, hostname: Optional[str] = None) -> Dict[str, Any]:
        return self.node_proxy_cache.firmware(hostname=hostname)

    @handle_orch_error
    def node_proxy_firmwares(self, hostname: Optional[str] = None) -> Dict[str, Any]:
        return self.node_proxy_cache.firmware(hostname=hostname)

    @handle_orch_error
    def node_proxy_criticals(self, hostname: Optional[str] = None) -> Dict[str, Any]:
        return self.node_proxy_cache.criticals(hostname=hostname)

    @handle_orch_error
    def node_proxy_common(self, category: str, hostname: Optional[str] = None) -> Dict[str, Any]:
        return self.node_proxy_cache.common(category, hostname=hostname)

    @handle_orch_error
    def remove_host(self, host: str, force: bool = False, offline: bool = False, rm_crush_entry: bool = False) -> str:
        """
        Remove a host from orchestrator management.

        :param host: host name
        :param force: bypass running daemons check
        :param offline: remove offline host
        """
        original_host = host
        host = normalize_hostname(host)

        # check if host is offline
        host_offline = host in self.offline_hosts

        if host_offline and not offline:
            raise OrchestratorValidationError(
                "{} is offline, please use --offline and --force to remove this host. This can potentially cause data loss".format(host))

        if not host_offline and offline:
            raise OrchestratorValidationError(
                "{} is online, please remove host without --offline.".format(host))

        if offline and not force:
            raise OrchestratorValidationError("Removing an offline host requires --force")

        # check if there are daemons on the host
        if not force:
            daemons = self.cache.get_daemons_by_host(host)
            if daemons:
                self.log.warning(f"Blocked {host} removal. Daemons running: {daemons}")

                daemons_table = ""
                daemons_table += "{:<20} {:<15}\n".format("type", "id")
                daemons_table += "{:<20} {:<15}\n".format("-" * 20, "-" * 15)
                for d in daemons:
                    daemons_table += "{:<20} {:<15}\n".format(d.daemon_type, d.daemon_id)

                raise OrchestratorValidationError("Not allowed to remove %s from cluster. "
                                                  "The following daemons are running in the host:"
                                                  "\n%s\nPlease run 'ceph orch host drain %s' to remove daemons from host" % (
                                                      host, daemons_table, host))

        # check, if there we're removing the last _admin host
        if not force:
            p = PlacementSpec(label=SpecialHostLabels.ADMIN)
            admin_hosts = p.filter_matching_hostspecs(self.inventory.all_specs())
            if len(admin_hosts) == 1 and admin_hosts[0] == host:
                raise OrchestratorValidationError(f"Host {host} is the last host with the '{SpecialHostLabels.ADMIN}'"
                                                  f" label. Please add the '{SpecialHostLabels.ADMIN}' label to a host"
                                                  " or add --force to this command")

        def run_cmd(cmd_args: dict) -> None:
            ret, out, err = self.mon_command(cmd_args)
            if ret != 0:
                self.log.debug(f"ran {cmd_args} with mon_command")
                self.log.error(
                    f"cmd: {cmd_args.get('prefix')} failed with: {err}. (errno:{ret})")
            self.log.debug(f"cmd: {cmd_args.get('prefix')} returns: {out}")

        if offline:
            daemons = self.cache.get_daemons_by_host(host)
            for d in daemons:
                self.log.info(f"removing: {d.name()}")

                if d.daemon_type != 'osd':
                    service_registry.get_service(daemon_type_to_service(str(d.daemon_type))).pre_remove(d)
                    service_registry.get_service(daemon_type_to_service(
                        str(d.daemon_type))).post_remove(d, is_failed_deploy=False)
                else:
                    cmd_args = {
                        'prefix': 'osd purge-actual',
                        'id': int(str(d.daemon_id)),
                        'yes_i_really_mean_it': True
                    }
                    run_cmd(cmd_args)

            cmd_args = {
                'prefix': 'osd crush rm',
                'name': original_host
            }
            run_cmd(cmd_args)

        if rm_crush_entry:
            try:
                self.check_mon_command({
                    'prefix': 'osd crush remove',
                    'name': original_host,
                })
            except MonCommandFailed as e:
                self.log.error(f'Couldn\'t remove host {host} from CRUSH map: {str(e)}')
                return (f'Cephadm failed removing host {host}\n'
                        f'Failed to remove host {host} from the CRUSH map: {str(e)}\n'
                        f'OSDs may still be present in the CRUSH bucket. '
                        f"Remove them with 'ceph orch osd rm' or "
                        f"'ceph orch host drain {host}' first.")

        self.inventory.rm_host(host)
        self.cache.rm_host(host)
        self.agent_cache.rm_agent(host)
        self.ssh.reset_con(host)
        # if host was in offline host list, we should remove it now.
        self.offline_hosts_remove(host)
        self.update_maintenance_healthcheck()
        self.event.set()  # refresh stray health check
        self.log.info('Removed host %s' % host)
        return "Removed {} host '{}'".format('offline' if offline else '', host)

    @handle_orch_error
    def update_host_addr(self, host: str, addr: str) -> str:
        host = normalize_hostname(host)
        # Drop the cached connection before validating so check-host
        # runs on the new address, not the old one.
        self.ssh.reset_con(host)
        self._check_valid_addr(host, addr)
        self.inventory.set_addr(host, addr)
        self.ssh.reset_con(host)
        self.event.set()  # refresh stray health check
        self.log.info('Set host %s addr to %s' % (host, addr))
        return "Updated host '{}' addr to '{}'".format(host, addr)

    @handle_orch_error
    def get_hosts(self):
        # type: () -> List[orchestrator.HostSpec]
        """
        Return a list of hosts managed by the orchestrator.

        Notes:
          - skip async: manager reads from cache.
        """
        return list(self.inventory.all_specs())

    @handle_orch_error
    def get_facts(self, hostname: Optional[str] = None) -> List[Dict[str, Any]]:
        """
        Return a list of hosts metadata(gather_facts) managed by the orchestrator.

        Notes:
          - skip async: manager reads from cache.
        """
        if hostname:
            return [self.cache.get_facts(hostname)]

        return [self.cache.get_facts(hostname) for hostname in self.cache.get_hosts()]

    @handle_orch_error
    def add_host_label(self, host: str, label: str) -> str:
        self.inventory.add_label(host, label)
        self.log.info('Added label %s to host %s' % (label, host))
        self._kick_serve_loop()
        return 'Added label %s to host %s' % (label, host)

    @handle_orch_error
    def remove_host_label(self, host: str, label: str, force: bool = False) -> str:
        host = normalize_hostname(host)
        # if we remove the _admin label from the only host that has it we could end up
        # removing the only instance of the config and keyring and cause issues
        if not force and label == SpecialHostLabels.ADMIN:
            p = PlacementSpec(label=SpecialHostLabels.ADMIN)
            admin_hosts = p.filter_matching_hostspecs(self.inventory.all_specs())
            if len(admin_hosts) == 1 and admin_hosts[0] == host:
                raise OrchestratorValidationError(f"Host {host} is the last host with the '{SpecialHostLabels.ADMIN}'"
                                                  f" label.\nRemoving the {SpecialHostLabels.ADMIN} label from this host could cause the removal"
                                                  " of the last cluster config/keyring managed by cephadm.\n"
                                                  f"It is recommended to add the {SpecialHostLabels.ADMIN} label to another host"
                                                  " before completing this operation.\nIf you're certain this is"
                                                  " what you want rerun this command with --force.")
        if self.inventory.has_label(host, label):
            self.inventory.rm_label(host, label)
            msg = f'Removed label {label} from host {host}'
        else:
            msg = f"Host {host} does not have label '{label}'. Please use 'ceph orch host ls' to list all the labels."
        self.log.info(msg)
        self._kick_serve_loop()
        return msg

    def _host_ok_to_stop(self, hostname: str, force: bool = False) -> Tuple[int, str]:
        self.log.debug("running host-ok-to-stop checks")
        daemons = self.cache.get_daemons()
        daemon_map: Dict[str, List[str]] = defaultdict(lambda: [])
        for dd in daemons:
            assert dd.hostname is not None
            assert dd.daemon_type is not None
            assert dd.daemon_id is not None
            if dd.hostname == hostname:
                daemon_map[dd.daemon_type].append(dd.daemon_id)

        notifications: List[str] = []
        error_notifications: List[str] = []
        initial_rc = 0
        for daemon_type, daemon_ids in daemon_map.items():
            r = service_registry.get_service(daemon_type_to_service(
                daemon_type)).ok_to_stop(daemon_ids, force=force)
            if r.retval:
                initial_rc = r.retval if initial_rc == 0 else initial_rc

                # collect error notifications so user can see every daemon causing host
                # to not be okay to stop
                error_notifications.append(r.stderr)
            if r.stdout:
                # if extra notifications to print for user, add them to notifications list
                notifications.append(r.stdout)

        if initial_rc:
            # at least one daemon is not okay to stop
            return initial_rc, '\n'.join(error_notifications)

        if notifications:
            return 0, (f'It is presumed safe to stop host {hostname}. '
                       + 'Note the following:\n\n' + '\n'.join(notifications))
        return 0, f'It is presumed safe to stop host {hostname}'

    @handle_orch_error
    def host_ok_to_stop(self, hostname: str) -> str:
        hostname = normalize_hostname(hostname)
        if hostname not in self.cache.get_hosts():
            raise OrchestratorError(f'Cannot find host "{hostname}"', errno=errno.EINVAL)

        rc, msg = self._host_ok_to_stop(hostname)
        if rc:
            raise OrchestratorError(msg, errno=rc)

        self.log.info(msg)
        return msg

    def _set_nvmeof_gateways_admin_state(self, hostname: str, enabled: bool) -> Tuple[List[str], Optional[str]]:
        """Enable or disable NVMe-oF gateways on a host via nvme-gw admin state commands.

        Returns a tuple of (gateway ids updated, error message if any command failed).
        """
        prefix = 'nvme-gw enable' if enabled else 'nvme-gw disable'
        nvmeof_daemons = self.cache.get_daemons_by_type('nvmeof', host=hostname)
        if not nvmeof_daemons:
            return [], None

        updated: List[str] = []
        errors: List[str] = []
        for dd in nvmeof_daemons:
            spec = cast(NvmeofServiceSpec, self.spec_store.all_specs.get(dd.service_name(), None))
            if not spec:
                self.log.warning(
                    f'No nvmeof spec for {dd.name()}: skipping {prefix} during maintenance on {hostname}')
                continue
            if not spec.pool or spec.group is None:
                self.log.warning(
                    f'nvmeof spec for {dd.service_name()} missing pool/group: '
                    f'skipping {prefix} during maintenance on {hostname}')
                continue

            gw_id = f'{utils.name_to_config_section("nvmeof")}.{dd.daemon_id}'
            cmd = {
                'prefix': prefix,
                'id': gw_id,
                'pool': spec.pool,
                'group': spec.group,
            }
            self.log.info(
                f'maintenance on {hostname}: {prefix} gateway {gw_id} ({spec.pool}/{spec.group})')
            rc, _out, err = self.mon_command(cmd)
            if rc:
                errors.append(f'{gw_id}: rc={rc} {err}')
            else:
                updated.append(gw_id)

        if errors:
            return updated, '; '.join(errors)
        return updated, None

    def update_maintenance_healthcheck(self) -> None:
        """Raise/update or clear the maintenance health check as needed"""

        in_maintenance = self.inventory.get_host_with_state("maintenance")
        if not in_maintenance:
            self.remove_health_warning('HOST_IN_MAINTENANCE')
        else:
            s = "host is" if len(in_maintenance) == 1 else "hosts are"
            self.set_health_warning("HOST_IN_MAINTENANCE", f"{len(in_maintenance)} {s} in maintenance mode", 1, [
                                    f"{h} is in maintenance" for h in in_maintenance])

    def _get_host_osd_ids(self, hostname: str) -> List[int]:
        """Return the ids of the OSDs cephadm runs on the given host. These
        are the OSDs that 'cephadm host-maintenance enter' stops."""
        return sorted(
            int(dd.daemon_id)
            for dd in self.cache.get_daemons_by_type('osd', host=hostname)
            if dd.daemon_id and dd.daemon_id.isdigit()
        )

    def _get_noout_osd_ids(self, osd_ids: List[int]) -> Set[int]:
        """Return the OSDs that have the noout flag set on themselves
        already, e.g. by an administrator. Maintenance leaves these alone."""
        osd_map = self.get('osd_map')
        if not isinstance(osd_map, dict):
            return set()
        return {
            o['osd'] for o in osd_map.get('osds', [])
            if o.get('osd') in osd_ids and 'noout' in o.get('state', [])
        }

    def _maintenance_noout(self, action: str, targets: List[str]) -> Tuple[int, str]:
        if not targets:
            return 0, ''
        rc, _, err = self.mon_command({
            'prefix': f'osd {action}-group', 'flags': 'noout',
            'who': targets, 'format': 'json',
        })
        return rc, err

    @contextmanager
    def _maintenance_noout_before_stop(self, hostname: str, host_daemons: Set[str],
                                       force: bool) -> Iterator[None]:
        """Roll back our noout flags if preparation fails before the stop attempt."""
        host = self.inventory._inventory[hostname]
        if 'osd' in host_daemons:
            osds = self._get_host_osd_ids(hostname)
            pending = host.get('maintenance_noout', [])
            # Retain our flags from interrupted attempts and skip administrator flags.
            flagged = self._get_noout_osd_ids(osds) - set(pending)
            if flagged:
                self.log.info(f"{hostname}: noout already set on {sorted(flagged)}, leaving it alone")
            owned = sorted(set(pending) | (set(osds) - flagged))
            host['maintenance_noout'] = owned
            self.inventory.save()  # Record ownership before a possible mgr failover.
            rc, err = self._maintenance_noout('set', [f'osd.{i}' for i in owned])
            if rc:
                if pending:
                    host['maintenance_noout'] = pending
                else:
                    del host['maintenance_noout']
                self.inventory.save()
                msg = f"Unable to set the osds on {hostname} to noout (rc={rc}): {err}"
                if not force:
                    raise OrchestratorError(msg, errno=errno.EIO)
                self.log.warning(msg)

        try:
            yield
        except Exception:
            if 'maintenance_noout' in host:
                targets = [f'osd.{i}' for i in host['maintenance_noout']]
                rc, err = self._maintenance_noout('unset', targets)
                if rc:
                    self.log.warning(f"Unable to roll back noout for {hostname}: {err}")
                else:
                    del host['maintenance_noout']
                    self.inventory.save()
            raise

    @handle_orch_error
    @host_exists()
    def enter_host_maintenance(self, hostname: str, force: bool = False, yes_i_really_mean_it: bool = False) -> str:
        """ Attempt to place a cluster host in maintenance

        Placing a host into maintenance disables the cluster's ceph target in systemd
        and stops all ceph daemons. NVMe-oF gateways on the host are administratively
        disabled before daemons are stopped. If the host is an osd host we apply the
        noout flag to its OSDs to prevent data movement during a host maintenance
        window.

        :param hostname: (str) name of the host (must match an inventory hostname)

        :raises OrchestratorError: Hostname is invalid, host is already in maintenance
        """

        if yes_i_really_mean_it and not force:
            raise OrchestratorError("force must be passed with --yes-i-really-mean-it", errno=errno.EINVAL)

        if len(self.cache.get_hosts()) == 1 and not yes_i_really_mean_it:
            raise OrchestratorError("Maintenance feature is not supported on single node clusters", errno=errno.ENOTSUP)

        # if upgrade is active, deny
        if self.upgrade.upgrade_state and not yes_i_really_mean_it:
            raise OrchestratorError(f"Unabe to place {hostname} in maintenance with upgrade active/paused", errno=errno.EAGAIN)

        tgt_host = self.inventory._inventory[hostname]
        if tgt_host.get("status", "").lower() == "maintenance":
            raise OrchestratorError(f"Host {hostname} is already in maintenance", errno=errno.EALREADY)

        # make sure an OSD deployed just now is known, so that it gets the
        # noout flag as well
        refresh_err = CephadmServe(self)._refresh_host_daemons(hostname)
        if refresh_err:
            if not yes_i_really_mean_it:
                raise OrchestratorError(
                    f"Unable to refresh the daemons on {hostname}, so the OSDs to protect "
                    f"with noout cannot be determined: {refresh_err}\n"
                    "Note: this can be bypassed with --force --yes-i-really-mean-it",
                    errno=errno.EIO)
            self.log.warning(
                f"maintenance mode request for {hostname} failed to refresh the daemons "
                f"on the host, using the cached ones: {refresh_err}")

        host_daemons = self.cache.get_daemon_types(hostname)
        self.log.debug("daemons on host {}".format(','.join(host_daemons)))
        stop_error: Optional[str] = None
        if host_daemons:
            # daemons on this host, so check the daemons can be stopped
            # and if so, place the host into maintenance by disabling the target
            rc, msg = self._host_ok_to_stop(hostname, force)
            if rc and not yes_i_really_mean_it:
                raise OrchestratorError(
                    msg + '\nNote: Warnings can be bypassed with the --force flag', errno=rc)

            with self._maintenance_noout_before_stop(hostname, host_daemons, yes_i_really_mean_it):
                if 'nvmeof' in host_daemons:
                    _, nvmeof_err = self._set_nvmeof_gateways_admin_state(hostname, enabled=False)
                    if nvmeof_err:
                        msg = f"Unable to disable NVMe-oF gateways on {hostname}: {nvmeof_err}"
                        if not yes_i_really_mean_it:
                            raise OrchestratorError(msg, errno=errno.EIO)
                        self.log.warning(msg)

            try:
                with self.async_timeout_handler(hostname, 'cephadm host-maintenance enter'):
                    _out, _err, _code = self.wait_async(
                        CephadmServe(self)._run_cephadm(
                            hostname, cephadmNoImage, "host-maintenance",
                            ["enter"],
                            error_ok=True))
                returned_msg = _err[0].split('\n')[-1]
                if returned_msg.startswith(('failed', 'ERROR')) and not yes_i_really_mean_it:
                    stop_error = returned_msg
            except Exception as e:
                stop_error = str(e)

        # A failed stop may already have stopped some daemons. In either case
        # record maintenance so that exit can restart them and release noout.
        tgt_host.setdefault('maintenance_noout', [])
        tgt_host['status'] = 'maintenance'
        self.inventory.save()
        self.update_maintenance_healthcheck()
        if stop_error is not None:
            raise OrchestratorError(
                f"Failed to place {hostname} into maintenance for cluster {self._cluster_fsid}: "
                f"{stop_error}\nThe host is in maintenance because some daemons may have stopped. "
                f"Run 'ceph orch host maintenance exit {hostname}' to bring it back.",
                errno=errno.EPERM)
        return f'Daemons for Ceph cluster {self._cluster_fsid} stopped on host {hostname}. Host {hostname} moved to maintenance mode'

    @handle_orch_error
    @host_exists()
    def exit_host_maintenance(self, hostname: str, force: bool = False, offline: bool = False) -> str:
        """Exit maintenance mode and return a host to an operational state

        Returning from maintenance will enable the clusters systemd target and
        start it, re-enable any NVMe-oF gateways on the host, and remove the
        noout flags that entering maintenance has set on the host's OSDs

        :param hostname: (str) host name
        :param force: (bool) force removal of the host from maintenance mode
        :param offline: (bool) to remove hosts that are offline from maintenance mode

        :raises OrchestratorError: Unable to return from maintenance, or unset the
                                   noout flag
        """
        tgt_host = self.inventory._inventory[hostname]
        if tgt_host['status'] != "maintenance":
            raise OrchestratorError(f"Host {hostname} is not in maintenance mode", errno=errno.EINVAL)

        # Given we do not regularly check maintenance mode hosts for being offline,
        # we have no idea at this point whether the host is online or not.
        # Keep in mind this goes both ways, as users could have run
        # "ceph cephadm check-host <hostname>" when the host was in maintenance
        # mode and offline and the host could have since come online. This following
        # "cephadm check-host" command is being run purely so we know if the host
        # is online or offline, as those should be handled differently
        try:
            with self.async_timeout_handler(hostname, 'cephadm check-host'):
                outs, errs, _code = self.wait_async(
                    CephadmServe(self)._run_cephadm(
                        hostname, cephadmNoImage,
                        'check-host', [], error_ok=False
                    )
                )
        except OrchestratorError:
            pass

        host_offline = hostname in self.offline_hosts

        if host_offline and not offline:
            raise OrchestratorValidationError(
                f'{hostname} is offline, please use --offline and --force to take this host out of maintenance mode', errno=errno.ENOTSUP)

        if not host_offline and offline:
            raise OrchestratorValidationError(
                f'{hostname} is online, please take host out of maintenance mode without --offline.', errno=errno.EAGAIN)

        if offline and not force:
            raise OrchestratorValidationError("Taking an offline host out of maintenance mode requires --force", errno=errno.EAGAIN)

        targets = [f'osd.{i}' for i in tgt_host.get('maintenance_noout', [])]
        if 'maintenance_noout' not in tgt_host and 'osd' in self.cache.get_daemon_types(hostname):
            # Older releases protected the bucket named after the short hostname.
            targets = [hostname.split('.')[0]]
        noout_left_reason = "The host is offline" if host_offline else ""

        # no point trying these parts if we know the host is offline
        if not host_offline:
            with self.async_timeout_handler(hostname, 'cephadm host-maintenance exit'):
                outs, errs, _code = self.wait_async(
                    CephadmServe(self)._run_cephadm(hostname, cephadmNoImage,
                                                    'host-maintenance', ['exit'], error_ok=True))
            returned_msg = errs[0].split('\n')[-1]
            if (returned_msg.startswith('failed') or returned_msg.startswith('ERROR')):
                self.log.warning(
                    f"Failed to exit maintenance state for host {hostname}, cluster {self._cluster_fsid}")
                if not force:
                    raise OrchestratorError(
                        f"Failed to exit maintenance state for host {hostname}, cluster {self._cluster_fsid}", errno=errno.EPERM)

            rc, err = self._maintenance_noout('unset', targets)
            if rc:
                if not force:
                    raise OrchestratorError(
                        f"Unable to unset noout for the osds on {hostname} (rc={rc}): {err}",
                        errno=errno.EIO)
                noout_left_reason = f"Unsetting noout failed (rc={rc}: {err})"

            if 'nvmeof' in self.cache.get_daemon_types(hostname):
                _updated, nvmeof_err = self._set_nvmeof_gateways_admin_state(
                    hostname, enabled=True)
                if nvmeof_err:
                    self.log.warning(
                        f"exit maintenance request for {hostname} failed to enable "
                        f"some NVMe-oF gateways: {nvmeof_err}")
                    if not force:
                        raise OrchestratorError(
                            f"Unable to enable NVMe-oF gateways on {hostname}: {nvmeof_err}",
                            errno=errno.EIO)

        # update the host record status
        tgt_host['status'] = ""
        tgt_host.pop('maintenance_noout', None)
        self.inventory._inventory[hostname] = tgt_host
        self.inventory.save()
        # make sure we refresh state for this host now that it's out
        # of maintenance mode. Maintenance mode is a time where users
        # could have theoretically made a lot of changes to the host.
        self._invalidate_all_host_metadata_and_kick_serve(hostname)

        self.update_maintenance_healthcheck()

        msg = f"Ceph cluster {self._cluster_fsid} on {hostname} has exited maintenance mode"
        if targets and noout_left_reason:
            self.log.warning(f"{hostname}: {noout_left_reason}; leaving noout on {targets}")
            msg += (f"\n{noout_left_reason}, so noout was left set on {', '.join(targets)}. "
                    f"Unset it with 'ceph osd unset-group noout {' '.join(targets)}' "
                    "when appropriate.")
        return msg

    @handle_orch_error
    @host_exists()
    def rescan_host(self, hostname: str) -> str:
        """Use cephadm to issue a disk rescan on each HBA

        Some HBAs and external enclosures don't automatically register
        device insertion with the kernel, so for these scenarios we need
        to manually rescan

        :param hostname: (str) host name
        """
        self.log.info(f'disk rescan request sent to host "{hostname}"')
        with self.async_timeout_handler(hostname, 'cephadm disk-rescan'):
            _out, _err, _code = self.wait_async(
                CephadmServe(self)._run_cephadm(hostname, cephadmNoImage, "disk-rescan",
                                                [], no_fsid=True, error_ok=True))
        if not _err:
            raise OrchestratorError('Unexpected response from cephadm disk-rescan call')

        msg = _err[0].split('\n')[-1]
        log_msg = f'disk rescan: {msg}'
        if msg.upper().startswith('OK'):
            self.log.info(log_msg)
        else:
            self.log.warning(log_msg)

        return f'{msg}'

    def get_minimal_ceph_conf(self) -> str:
        _, config, _ = self.check_mon_command({
            "prefix": "config generate-minimal-conf",
        })
        extra = self.extra_ceph_conf().conf
        if extra:
            try:
                config = self._combine_confs(config, extra)
            except Exception as e:
                self.log.error(f'Failed to add extra ceph conf settings to minimal ceph conf: {e}')
        return config

    def _combine_confs(self, conf1: str, conf2: str) -> str:
        section_to_option: Dict[str, List[str]] = {}
        final_conf: str = ''
        for conf in [conf1, conf2]:
            if not conf:
                continue
            section = ''
            for line in conf.split('\n'):
                if line.strip().startswith('#') or not line.strip():
                    continue
                if line.strip().startswith('[') and line.strip().endswith(']'):
                    section = line.strip().replace('[', '').replace(']', '')
                    if section not in section_to_option:
                        section_to_option[section] = []
                else:
                    section_to_option[section].append(line.strip())

        first_section = True
        for section, options in section_to_option.items():
            if not first_section:
                final_conf += '\n'
            final_conf += f'[{section}]\n'
            for option in options:
                final_conf += f'{option}\n'
            first_section = False

        return final_conf

    def _invalidate_daemons_and_kick_serve(self, filter_host: Optional[str] = None) -> None:
        if filter_host:
            self.cache.invalidate_host_daemons(filter_host)
        else:
            for h in self.cache.get_hosts():
                # Also discover daemons deployed manually
                self.cache.invalidate_host_daemons(h)

        self._kick_serve_loop()

    def _invalidate_all_host_metadata_and_kick_serve(self, hostname: str) -> None:
        # invalidates all metadata for a given host and kicks serve loop
        self.cache.refresh_all_host_info(hostname)
        self._kick_serve_loop()

    @handle_orch_error
    def describe_service(self, service_type: Optional[str] = None, service_name: Optional[str] = None,
                         refresh: bool = False) -> List[orchestrator.ServiceDescription]:
        if refresh:
            self._invalidate_daemons_and_kick_serve()
            self.log.debug('Kicked serve() loop to refresh all services')

        sm: Dict[str, orchestrator.ServiceDescription] = {}

        # known services
        for nm, spec in self.spec_store.all_specs.items():
            if service_type is not None and service_type != spec.service_type:
                continue
            if service_name is not None and service_name != nm:
                continue

            if spec.service_type == 'osd':
                # osd counting is special
                size = 0
            elif spec.service_type == 'node-proxy':
                # we only deploy node-proxy daemons on hosts we have oob info for
                # Let's make the expected daemon count `orch ls` displays reflect that
                schedulable_hosts = self.cache.get_schedulable_hosts()
                oob_info_hosts = [h for h in schedulable_hosts if h.hostname in self.node_proxy_cache.oob.keys()]
                size = spec.placement.get_target_count(oob_info_hosts)
            else:
                size = spec.placement.get_target_count(self.cache.get_schedulable_hosts())

            deleted_ts = self.spec_store.spec_deleted.get(nm)
            svc_desc = orchestrator.ServiceDescription(
                spec=spec,
                size=size,
                running=0,
                events=self.events.get_for_service(spec.service_name()),
                created=self.spec_store.spec_created[nm],
                deleted=deleted_ts[0] if deleted_ts else None,
                virtual_ip=spec.get_virtual_ip(),
                ports=spec.get_port_start(),
            )

            if spec.service_type == 'rgw':
                try:
                    rgw_service = RgwService(self)
                    ports = rgw_service.get_active_ports(spec.service_name())
                    if ports:
                        svc_desc.ports = ports
                except Exception as e:
                    logger.warning(f"Failed to get the RGW ports for {spec.service_id}: {e}")

            if spec.service_type == 'ingress':
                # ingress has 2 daemons running per host
                # but only if it's the full ingress service, not for keepalive-only
                if not cast(IngressSpec, spec).keepalive_only:
                    svc_desc.size *= 2
            sm[nm] = svc_desc

        # factor daemons into status
        for h, dm in self.cache.get_daemons_with_volatile_status():
            for name, dd in dm.items():
                assert dd.hostname is not None, f'no hostname for {dd!r}'
                assert dd.daemon_type is not None, f'no daemon_type for {dd!r}'

                n: str = dd.service_name()

                if (
                    service_type
                    and service_type != daemon_type_to_service(dd.daemon_type)
                ):
                    continue
                if service_name and service_name != n:
                    continue

                if n not in sm:
                    # new unmanaged service
                    spec = ServiceSpec(
                        unmanaged=True,
                        service_type=daemon_type_to_service(dd.daemon_type),
                        service_id=dd.service_id(),
                    )
                    sm[n] = orchestrator.ServiceDescription(
                        last_refresh=dd.last_refresh,
                        container_image_id=dd.container_image_id,
                        container_image_name=dd.container_image_name,
                        spec=spec,
                        size=0,
                    )

                if dd.status == DaemonDescriptionStatus.running:
                    sm[n].running += 1
                if dd.daemon_type == 'osd':
                    # The osd count can't be determined by the Placement spec.
                    # Showing an actual/expected representation cannot be determined
                    # here. So we're setting running = size for now.
                    sm[n].size += 1
                if (
                    not sm[n].last_refresh
                    or not dd.last_refresh
                    or dd.last_refresh < sm[n].last_refresh  # type: ignore
                ):
                    sm[n].last_refresh = dd.last_refresh

        return list(sm.values())

    @handle_orch_error
    def list_daemons(self,
                     service_name: Optional[str] = None,
                     daemon_type: Optional[str] = None,
                     daemon_id: Optional[str] = None,
                     host: Optional[str] = None,
                     refresh: bool = False) -> List[orchestrator.DaemonDescription]:
        if refresh:
            self._invalidate_daemons_and_kick_serve(host)
            self.log.debug('Kicked serve() loop to refresh all daemons')

        result = []
        for h, dm in self.cache.get_daemons_with_volatile_status():
            if host and h != host:
                continue
            for name, dd in dm.items():
                if daemon_type is not None and daemon_type != dd.daemon_type:
                    continue
                if daemon_id is not None and daemon_id != dd.daemon_id:
                    continue
                if service_name is not None and service_name != dd.service_name():
                    continue
                if not dd.memory_request and dd.daemon_type in ['osd', 'mon']:
                    dd.memory_request = cast(Optional[int], self.get_foreign_ceph_option(
                        dd.name(),
                        f"{dd.daemon_type}_memory_target"
                    ))
                if dd.daemon_type == 'rgw':
                    # Report the ports the daemon really listens on, the same
                    # ones `ceph orch ls` shows for the service: besides the
                    # ports cephadm deployed, those given in
                    # rgw_frontend_extra_args. dd is a copy, so the cache is
                    # not altered.
                    rgw_ports = self.rgw_service.get_daemon_ports(dd.name())
                    if rgw_ports:
                        dd.ports = sorted(set(dd.ports or []) | rgw_ports)
                result.append(dd)
        return result

    def _unmanaged_noop_note(self, service_name: str) -> Optional[str]:
        """Warn when an orch action is scheduled but deferred by unmanaged.

        Returns a note only when a matching service spec exists with
        ``unmanaged=True``. That matches serve.py behavior: scheduled daemon
        actions and reconciliation are skipped for those specs.

        Intentionally returns None for daemons whose service name is not in
        the spec store (notably adopted OSDs under the bare ``osd`` service).
        Those are still acted on by explicit ``ceph orch daemon ...`` commands.
        """
        spec = self.spec_store.all_specs.get(service_name)
        if not spec or not spec.unmanaged:
            return None
        return (
            f'NOTE: {service_name} is unmanaged. The operation will take effect'
            f' only when the service becomes managed'
            f' (e.g. `ceph orch set-managed {service_name}`).'
        )

    def _maintenance_noop_note(self, hostname: str) -> str:
        """Note appended when an operation is scheduled for a daemon on a host
        in maintenance mode. The operation is queued and only carried out
        once maintenance is exited."""
        return (f'NOTE: host {hostname} is in maintenance mode. The operation will'
                f' take effect only after `ceph orch host maintenance exit {hostname}`.')

    def _maintenance_noop_notes(self, hostnames: Iterable[str]) -> str:
        """Return a (possibly empty) string of newline-prefixed notes for the
        given hosts that are in maintenance mode."""
        in_maintenance = self.inventory.get_host_with_state('maintenance')
        return ''.join(f'\n{self._maintenance_noop_note(h)}'
                       for h in hostnames if h in in_maintenance)

    def perform_service_action(self, action: str, service_name: str) -> List[str]:
        dds: List[DaemonDescription] = self.cache.get_daemons_by_service(service_name)
        if not dds:
            raise OrchestratorError(f'No daemons exist under service name "{service_name}".'
                                    + ' View currently running services using "ceph orch ls"')
        self.log.info('%s service %s' % (action.capitalize(), service_name))
        in_maintenance = self.inventory.get_host_with_state('maintenance')
        results: List[str] = []
        for dd in dds:
            results.append(self._schedule_daemon_action(dd.name(), action))
            if dd.hostname in in_maintenance:
                results.append(self._maintenance_noop_note(cast(str, dd.hostname)))
        return results

    @handle_orch_error
    def service_action(self, action: str, service_name: str) -> List[str]:
        if service_name not in self.spec_store.all_specs.keys():
            raise OrchestratorError(f'Invalid service name "{service_name}".'
                                    + ' View currently running services using "ceph orch ls"')
        if action == 'stop' and service_name.split('.')[0].lower() in ['mgr', 'mon', 'osd']:
            return [f'Stopping entire {service_name} service is prohibited.']

        results = self.perform_service_action(action, service_name)
        note = self._unmanaged_noop_note(service_name)
        if note:
            results.append(note)
        return results

    def key_rotate(self, daemon_spec: CephadmDaemonDeploySpec) -> None:
        rc, out, err = self.mon_command({
            'prefix': 'auth rotate',
            'entity': daemon_spec.entity_name(),
            'format': 'json',
            'key_type': utils.ROTATION_CIPHER
        })
        if rc:
            raise OrchestratorError(
                f'Failed to rotate daemon key for {daemon_spec.entity_name()}.\n'
                f'Rc: {rc}\nOut: {out}\nErr: {err}'
            )

    def _rotate_daemon_key(self, daemon_spec: CephadmDaemonDeploySpec) -> str:
        self.log.info(f'Rotating authentication key for {daemon_spec.name()}')
        rc, out, err = self.mon_command({
            'prefix': 'auth get-or-create-pending',
            'entity': daemon_spec.entity_name(),
            'format': 'json',
        })
        j = json.loads(out)
        pending_key = j[0]['pending_key']

        # deploy a new keyring file
        if daemon_spec.daemon_type != 'osd':
            daemon_spec = service_registry.get_service(daemon_type_to_service(
                daemon_spec.daemon_type)).prepare_create(
                DaemonDeployContext(daemon_spec, self.spec_store.active_specs.get(daemon_spec.service_name)))
        with self.async_timeout_handler(daemon_spec.host, f'cephadm deploy ({daemon_spec.daemon_type} daemon)'):
            self.wait_async(CephadmServe(self)._create_daemon(daemon_spec, reconfig=True))

        # try to be clever, or fall back to restarting the daemon
        rc = -1
        if daemon_spec.daemon_type == 'osd':
            rc, out, err = self.tool_exec(
                args=['ceph', 'tell', daemon_spec.name(), 'rotate-stored-key', '-i', '-'],
                stdin=pending_key.encode()
            )
            if not rc:
                rc, out, err = self.tool_exec(
                    args=['ceph', 'tell', daemon_spec.name(), 'rotate-key', '-i', '-'],
                    stdin=pending_key.encode()
                )
        elif daemon_spec.daemon_type == 'mds':
            rc, out, err = self.tool_exec(
                args=['ceph', 'tell', daemon_spec.name(), 'rotate-key', '-i', '-'],
                stdin=pending_key.encode()
            )
        elif (
                daemon_spec.daemon_type == 'mgr'
                and daemon_spec.daemon_id == self.get_mgr_id()
        ):
            rc, out, err = self.tool_exec(
                args=['ceph', 'tell', daemon_spec.name(), 'rotate-key', '-i', '-'],
                stdin=pending_key.encode()
            )
        if rc:
            self._daemon_action(daemon_spec, 'restart')

        return f'Rotated key for {daemon_spec.name()}'

    def _mon_public_network_changed(self, daemon_spec: CephadmDaemonDeploySpec) -> bool:
        if daemon_spec.daemon_type != 'mon':
            return False

        rc_get, out_get, err_get = self.mon_command({
            'prefix': 'config get',
            'who': f'mon.{daemon_spec.daemon_id}',
            'key': 'public_network'
        })

        if rc_get:
            self.log.error(f'cmd: config get failed with: {err_get}, (errno:{rc_get})')
            return False

        rc_show, out_show, err_show = self.mon_command({
            'prefix': 'config show',
            'who': f'mon.{daemon_spec.daemon_id}',
            'key': 'public_network'
        })

        if rc_show:
            self.log.error(f'cmd: config show failed with: {err_show}, (errno:{rc_show})')
            return False

        if out_get == out_show:
            return False

        self.log.debug(f'mon.{daemon_spec.daemon_id} public network changed, redeploy instead of restart')
        return True

    def _daemon_action(self,
                       daemon_spec: CephadmDaemonDeploySpec,
                       action: str,
                       image: Optional[str] = None,
                       skip_restart_for_reconfig: bool = False,
                       send_signal_to_daemon: Optional[str] = None) -> str:
        self._daemon_action_set_image(action, image, daemon_spec.daemon_type,
                                      daemon_spec.daemon_id)

        if (action == 'redeploy' or action == 'restart') and self.daemon_is_self(daemon_spec.daemon_type,
                                                                                 daemon_spec.daemon_id):
            self.mgr_service.fail_over()
            return ''  # unreachable

        if action == 'rotate-key':
            raise OrchestratorError('rotate-key is not supported in this release')

        if action == 'redeploy' or action == 'reconfig' or (action == 'restart' and self._mon_public_network_changed(daemon_spec)):
            if action == 'restart':
                action = 'redeploy'  # to ensure proper behavior since we want redeploy
            if daemon_spec.daemon_type != 'osd':
                daemon_spec = service_registry.get_service(daemon_type_to_service(
                    daemon_spec.daemon_type)).prepare_create(
                    DaemonDeployContext(daemon_spec, self.spec_store.active_specs.get(daemon_spec.service_name)))
            else:
                # for OSDs, we still need to update config, just not carry out the full
                # prepare_create function
                daemon_spec.final_config, daemon_spec.deps = self.osd_service.generate_config(
                    DaemonDeployContext(daemon_spec, self.spec_store.active_specs.get(daemon_spec.service_name)))
            with self.async_timeout_handler(daemon_spec.host, f'cephadm deploy ({daemon_spec.daemon_type} daemon)'):
                return self.wait_async(
                    CephadmServe(self)._create_daemon(daemon_spec, reconfig=(action == 'reconfig'),
                                                      skip_restart_for_reconfig=skip_restart_for_reconfig,
                                                      send_signal_to_daemon=send_signal_to_daemon))

        actions = {
            'start': ['reset-failed', 'start'],
            'stop': ['stop'],
            'restart': ['reset-failed', 'restart'],
        }
        name = daemon_spec.name()
        for a in actions[action]:
            try:
                with self.async_timeout_handler(daemon_spec.host, f'cephadm unit --name {name}'):
                    out, err, code = self.wait_async(CephadmServe(self)._run_cephadm(
                        daemon_spec.host, name, 'unit',
                        ['--name', name, a]))
            except Exception as exp:
                if a == 'reset-failed' and daemon_spec.daemon_type in ['nfs'] and 'not loaded' in str(exp):
                    # Don't log exception if reset-failed fails because the unit is not loaded
                    pass
                else:
                    self.log.exception(f'`{daemon_spec.host}: cephadm unit {name} {a}` failed')
        self.cache.invalidate_host_daemons(daemon_spec.host)
        msg = "{} {} from host '{}'".format(action, name, daemon_spec.host)
        self.events.for_daemon(name, 'INFO', msg)
        return msg

    def _daemon_action_set_image(self, action: str, image: Optional[str], daemon_type: str, daemon_id: str) -> None:
        if image is not None:
            if action != 'redeploy':
                raise OrchestratorError(
                    f'Cannot execute {action} with new image. `action` needs to be `redeploy`')
            if daemon_type not in CEPH_IMAGE_TYPES:
                raise OrchestratorError(
                    f'Cannot redeploy {daemon_type}.{daemon_id} with a new image: Supported '
                    f'types are: {", ".join(CEPH_IMAGE_TYPES)}')
            if not is_valid_container_image_ref(image):
                raise OrchestratorError(
                    f'Invalid container image {image!r} (not a valid container image reference)')

            self.check_mon_command({
                'prefix': 'config set',
                'name': 'container_image',
                'value': image,
                'who': utils.name_to_config_section(daemon_type + '.' + daemon_id),
            })

    @handle_orch_error
    def daemon_action(self, action: str, daemon_name: str, image: Optional[str] = None, force: bool = False) -> str:
        d = self.cache.get_daemon(daemon_name)
        assert d.daemon_type is not None
        assert d.daemon_id is not None
        assert d.hostname

        if (action == 'redeploy' or action == 'restart') and self.daemon_is_self(d.daemon_type, d.daemon_id) \
                and not self.mgr_service.mgr_map_has_standby():
            raise OrchestratorError(
                f'Unable to schedule redeploy for {daemon_name}: No standby MGRs')

        if action in ['restart', 'stop'] and not force:
            r = service_registry.get_service(daemon_type_to_service(
                d.daemon_type)).ok_to_stop([d.daemon_id], force=False)
            if r.retval:
                raise OrchestratorError(f'Unable to {action} daemon {d.name()}: {r.stderr} \nNote: Warnings can be bypassed with the --force flag')

        if action == 'rotate-key':
            # TODO: add this commented section back once this command is fixed
            # if d.daemon_type not in ['mgr', 'osd', 'mds',
            #                          'rgw', 'crash', 'nfs', 'rbd-mirror', 'iscsi']:
            #     raise OrchestratorError(
            #         f'key rotation not supported for {d.daemon_type}'
            #     )
            raise OrchestratorError(f'key rotation by orchestrator not supported in this release (for {d.name()})')

        # Track user-initiated stop/start actions
        if action == 'stop':
            d.update_user_stopped_status(True)
            self.cache.save_host(d.hostname)
        elif action in ['start', 'restart']:
            d.update_user_stopped_status(False)
            self.cache.save_host(d.hostname)

        self._daemon_action_set_image(action, image, d.daemon_type, d.daemon_id)

        self.log.info(f'Schedule {action} daemon {daemon_name}')
        msg = self._schedule_daemon_action(daemon_name, action, force=force)
        note = self._unmanaged_noop_note(d.service_name())
        if note:
            msg += f'\n{note}'
        msg += self._maintenance_noop_notes([d.hostname])
        return msg

    def daemon_is_self(self, daemon_type: str, daemon_id: str) -> bool:
        return daemon_type == 'mgr' and daemon_id == self.get_mgr_id()

    def get_active_mgr(self) -> DaemonDescription:
        return self.mgr_service.get_active_daemon(self.cache.get_daemons_by_type('mgr'))

    def get_active_mgr_digests(self) -> List[str]:
        digests = self.mgr_service.get_active_daemon(
            self.cache.get_daemons_by_type('mgr')).container_image_digests
        return digests if digests else []

    def _schedule_daemon_action(self, daemon_name: str, action: str, force: bool = False) -> str:
        dd = self.cache.get_daemon(daemon_name)
        assert dd.daemon_type is not None
        assert dd.daemon_id is not None
        assert dd.hostname is not None
        if (action == 'redeploy' or action == 'restart') and self.daemon_is_self(dd.daemon_type, dd.daemon_id) \
                and not self.mgr_service.mgr_map_has_standby():
            raise OrchestratorError(
                f'Unable to schedule redeploy for {daemon_name}: No standby MGRs')
        self.cache.schedule_daemon_action(dd.hostname, dd.name(), action, force=force)
        self.cache.save_host(dd.hostname)
        msg = "Scheduled to {} {} on host '{}'".format(action, daemon_name, dd.hostname)
        self._kick_serve_loop()
        return msg

    @handle_orch_error
    def remove_daemons(self,
                       names: List[str],
                       force_delete_data: bool = False) -> List[str]:
        """
        Remove specific daemon(s).

        :param names: daemon names to remove
        :param force: skip safety checks (PRECIOUS DATA warning)
        :param force_delete_data: if True, request that cephadm delete the
                                  daemon data instead of moving it under
                                  <fsid>/removed/.
        """
        args = []
        for host, dm in list(self.cache.daemons.items()):
            for name in names:
                if name in dm:
                    args.append((name, host, force_delete_data))
        if not args:
            raise OrchestratorError('Unable to find daemon(s) %s' % (names), errno=errno.EINVAL)
        self.log.info('Remove daemons %s' % ' '.join([a[0] for a in args]))
        return self._remove_daemons(args)

    @handle_orch_error
    def remove_service(
        self,
        service_name: str,
        force: bool = False,
        force_delete_data: bool = False
    ) -> str:
        """
        Remove a service.

        :param service_name: service to remove
        :param force: skip safety checks (e.g., leftover OSDs)
        :param force_delete_data: intent to delete backing daemon data instead
                                  of moving it under <fsid>/removed/.
                                  (actual effect depends on lower layers)
        """
        self.log.info(
            'Remove service %s (force=%s, force_delete_data=%s)' %
            (service_name, force, force_delete_data)
        )
        self._trigger_preview_refresh(service_name=service_name)
        if service_name in self.spec_store:
            if self.spec_store[service_name].spec.service_type == 'agent':
                self.agent_helpers.check_agent_service_remove()
            if self.spec_store[service_name].spec.service_type in ('mon', 'mgr'):
                return (
                    f'Unable to remove {service_name} service.\n'
                    f'Note, you might want to mark the {service_name} '
                    f'service as "unmanaged"'
                )
        else:
            return (
                f"Invalid service '{service_name}'. Use 'ceph orch ls' to "
                f"list available services.\n"
            )

        # Report list of affected OSDs?
        if not force and service_name.startswith('osd.'):
            osds_msg = {}
            for h, dm in self.cache.get_daemons_with_volatile_status():
                osds_to_remove = []
                for name, dd in dm.items():
                    if dd.daemon_type == 'osd' and dd.service_name() == service_name:
                        osds_to_remove.append(str(dd.daemon_id))
                if osds_to_remove:
                    osds_msg[h] = osds_to_remove
            if osds_msg:
                msg = ''
                for h, ls in osds_msg.items():
                    msg += f'\thost {h}: {" ".join([f"osd.{id}" for id in ls])}'
                raise OrchestratorError(
                    f'If {service_name} is removed then the following OSDs will remain, --force to proceed anyway\n{msg}')

        spec = self.spec_store[service_name].spec
        CephadmServe(self)._remove_service_config(spec)
        found = self.spec_store.rm(service_name, force_delete_data)
        if found and service_name.startswith('osd.'):
            self.spec_store.finally_rm(service_name)
        self._kick_serve_loop()
        return f'Removed service {service_name}'

    @handle_orch_error
    def get_inventory(self, host_filter: Optional[orchestrator.InventoryFilter] = None, refresh: bool = False) -> List[orchestrator.InventoryHost]:
        """
        Return the storage inventory of hosts matching the given filter.

        :param host_filter: host filter

        TODO:
          - add filtering by label
        """
        if refresh:
            if host_filter and host_filter.hosts:
                for h in host_filter.hosts:
                    self.log.debug(f'will refresh {h} devs')
                    self.cache.invalidate_host_devices(h)
                    self.cache.invalidate_host_networks(h)
            else:
                for h in self.cache.get_hosts():
                    self.log.debug(f'will refresh {h} devs')
                    self.cache.invalidate_host_devices(h)
                    self.cache.invalidate_host_networks(h)

            self.event.set()
            self.log.debug('Kicked serve() loop to refresh devices')

        result = []
        for host, dls in self.cache.devices.items():
            if host_filter and host_filter.hosts and host not in host_filter.hosts:
                continue
            result.append(orchestrator.InventoryHost(host,
                                                     inventory.Devices(dls)))
        return result

    @handle_orch_error
    def zap_device(self, host: str, path: str) -> str:
        """Zap a device on a managed host.

        Use ceph-volume zap to return a device to an unused/free state

        Args:
            host (str): hostname of the cluster host
            path (str): device path

        Raises:
            OrchestratorError: host is not a cluster host
            OrchestratorError: host is in maintenance and therefore unavailable
            OrchestratorError: device path not found on the host
            OrchestratorError: device is known to a different ceph cluster
            OrchestratorError: device holds active osd
            OrchestratorError: device cache hasn't been populated yet..

        Returns:
            str: output from the zap command
        """

        host = normalize_hostname(host)
        self.log.info('Zap device %s:%s' % (host, path))

        if host not in self.inventory:
            raise OrchestratorError(
                f"Host '{host}' is not a member of the cluster")

        host_info = self.inventory._inventory.get(host, {})
        if host_info.get('status', '').lower() == 'maintenance':
            raise OrchestratorError(
                f"Host '{host}' is in maintenance mode, which prevents any actions against it.")

        if host not in self.cache.devices:
            raise OrchestratorError(
                f"Host '{host} hasn't been scanned yet to determine it's inventory. Please try again later.")

        host_devices = self.cache.devices[host]
        path_found = False
        osd_id_list: List[str] = []

        for dev in host_devices:
            if dev.path == path:
                path_found = True
                break
        if not path_found:
            raise OrchestratorError(
                f"Device path '{path}' not found on host '{host}'")

        if osd_id_list:
            dev_name = os.path.basename(path)
            active_osds: List[str] = []
            for osd_id in osd_id_list:
                metadata = self.get_metadata('osd', str(osd_id))
                if metadata:
                    if metadata.get('hostname', '') == host and dev_name in metadata.get('devices', '').split(','):
                        active_osds.append("osd." + osd_id)
            if active_osds:
                raise OrchestratorError(
                    f"Unable to zap: device '{path}' on {host} has {len(active_osds)} active "
                    f"OSD{'s' if len(active_osds) > 1 else ''}"
                    f" ({', '.join(active_osds)}). Use 'ceph orch osd rm' first.")

        cv_args = build_ceph_volume_cmd(
            self.ceph_volume_log_level, ['lvm', 'zap', '--destroy', path])
        with self.async_timeout_handler(host, f'cephadm ceph-volume {" ".join(cv_args)}'):
            out, err, code = self.wait_async(CephadmServe(self)._run_cephadm(
                host, 'osd', 'ceph-volume', cv_args, error_ok=True))

        self.cache.invalidate_host_devices(host)
        self.cache.invalidate_host_networks(host)
        if code:
            raise OrchestratorError('Zap failed: %s' % '\n'.join(out + err))
        msg = f'zap successful for {path} on {host}'
        self.log.info(msg)

        return msg + '\n'

    @handle_orch_error
    def blink_device_light(self, ident_fault: str, on: bool, locs: List[orchestrator.DeviceLightLoc]) -> List[str]:
        """
        Blink a device light. Calling something like::

          lsmcli local-disk-ident-led-on --path $path

        If you must, you can customize this via::

          ceph config-key set mgr/cephadm/blink_device_light_cmd '<my jinja2 template>'
          ceph config-key set mgr/cephadm/<host>/blink_device_light_cmd '<my jinja2 template>'

        See templates/blink_device_light_cmd.j2
        """
        @forall_hosts
        def blink(host: str, dev: str, path: str) -> str:
            cmd_line = self.template.render('blink_device_light_cmd.j2',
                                            {
                                                'on': on,
                                                'ident_fault': ident_fault,
                                                'dev': dev,
                                                'path': path
                                            },
                                            host=host)
            cmd_args = shlex.split(cmd_line)

            with self.async_timeout_handler(host, f'cephadm shell -- {" ".join(cmd_args)}'):
                out, err, code = self.wait_async(CephadmServe(self)._run_cephadm(
                    host, 'osd', 'shell', ['--'] + cmd_args,
                    error_ok=True))
            if code:
                raise OrchestratorError(
                    'Unable to affect %s light for %s:%s. Command: %s' % (
                        ident_fault, host, dev, ' '.join(cmd_args)))
            self.log.info('Set %s light for %s:%s %s' % (
                ident_fault, host, dev, 'on' if on else 'off'))
            return "Set %s light for %s:%s %s" % (
                ident_fault, host, dev, 'on' if on else 'off')

        return blink(locs)

    def get_osd_uuid_map(self, only_up=False):
        # type: (bool) -> Dict[str, str]
        osd_map = self.get('osd_map')
        r = {}
        for o in osd_map['osds']:
            # when only_up, only include OSDs that are currently up, so we do not
            # treat a "just created" (still down) osd as "already present" for
            # deploy_osd_daemons_for_existing_osds().
            osd_id = o.get('osd')
            if osd_id is None:
                raise OrchestratorError("Could not retrieve osd_id from osd_map")
            if only_up:
                if o.get('up') == 1:
                    r[str(osd_id)] = o.get('uuid', '')
            else:
                r[str(osd_id)] = o.get('uuid', '')
        return r

    def get_osd_by_id(self, osd_id: int) -> Optional[Dict[str, Any]]:
        osd = [x for x in self.get('osd_map')['osds']
               if x['osd'] == osd_id]

        if len(osd) != 1:
            return None

        return osd[0]

    def _trigger_preview_refresh(self,
                                 specs: Optional[List[DriveGroupSpec]] = None,
                                 service_name: Optional[str] = None,
                                 ) -> None:
        # Only trigger a refresh when a spec has changed
        trigger_specs = []
        if specs:
            for spec in specs:
                preview_spec = self.spec_store.spec_preview.get(spec.service_name())
                # the to-be-preview spec != the actual spec, this means we need to
                # trigger a refresh, if the spec has been removed (==None) we need to
                # refresh as well.
                if not preview_spec or spec != preview_spec:
                    trigger_specs.append(spec)
        if service_name:
            trigger_specs = [cast(DriveGroupSpec, self.spec_store.spec_preview.get(service_name))]
        if not any(trigger_specs):
            return None

        refresh_hosts = self.osd_service.resolve_hosts_for_osdspecs(specs=trigger_specs)
        for host in refresh_hosts:
            self.log.info(f"Marking host: {host} for OSDSpec preview refresh.")
            self.cache.osdspec_previews_refresh_queue.append(host)

    @handle_orch_error
    def apply_drivegroups(self, specs: List[DriveGroupSpec]) -> List[str]:
        """
        Deprecated. Please use `apply()` instead.

        Keeping this around to be compatible to mgr/dashboard
        """
        return [self._apply(spec) for spec in specs]

    @staticmethod
    def device_selection_from_explicit_paths(sel: Optional[DeviceSelection]) -> Optional[DeviceSelection]:
        """
        Build a new DeviceSelection from explicit paths, preserving 'per path'
        crush_device_class. Used when persisting osd.default so all device roles
        are stored consistently (no shared references with the incoming spec).
        """
        if sel is None or not sel.paths:
            return None
        path_specs: List[Dict[str, Any]] = []
        for d in sel.paths:
            spec: Dict[str, Any] = {"path": d.path}
            if d.crush_device_class:
                spec["crush_device_class"] = d.crush_device_class
            path_specs.append(spec)
        return DeviceSelection(paths=path_specs)

    def create_osd_default_spec(self, drive_group: DriveGroupSpec) -> None:
        # Create the default osd and attach a valid spec to it.

        drive_group.unmanaged = False

        host_pattern_obj = drive_group.placement.host_pattern
        host = str(host_pattern_obj.pattern)
        data_devices = self.device_selection_from_explicit_paths(drive_group.data_devices)
        assert data_devices is not None
        device_list = [d.path for d in drive_group.data_devices.paths] if drive_group.data_devices else []

        osd_default_spec = DriveGroupSpec(
            service_id="default",
            placement=PlacementSpec(host_pattern=host),
            data_devices=data_devices,
            db_devices=self.device_selection_from_explicit_paths(drive_group.db_devices),
            wal_devices=self.device_selection_from_explicit_paths(drive_group.wal_devices),
            journal_devices=self.device_selection_from_explicit_paths(drive_group.journal_devices),
            unmanaged=False,
            method=drive_group.method,
            objectstore=drive_group.objectstore,
            osd_type=OSDType(drive_group.osd_type)
        )

        self.log.info(f"Creating OSDs with service ID: {drive_group.service_id} on {host}:{device_list}")
        self.spec_store.save(osd_default_spec)
        self.apply([osd_default_spec])

    @staticmethod
    def is_path_lists_only(drive_group: DriveGroupSpec) -> bool:
        """
        Return True if every non null data/db/wal/journal device selection is only
        non empty paths (no 'all').
        """

        def path_list_only(sel: Optional[DeviceSelection]) -> bool:
            if sel is None:
                return True
            if sel.all:
                return False
            return bool(sel.paths)

        dd = drive_group.data_devices
        if dd is None or dd.all or not dd.paths:
            return False
        for name in ('db_devices', 'wal_devices', 'journal_devices'):
            if not path_list_only(getattr(drive_group, name, None)):
                return False
        return True

    @staticmethod
    def validate_no_empty_device_paths(drive_group: DriveGroupSpec) -> str:
        """Reject empty device paths before cache checks (avoids silent ceph-volume failures)."""
        for selection in (
                drive_group.data_devices,
                drive_group.db_devices,
                drive_group.wal_devices,
                drive_group.journal_devices,
        ):
            if not selection or not selection.paths:
                continue
            for device in selection.paths:
                if device.path is None or not str(device.path).strip():
                    return "Error: Device path is empty."
        return ""

    def validate_device(self, host_name: str, drive_group: DriveGroupSpec) -> str:
        """
        Validates whether the specified device exists and is available for OSD creation.
        Returns:
            str: An error message if validation fails; an empty string if validation passes.
        """
        try:

            if not drive_group.data_devices or not drive_group.data_devices.paths:
                return "Error: No data devices specified."

            if self.cache.is_host_unreachable(host_name):
                return f"Host {host_name} is not reachable (it may be offline or in maintenance mode)."

            explicit_paths_only = self.is_path_lists_only(drive_group)

            path_fmt_err = self.validate_no_empty_device_paths(drive_group)
            if path_fmt_err:
                return path_fmt_err

            host_cache = self.cache.devices.get(host_name, [])
            if not host_cache:
                if explicit_paths_only:
                    return ""
                return (f"Error: No devices found for host {host_name}. "
                        "You can check known devices with 'ceph orch device ls'. "
                        "If no devices appear, wait for an automatic refresh.")

            devices_by_path = {dev.path: dev for dev in host_cache}
            available_count = sum(1 for dev in host_cache if dev.available)
            self.log.debug(f"Host {host_name} has {available_count} available devices.")

            for selection in (
                drive_group.data_devices,
                drive_group.db_devices,
                drive_group.wal_devices,
                drive_group.journal_devices,
            ):
                if not selection or not selection.paths:
                    continue

                for device in selection.paths:
                    matching_device = devices_by_path.get(device.path)
                    if matching_device is None:
                        if not explicit_paths_only:
                            return f"Error: Device {device.path} is not found on host {host_name}"
                        continue

                    if not matching_device.available:
                        return (
                            f"Error: Device {device.path} is present but unavailable for OSD creation. "
                            f"Reason: {', '.join(matching_device.rejected_reasons) if matching_device.rejected_reasons else 'Unknown'}")

            return ""
        except AttributeError as e:
            return f"Error- Attribute issue: {e}"

    @handle_orch_error
    def create_osds(self, drive_group: DriveGroupSpec, skip_validation: bool = False) -> str:
        self.osd_service.validate_encryption(drive_group)
        hosts: List[HostSpec] = self.inventory.all_specs()
        filtered_hosts: List[str] = drive_group.placement.filter_matching_hostspecs(hosts)
        if not filtered_hosts:
            return "Invalid 'host:device' spec: host not found in cluster. Please check 'ceph orch host ls' for available hosts"

        if not drive_group.service_id:
            drive_group.service_id = "default"

        host_name = filtered_hosts[0]
        if not skip_validation:
            err_msg = self.validate_device(host_name, drive_group)
            if err_msg:
                return err_msg

        # Only save/apply osd.default after validation passes. Otherwise the serve loop
        # would still apply the spec and create an OSD while the CLI returns an error.
        # Spec store keys are full service names (example: "osd.default"), not service_id alone.
        if drive_group.service_name() not in self.spec_store.all_specs:
            self.log.info("osd.default does not exist. Creating it now.")
            self.create_osd_default_spec(drive_group)
        else:
            self.log.info(
                "Service osd.default is already registered; continuing with this "
                "daemon add (one-shot ceph-volume apply, not a full spec re-apply).")

        # 'ceph orch daemon add osd' must always run ceph-volume for this request.
        # osdspec_needs_apply() only compares timestamps and would skip when inventory did not change.
        return self.osd_service.create_from_spec(drive_group, force_apply=True)

    def _preview_osdspecs(self,
                          osdspecs: Optional[List[DriveGroupSpec]] = None
                          ) -> dict:
        if not osdspecs:
            return {'n/a': [{'error': True,
                             'message': 'No OSDSpec or matching hosts found.'}]}
        matching_hosts = self.osd_service.resolve_hosts_for_osdspecs(specs=osdspecs)
        if not matching_hosts:
            return {'n/a': [{'error': True,
                             'message': 'No OSDSpec or matching hosts found.'}]}
        # Is any host still loading previews or still in the queue to be previewed
        pending_hosts = {h for h in self.cache.loading_osdspec_preview if h in matching_hosts}
        if pending_hosts or any(item in self.cache.osdspec_previews_refresh_queue for item in matching_hosts):
            # Report 'pending' when any of the matching hosts is still loading previews (flag is True)
            return {'n/a': [{'error': True,
                             'message': 'Preview data is being generated.. '
                                        'Please re-run this command in a bit.'}]}
        # drop all keys that are not in search_hosts and only select reports that match the requested osdspecs
        previews_for_specs = {}
        for host, raw_reports in self.cache.osdspec_previews.items():
            if host not in matching_hosts:
                continue
            osd_reports = []
            for osd_report in raw_reports:
                if osd_report.get('osdspec') in [x.service_id for x in osdspecs]:
                    osd_reports.append(osd_report)
            previews_for_specs.update({host: osd_reports})
        return previews_for_specs

    @forall_hosts
    def _remove_daemons(self, name: str, host: str, force_delete_data: bool = False) -> str:
        # pass force_delete_data by keyword: third positional arg is no_post_remove
        return CephadmServe(self)._remove_daemon(
            name, host, force_delete_data=force_delete_data)

    def _check_pool_exists(self, pool: str, service_name: str) -> None:
        logger.info(f'Checking pool "{pool}" exists for service {service_name}')
        if not self.rados.pool_exists(pool):
            raise OrchestratorError(f'Cannot find pool "{pool}" for '
                                    f'service {service_name}')

    def _check_pool_supports_omap(self, pool: str, service_name: str) -> None:
        osd_map = self.get('osd_map')
        pools = osd_map.get('pools', []) if isinstance(osd_map, dict) else []
        pool_info = None
        for p in pools:
            if p.get('pool_name') == pool:
                pool_info = p
                break
        if pool_info is None:
            raise OrchestratorError(
                f'Pool "{pool}" was not found in the OSD map. '
                f'Cannot verify OMAP support for service "{service_name}".'
            )
        if pool_info.get('type') == CEPH_POOL_TYPE_REPLICATED:
            return
        flags_names = pool_info.get('flags_names', '')
        flags_set = set(f.strip() for f in flags_names.split(',') if f.strip())
        if 'supports_omap' in flags_set:
            return
        raise OrchestratorError(
            f'Pool "{pool}" does not support OMAP. '
            f'Service "{service_name}" requires a pool with OMAP support '
            f'because it uses OMAP objects for gateway state. '
            f'Use a replicated pool, or enable OMAP support on the '
            f'erasure-coded pool with '
            f'"ceph osd pool set {pool} allow_ec_optimizations true" '
            f'(requires all OSDs to be running Umbrella or later; '
            f'Crimson-backed EC pools do not support OMAP).'
        )

    def _add_daemon(self,
                    daemon_type: str,
                    spec: ServiceSpec) -> List[str]:
        """
        Add (and place) a daemon. Require explicit host placement.  Do not
        schedule, and do not apply the related scheduling limitations.
        """
        if spec.service_name() not in self.spec_store:
            raise OrchestratorError('Unable to add a Daemon without Service.\n'
                                    'Please use `ceph orch apply ...` to create a Service.\n'
                                    'Note, you might want to create the service with "unmanaged=true"')

        self.log.debug('_add_daemon %s spec %s' % (daemon_type, spec.placement))
        if not spec.placement.hosts:
            raise OrchestratorError('must specify host(s) to deploy on')
        count = spec.placement.count or len(spec.placement.hosts)
        daemons = self.cache.get_daemons_by_service(spec.service_name())
        return self._create_daemons(daemon_type, spec, daemons,
                                    spec.placement.hosts, count)

    def _create_daemons(self,
                        daemon_type: str,
                        spec: ServiceSpec,
                        daemons: List[DaemonDescription],
                        hosts: List[HostPlacementSpec],
                        count: int) -> List[str]:
        if count > len(hosts):
            raise OrchestratorError('too few hosts: want %d, have %s' % (
                count, hosts))

        did_config = False
        service_type = daemon_type_to_service(daemon_type)

        args = []  # type: List[CephadmDaemonDeploySpec]
        for host, network, name in hosts:
            daemon_id = self.get_unique_name(daemon_type, host, daemons,
                                             prefix=spec.service_id,
                                             forcename=name)

            if not did_config:
                service_registry.get_service(service_type).config(spec)
                did_config = True

            daemon_spec = service_registry.get_service(service_type).make_daemon_spec(
                host, daemon_id, network, spec,
                # NOTE: this does not consider port conflicts!
                ports=spec.get_port_start())
            self.log.debug('Placing %s.%s on host %s' % (
                daemon_type, daemon_id, host))
            args.append(daemon_spec)

            # add to daemon list so next name(s) will also be unique
            sd = orchestrator.DaemonDescription(
                hostname=host,
                daemon_type=daemon_type,
                daemon_id=daemon_id,
            )
            daemons.append(sd)

        # Config generation historically uses the persisted service definition.
        # The spec passed to daemon-add may contain only placement information, so
        # keep using it for daemon placement/construction but pass the stored spec
        # to prepare_create() for config and dependency generation.
        service_spec = self.spec_store[spec.service_name()].spec

        @forall_hosts
        def create_func_map(daemon_spec: CephadmDaemonDeploySpec) -> str:
            daemon_spec = service_registry.get_service(daemon_type).prepare_create(
                DaemonDeployContext(daemon_spec, service_spec))
            with self.async_timeout_handler(daemon_spec.host, f'cephadm deploy ({daemon_spec.daemon_type} daemon)'):
                return self.wait_async(CephadmServe(self)._create_daemon(daemon_spec))

        return create_func_map(args)

    @handle_orch_error
    def add_daemon(self, spec: ServiceSpec) -> List[str]:
        ret: List[str] = []
        try:
            with orchestrator.set_exception_subject('service', spec.service_name(), overwrite=True):
                for d_type in service_to_daemon_types(spec.service_type):
                    ret.extend(self._add_daemon(d_type, spec))
                return ret
        except OrchestratorError as e:
            self.events.from_orch_error(e)
            raise

    @contextmanager
    def named_lock(self, key: str) -> Iterator[None]:
        """Serialize a read-modify-write sequence that is identified by a name.

        The name is just a label agreed between the callers that touch one
        piece of state: usually a mon store key, but it can name any group of
        keys or an external object (see the smb cluster-meta section).
        Unrelated names do not wait for each other.

        Blocking I/O under the lock is expected (mon store writes, RADOS
        round-trips) - keep the section small. For taking more than one lock,
        see the lock order in cephadm/keyed_lock.py.
        """
        with self._named_locks.hold(key):
            yield

    def _get_alertmanager_credentials(self) -> Tuple[str, str]:
        # defaults are written when missing, so serialize the read-then-write
        # against the other writers
        with self.named_lock(AlertmanagerService.WEB_CREDENTIALS_LOCK):
            user = self.get_store(AlertmanagerService.USER_CFG_KEY)
            password = self.get_store(AlertmanagerService.PASS_CFG_KEY)
            if user is None or password is None:
                user = 'admin'
                password = 'admin'
                self.set_store(AlertmanagerService.USER_CFG_KEY, user)
                self.set_store(AlertmanagerService.PASS_CFG_KEY, password)
        return (user, password)

    def _get_prometheus_credentials(self) -> Tuple[str, str]:
        # defaults are written when missing, so serialize the read-then-write
        # against the other writers
        with self.named_lock(PrometheusService.WEB_CREDENTIALS_LOCK):
            user = self.get_store(PrometheusService.USER_CFG_KEY)
            password = self.get_store(PrometheusService.PASS_CFG_KEY)
            if user is None or password is None:
                user = 'admin'
                password = 'admin'
                self.set_store(PrometheusService.USER_CFG_KEY, user)
                self.set_store(PrometheusService.PASS_CFG_KEY, password)
        return (user, password)

    @handle_orch_error
    def generate_certificates(self, module_name: str) -> Optional[Dict[str, str]]:
        supported_moduels = ['dashboard', 'prometheus']
        if module_name not in supported_moduels:
            raise OrchestratorError(f'Unsupported modlue {module_name}. Supported moduels are: {supported_moduels}')

        host_fqdns = []
        fdqn = self.inventory.get_fqdn(self.get_hostname())
        if fdqn:
            host_fqdns.append(fdqn)

        if module_name == 'dashboard':
            host_fqdns.append('dashboard_servers')

        tls_creds = self.cert_mgr.generate_cert(host_fqdns, self.get_mgr_ip())
        return {'cert': tls_creds.cert, 'key': tls_creds.key}

    @handle_orch_error
    def set_prometheus_access_info(self, user: str, password: str) -> str:
        # same lock as _get_prometheus_credentials(), so this CLI handler
        # cannot interleave with the missing-credential defaults it writes
        with self.named_lock(PrometheusService.WEB_CREDENTIALS_LOCK):
            self.set_store(PrometheusService.USER_CFG_KEY, user)
            self.set_store(PrometheusService.PASS_CFG_KEY, password)
        return 'prometheus credentials updated correctly'

    @handle_orch_error
    def set_custom_prometheus_alerts(self, alerts_file: str) -> str:
        self.set_store('services/prometheus/alerting/custom_alerts.yml', alerts_file)
        # need to reconfig prometheus daemon(s) to pick up new alerts file
        for prometheus_daemon in self.cache.get_daemons_by_type('prometheus'):
            self._schedule_daemon_action(prometheus_daemon.name(), 'reconfig')
        return 'Updated alerts file and scheduled reconfig of prometheus daemon(s)'

    @handle_orch_error
    def set_prometheus_target(self, url: str) -> str:
        try:
            parsed_url = urlparse(url)
            host = parsed_url.hostname
            port = parsed_url.port
            if not host:
                return 'Invalid URL. Hostname is missing.'
            ipaddress.ip_address(host)
            url = f"{host}:{port}" if port else host
        except ValueError as e:
            return f'Invalid url. {str(e)}'
        prometheus_spec = cast(PrometheusSpec, self.spec_store['prometheus'].spec)
        if not prometheus_spec:
            return "Service prometheus not found\n"
        # Add the target URL if it does not already exist
        if url not in prometheus_spec.targets:
            prometheus_spec.targets.append(url)
        else:
            return f"Target '{url}' already exists.\n"
        # Redeploy daemons after applying the configuration
        daemons: List[orchestrator.DaemonDescription] = self.cache.get_daemons_by_type('prometheus')
        spec = ServiceSpec.from_json(prometheus_spec.to_json())
        self.apply([spec], no_overwrite=False)
        for daemon in daemons:
            self.daemon_action(action='redeploy', daemon_name=daemon.daemon_name)
        return 'prometheus multi-cluster targets updated'

    @handle_orch_error
    def remove_prometheus_target(self, url: str) -> str:
        prometheus_spec = cast(PrometheusSpec, self.spec_store['prometheus'].spec)
        if url in prometheus_spec.targets:
            prometheus_spec.targets.remove(url)
        else:
            return f"Target '{url}' does not exist.\n"
        if not prometheus_spec:
            return "Service prometheus not found\n"
        daemons: List[orchestrator.DaemonDescription] = self.cache.get_daemons_by_type('prometheus')
        spec = ServiceSpec.from_json(prometheus_spec.to_json())
        self.apply([spec], no_overwrite=False)
        for daemon in daemons:
            self.daemon_action(action='redeploy', daemon_name=daemon.daemon_name)
        return 'prometheus multi-cluster targets updated'

    @handle_orch_error
    def set_prometheus_remote_write(self, url: str, remote_write_allowed_metrics: List[str]) -> str:
        if not url or not url.strip():
            return 'Invalid URL. URL cannot be empty.'

        try:
            parsed_url = urlparse(url)
            host = parsed_url.hostname

            if parsed_url.scheme not in ('http', 'https'):
                return 'Invalid URL. Scheme must be http or https.'
            if not host:
                return 'Invalid URL. Hostname is missing.'
        except ValueError as e:
            return f'Invalid url. {str(e)}'

        prometheus_spec = cast(PrometheusSpec, self.spec_store['prometheus'].spec)
        if not prometheus_spec:
            return "Service prometheus not found\n"

        if url == prometheus_spec.remote_write_url:
            return f"Remote write URL '{url}' already exists.\n"

        prometheus_spec.remote_write_url = url
        prometheus_spec.remote_write_allowed_metrics = '|'.join(remote_write_allowed_metrics)

        spec = ServiceSpec.from_json(prometheus_spec.to_json())
        self.apply([spec], no_overwrite=False)

        return 'prometheus remote write updated'

    @handle_orch_error
    def remove_prometheus_remote_write(self, url: str) -> str:
        if not url or not url.strip():
            return 'Invalid URL. URL cannot be empty.'

        prometheus_spec = cast(PrometheusSpec, self.spec_store['prometheus'].spec)
        if url == prometheus_spec.remote_write_url:
            prometheus_spec.remote_write_url = ''
            prometheus_spec.remote_write_allowed_metrics = ''
        else:
            return f"Remote write URL '{url}' does not exist.\n"
        if not prometheus_spec:
            return "Service prometheus not found\n"

        spec = ServiceSpec.from_json(prometheus_spec.to_json())
        self.apply([spec], no_overwrite=False)
        return 'prometheus remote write removed'

    @handle_orch_error
    def set_alertmanager_access_info(self, user: str, password: str) -> str:
        # same lock as _get_alertmanager_credentials(), so this CLI handler
        # cannot interleave with the missing-credential defaults it writes
        with self.named_lock(AlertmanagerService.WEB_CREDENTIALS_LOCK):
            self.set_store(AlertmanagerService.USER_CFG_KEY, user)
            self.set_store(AlertmanagerService.PASS_CFG_KEY, password)
        return 'alertmanager credentials updated correctly'

    @handle_orch_error
    def get_prometheus_access_info(self) -> Dict[str, str]:
        security_enabled, _, _ = self._get_security_config()
        if not security_enabled:
            return {}
        user, password = self._get_prometheus_credentials()
        return {'user': user,
                'password': password,
                'certificate': self.cert_mgr.get_root_ca()}

    @handle_orch_error
    def get_security_config(self) -> Dict[str, bool]:
        security_enabled, mgmt_gw_enabled, _ = self._get_security_config()
        return {'security_enabled': security_enabled,
                'mgmt_gw_enabled': mgmt_gw_enabled}

    @handle_orch_error
    def get_alertmanager_access_info(self) -> Dict[str, str]:
        security_enabled, _, _ = self._get_security_config()
        if not security_enabled:
            return {}
        user, password = self._get_alertmanager_credentials()
        return {'user': user,
                'password': password,
                'certificate': self.cert_mgr.get_root_ca()}

    @handle_orch_error
    def cert_store_cert_ls(
        self,
        filter_by: str = '',
        show_details: bool = False,
        include_cephadm_signed: bool = False
    ) -> Dict[str, Any]:
        return self.cert_mgr.cert_ls(
            filter_by, show_details, include_cephadm_signed
        )

    @handle_orch_error
    def show_agent_config(self) -> Dict[str, str]:
        agent = self.http_server.agent
        return {
            'agent_refresh_rate': str(agent.compute_agents_refrsh_rate()),
            'agent_avg_concurrency': str(agent.compute_agents_avg_concurrency()),
            'agent_initial_startup_delay_max': str(agent.get_initial_delay()),
            'agent_jitter_seconds': str(agent.get_jitter()),
            'agent_report_timeout': str(agent.get_report_timeout()),
            'agent_down_multiplier': str(self.agent_down_multiplier),
            'agent_starting_port': str(self.agent_starting_port),
        }

    @handle_orch_error
    def cert_store_bindings_ls(self) -> Dict[str, Dict[str, List[str]]]:
        return self.cert_mgr.get_consumers()

    @handle_orch_error
    def cert_store_reload(self) -> str:
        self.cert_mgr.load()
        return "OK"

    @handle_orch_error
    def cert_store_cert_check(self) -> List[str]:
        report = []
        _, certs_with_issues = self.cert_mgr.check_services_certificates(fix_issues=False)
        if certs_with_issues:
            for cert_info in certs_with_issues:
                if not cert_info.is_operationally_valid():
                    report.append(cert_info.get_status_description())
        else:
            report.append('All certificates are valid. No issues detected.')
        return report

    @handle_orch_error
    def cert_store_key_ls(self, include_cephadm_generated_keys: bool = False) -> Dict[str, Any]:
        return self.cert_mgr.key_ls(include_cephadm_generated_keys)

    @handle_orch_error
    def get_nvmeof_tls_bundle(self, service_name: str, daemon_name: str) -> Dict[str, str]:
        nvmeof_svc = cast(NvmeofService, service_registry.get_service('nvmeof'))
        tls_bundle = nvmeof_svc.get_nvmeof_tls_bundle(service_name, daemon_name)
        return tls_bundle._asdict() if tls_bundle else {}

    @handle_orch_error
    def cert_store_get_cert(
        self,
        cert_name: str,
        service_name: Optional[str] = None,
        hostname: Optional[str] = None,
        no_exception_when_missing: bool = False
    ) -> str:
        cert = self.cert_mgr.get_cert(cert_name, service_name or '', hostname or '')
        if not cert:
            if no_exception_when_missing:
                return ''
            raise OrchSecretNotFound(consumer=cert_name, service_name=service_name, hostname=hostname)
        return cert

    @handle_orch_error
    def cert_store_get_key(
        self,
        key_name: str,
        service_name: Optional[str] = None,
        hostname: Optional[str] = None,
        no_exception_when_missing: bool = False
    ) -> str:
        key = self.cert_mgr.get_key(key_name, service_name or '', hostname or '')
        if not key:
            if no_exception_when_missing:
                return ''
            raise OrchSecretNotFound(consumer=key_name, service_name=service_name, hostname=hostname)
        return key

    def _raise_non_editable_cert_error(self, cert_name: str, consumer: str, service_name: str, hostname: str) -> None:
        if service_name:
            context = f"service '{service_name}'"
        elif hostname:
            context = f"host '{hostname}'"
        elif consumer:
            context = f"'{consumer}'"

        raise OrchestratorError(
            f"Certificate '{cert_name}' for {context} is not editable (defined as inline in the spec or generated by cephadm)."
        )

    @handle_orch_error
    def cert_store_set_pair(
        self,
        cert: str,
        key: str,
        consumer: str,
        cert_name: str = "",
        service_name: str = "",
        hostname: str = "",
        force: bool = False
    ) -> str:

        if consumer not in self.cert_mgr.list_consumers():
            raise OrchestratorError(f"Invalid service: {consumer}. Please use 'ceph orch certmgr bindings ls' to list valid bindings.")

        # --- Fullchain PEM auto-detection -----------------------------------
        # When the user passes a fullchain PEM (private key + cert chain bundled
        # in a single blob) as the ``cert`` argument the key is extracted here so
        # the rest of the function always operates on a clean cert-only PEM and an
        # explicit key string. A cert blob with multiple CERTIFICATE blocks but no
        # embedded key (e.g. leaf + intermediates) is also normalised here, even
        # when a separate --key argument was supplied.
        if contains_private_key(cert) and key:
            raise OrchestratorError(
                'Received a fullchain PEM (cert blob contains an embedded private key) '
                'but a separate --key argument was also provided. '
                'Please either supply the fullchain PEM without a separate key, '
                'or supply a plain certificate PEM with the key separately.'
            )
        if contains_private_key(cert) or contains_multiple_pem_blocks(cert):
            try:
                cert, split_key = parse_tls_pem_bundle(cert)
            except SSLConfigException as exc:
                raise OrchestratorError(f'Failed to parse fullchain PEM: {exc}') from exc
            if split_key:
                key = split_key
        # --------------------------------------------------------------------

        if not cert or not key:
            raise OrchestratorError(
                'A certificate and a private key are both required to set a cert/key pair. '
                'Provide a fullchain PEM (certificate with an embedded private key) or supply '
                'the private key separately.'
            )

        # Check the certificate validity status
        target = service_name or hostname
        cert_info = self.cert_mgr.check_certificate_state(consumer, target, cert, key)
        debug_mode = self.certificate_check_debug_mode and force
        if not debug_mode and not cert_info.is_operationally_valid():
            raise OrchestratorError(cert_info.get_status_description())

        if not cert_name:
            # If not provided, then obtain the certificate name by using consumer
            cert_names = self.cert_mgr.list_consumer_known_certificates(consumer)
            if len(cert_names) == 1:
                cert_name = cert_names[0]
            elif len(cert_names) > 1 and not cert_name:
                raise OrchestratorError(f"Service '{consumer}' has many certificates, please use the --cert-name argument to specify which one from the list: {cert_names}")

        # Check the certificate scope
        scope_errors = {
            TLSObjectScope.HOST: "Certificate is bound to a host. Please specify the host using --hostname.",
            TLSObjectScope.SERVICE: "Certificate is bound to a service. Please specify the service using --service-name.",
            TLSObjectScope.UNKNOWN: f"Unknown certificate '{cert_name}'. Use 'ceph orch certmgr cert ls' to list supported certificates.",
        }
        scope = self.cert_mgr.get_cert_scope(cert_name)
        if (scope == TLSObjectScope.HOST and not hostname) or (scope == TLSObjectScope.SERVICE and not service_name):
            raise OrchestratorError(scope_errors[scope])

        if not debug_mode and not self.cert_mgr.is_cert_editable(cert_name, service_name or '', hostname or ''):
            self._raise_non_editable_cert_error(cert_name, consumer, service_name, hostname)

        key_name = cert_name.replace('_cert', '_key')
        # written as a pair, so a daemon being prepared meanwhile never reads
        # this certificate next to the key it replaces
        self.cert_mgr.save_cert_key_pair(
            cert_name, key_name, cert, key,
            service_name=service_name, host=hostname, user_made=True, editable=True)
        return "Certificate/key pair set correctly"

    @handle_orch_error
    def cert_store_set_cert(
        self,
        cert_name: str,
        cert: str,
        service_name: str = "",
        hostname: str = "",
        force: bool = False
    ) -> str:

        # --- Reject embedded key material on the cert-only path -------------
        # This endpoint has no key parameter to redirect a key to, so a cert
        # blob with an embedded private key must be rejected outright rather
        # than silently persisted under the cert object. A multi-block,
        # key-free cert chain is still normalised via parse_tls_pem_bundle.
        if contains_private_key(cert):
            raise OrchestratorError(
                'The certificate PEM contains private key material. '
                "Use 'ceph orch certmgr cert-key set' instead of "
                "'ceph orch certmgr cert set', or provide the bundle through a "
                'service spec field that supports fullchain PEM input.'
            )
        if contains_multiple_pem_blocks(cert):
            try:
                cert, _ = parse_tls_pem_bundle(cert)
            except SSLConfigException as exc:
                raise OrchestratorError(f'Failed to parse certificate PEM: {exc}') from exc
        # ----------------------------------------------------------------------

        debug_mode = self.certificate_check_debug_mode and force
        if not debug_mode:
            if not self.cert_mgr.is_cert_editable(cert_name, service_name or '', hostname or ''):
                self._raise_non_editable_cert_error(cert_name, '', service_name, hostname)
            target = service_name or hostname
            cert_info = self.cert_mgr.check_certificate_state(cert_name, target, cert)
            if not cert_info.is_operationally_valid():
                raise OrchestratorError(cert_info.get_status_description())

        self.cert_mgr.save_cert(cert_name, cert, service_name, hostname, user_made=True, editable=True)
        return f'Certificate for {cert_name} set correctly'

    @handle_orch_error
    def cert_store_set_key(
        self,
        key: str,
        key_name: str,
        service_name: Optional[str] = None,
        hostname: Optional[str] = None,
    ) -> str:
        # The key belongs to the pair of its certificate: do not let it override
        # a pair that is not editable (inline in the spec or cephadm-generated).
        cert_name = key_name.replace('_key', '_cert')
        if not self.cert_mgr.is_cert_editable(cert_name, service_name or '', hostname or ''):
            self._raise_non_editable_cert_error(cert_name, key_name, service_name or '', hostname or '')
        self.cert_mgr.save_key(key_name, key, service_name, hostname, user_made=True, editable=True)
        return f'Key for {key_name} set correctly'

    @handle_orch_error
    def cert_store_rm_cert(
        self,
        cert_name: str,
        service_name: Optional[str] = None,
        hostname: Optional[str] = None,
    ) -> str:

        cert_err = OrchestratorError("Cannot delete the certificate. Please use 'ceph orch certmgr cert ls' to list available certificates. \n"
                                     "Note: for certificates with host/service scope use --service-name or --hostname to specify the target.")
        try:
            if not self.cert_mgr.rm_cert(cert_name, service_name, hostname):
                raise cert_err
            return f'Certificate for {cert_name} removed correctly'
        except TLSObjectException:
            raise cert_err

    @handle_orch_error
    def cert_store_rm_key(
        self,
        key_name: str,
        service_name: Optional[str] = None,
        hostname: Optional[str] = None,
    ) -> str:

        try:
            self.cert_mgr.rm_key(key_name, service_name, hostname)
            return f'Key for {key_name} removed correctly'
        except TLSObjectException:
            raise OrchestratorError("Cannot delete the key. Please use 'ceph orch certmgr key ls' to list available keys. \n"
                                    "Note: for keys with host/service scope use --service-name or --hostname to specify the target.")

    @handle_orch_error
    def apply_mon(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    def _apply(self, spec: GenericSpec) -> str:
        if spec.service_type == 'host':
            return self._add_host(cast(HostSpec, spec))

        if spec.service_type == 'osd':
            self.osd_service.validate_encryption(cast(DriveGroupSpec, spec))
            # _trigger preview refresh needs to be smart and
            # should only refresh if a change has been detected
            self._trigger_preview_refresh(specs=[cast(DriveGroupSpec, spec)])

        return self._apply_service_spec(cast(ServiceSpec, spec))

    def _get_candidate_hosts(self, placement: PlacementSpec) -> List[str]:
        """Return a list of candidate hosts according to the placement specification."""
        all_hosts = self.cache.get_schedulable_hosts()
        candidates = []
        if placement.hosts:
            candidates = [h.hostname for h in placement.hosts if h.hostname in placement.hosts]
        elif placement.label:
            candidates = [x.hostname for x in [h for h in all_hosts if placement.label in h.labels]]
        elif placement.host_pattern:
            candidates = [x for x in placement.filter_matching_hostspecs(all_hosts)]
        elif (placement.count is not None or placement.count_per_host is not None):
            candidates = [x.hostname for x in all_hosts]
        return [h for h in candidates if not self.cache.is_host_draining(h)]

    def _validate_one_shot_placement_spec(self, spec: PlacementSpec) -> None:
        """Validate placement specification for TunedProfileSpec and ClientKeyringSpec."""
        if spec.count is not None:
            raise OrchestratorError(
                "Placement 'count' field is no supported for this specification.")
        if spec.count_per_host is not None:
            raise OrchestratorError(
                "Placement 'count_per_host' field is no supported for this specification.")
        if spec.hosts:
            all_hosts = [h.hostname for h in self.inventory.all_specs()]
            invalid_hosts = [h.hostname for h in spec.hosts if h.hostname not in all_hosts]
            if invalid_hosts:
                raise OrchestratorError(f"Found invalid host(s) in placement section: {invalid_hosts}. "
                                        f"Please check 'ceph orch host ls' for available hosts.")
        elif not self._get_candidate_hosts(spec):
            raise OrchestratorError("Invalid placement specification. No host(s) matched placement spec.\n"
                                    "Please check 'ceph orch host ls' for available hosts.\n"
                                    "Note: draining hosts are excluded from the candidate list.")

    def _validate_tunedprofile_settings(self, spec: TunedProfileSpec) -> Dict[str, List[str]]:
        candidate_hosts = spec.placement.filter_matching_hostspecs(self.inventory.all_specs())
        invalid_options: Dict[str, List[str]] = {}
        for host in candidate_hosts:
            host_sysctl_options = self.cache.get_facts(host).get('sysctl_options', {})
            invalid_options[host] = []
            for option in spec.settings:
                if option not in host_sysctl_options:
                    invalid_options[host].append(option)
        return invalid_options

    def _validate_tuned_profile_spec(self, spec: TunedProfileSpec) -> None:
        if not spec.settings:
            raise OrchestratorError("Invalid spec: settings section cannot be empty.")
        self._validate_one_shot_placement_spec(spec.placement)
        invalid_options = self._validate_tunedprofile_settings(spec)
        if any(e for e in invalid_options.values()):
            raise OrchestratorError(
                f'Failed to apply tuned profile. Invalid sysctl option(s) for host(s) detected: {invalid_options}')

    @handle_orch_error
    def apply_tuned_profiles(self, specs: List[TunedProfileSpec], no_overwrite: bool = False) -> str:
        outs = []
        for spec in specs:
            self._validate_tuned_profile_spec(spec)
            if no_overwrite and self.tuned_profiles.exists(spec.profile_name):
                outs.append(
                    f"Tuned profile '{spec.profile_name}' already exists (--no-overwrite was passed)")
            else:
                # done, let's save the specs
                self.tuned_profiles.add_profile(spec)
                outs.append(f'Saved tuned profile {spec.profile_name}')
        self._kick_serve_loop()
        return '\n'.join(outs)

    @handle_orch_error
    def rm_tuned_profile(self, profile_name: str) -> str:
        if profile_name not in self.tuned_profiles:
            raise OrchestratorError(
                f'Tuned profile {profile_name} does not exist. Nothing to remove.')
        self.tuned_profiles.rm_profile(profile_name)
        self._kick_serve_loop()
        return f'Removed tuned profile {profile_name}'

    @handle_orch_error
    def tuned_profile_ls(self) -> List[TunedProfileSpec]:
        return self.tuned_profiles.list_profiles()

    @handle_orch_error
    def tuned_profile_add_setting(self, profile_name: str, setting: str, value: str) -> str:
        if profile_name not in self.tuned_profiles:
            raise OrchestratorError(
                f'Tuned profile {profile_name} does not exist. Cannot add setting.')
        self.tuned_profiles.add_setting(profile_name, setting, value)
        self._kick_serve_loop()
        return f'Added setting {setting} with value {value} to tuned profile {profile_name}'

    @handle_orch_error
    def tuned_profile_add_settings(self, profile_name: str, settings: dict) -> str:
        if profile_name not in self.tuned_profiles:
            raise OrchestratorError(
                f"Tuned profile {profile_name} does not exist. Cannot add setting."
            )
        self.tuned_profiles.add_settings(profile_name, settings)
        results = [
            f"Added setting {key} with value {value} to tuned profile {profile_name}"
            for key, value in settings.items()
        ]
        self._kick_serve_loop()
        return "\n".join(results)

    @handle_orch_error
    def tuned_profile_rm_settings(self, profile_name: str, settings: List[str]) -> str:
        if profile_name not in self.tuned_profiles:
            raise OrchestratorError(
                f"Tuned profile {profile_name} does not exist. Cannot remove setting."
            )
        self.tuned_profiles.rm_settings(profile_name, settings)
        results = [
            f'Removed setting {settings} from tuned profile {profile_name}'
        ]
        self._kick_serve_loop()
        return "\n".join(results)

    @handle_orch_error
    def tuned_profile_rm_setting(self, profile_name: str, setting: str) -> str:
        if profile_name not in self.tuned_profiles:
            raise OrchestratorError(
                f'Tuned profile {profile_name} does not exist. Cannot remove setting.')
        self.tuned_profiles.rm_setting(profile_name, setting)
        self._kick_serve_loop()
        return f'Removed setting {setting} from tuned profile {profile_name}'

    def set_health_warning(self, name: str, summary: str, count: int, detail: List[str]) -> None:
        self.health_checks[name] = {
            'severity': 'warning',
            'summary': summary,
            'count': count,
            'detail': detail,
        }
        self.set_health_checks(self.health_checks)

    def set_health_error(self, name: str, summary: str, count: int, detail: List[str]) -> None:
        self.health_checks[name] = {
            'severity': 'error',
            'summary': summary,
            'count': count,
            'detail': detail,
        }
        self.set_health_checks(self.health_checks)

    def remove_health_warning(self, name: str) -> None:
        if name in self.health_checks:
            del self.health_checks[name]
            self.set_health_checks(self.health_checks)

    def _plan(self, spec: ServiceSpec) -> dict:
        if spec.service_type == 'osd':
            return {'service_name': spec.service_name(),
                    'service_type': spec.service_type,
                    'data': self._preview_osdspecs(osdspecs=[cast(DriveGroupSpec, spec)])}

        svc = service_registry.get_service(spec.service_type)
        rank_map = None
        if svc.ranked(spec):
            rank_map = self.spec_store[spec.service_name()].rank_map
        ha = HostAssignment(
            spec=spec,
            hosts=self.cache.get_schedulable_hosts(),
            unreachable_hosts=self.cache.get_unreachable_hosts(),
            draining_hosts=self.cache.get_draining_hosts(),
            networks=self.cache.networks,
            daemons=self.cache.get_daemons_by_service(spec.service_name()),
            allow_colo=svc.allow_colo(),
            rank_map=rank_map
        )
        ha.validate()
        hosts, to_add, to_remove = ha.place()

        return {
            'service_name': spec.service_name(),
            'service_type': spec.service_type,
            'add': [f'{spec.service_name()}.{hs.hostname}' for hs in to_add],
            'remove': [d.name() for d in to_remove]
        }

    @handle_orch_error
    def plan(self, specs: Sequence[GenericSpec]) -> List:
        results = [{'warning': 'WARNING! Dry-Runs are snapshots of a certain point in time and are bound \n'
                               'to the current inventory setup. If any of these conditions change, the \n'
                               'preview will be invalid. Please make sure to have a minimal \n'
                               'timeframe between planning and applying the specs.'}]
        if any([spec.service_type == 'host' for spec in specs]):
            return [{'error': 'Found <HostSpec>. Previews that include Host Specifications are not supported, yet.'}]
        for spec in specs:
            results.append(self._plan(cast(ServiceSpec, spec)))
        return results

    def _check_cert_source(self, spec: ServiceSpec) -> str:
        cert_warning = ''
        # Warn the user when certificate_source is changing, as this will
        # trigger a service reconfiguration that may cause client disconnections,
        # CA trust chain changes, or temporary TLS downtime.
        if spec.service_name() in self.spec_store:
            old_spec = self.spec_store[spec.service_name()].spec
            old_source = getattr(old_spec, 'certificate_source', None)
            new_source = getattr(spec, 'certificate_source', None)
            if old_source and new_source and old_source != new_source:
                cert_warning = (
                    f"\n\nWarning: 'certificate_source' changed from '{old_source}' to "
                    f"'{new_source}' for service '{spec.service_name()}'.\n"
                    f"This will trigger a service reconfiguration on the next reconciliation cycle, which may cause\n"
                    f"temporary client disconnections and/or a change in the TLS certificate authority trust chain.\n"
                )
                self.log.warning(
                    f"certificate_source changed from '{old_source}' to '{new_source}' "
                    f"for service '{spec.service_name()}'. This will trigger a service "
                    f"reconfiguration."
                )

        if spec.is_using_certificates_source(CertificateSource.REFERENCE):
            svc = service_registry.get_service(spec.service_type)
            if svc.SCOPE == TLSObjectScope.SERVICE:
                # If the service was previously configured with INLINE, the cert/key
                # may exist in the certmgr store as non-editable (inline-saved).
                # When switching to REFERENCE, those inline-saved entries must be
                # removed to avoid "pinning" the service to the old inline values and
                # to allow the user to provision editable entries via the certmgr CLI.
                if self.cert_mgr.cert_exists(svc.cert_name, service_name=spec.service_name(), host=None) and \
                        not self.cert_mgr.is_cert_editable(svc.cert_name, service_name=spec.service_name(), host=None):
                    self.log.info(
                        f"Removing inline-saved (non-editable) cert/key for '{spec.service_name()}' "
                        f"before switching to '{CertificateSource.REFERENCE.value}'."
                    )
                    self.cert_mgr.rm_inline_saved_cert_key_pair(
                        svc.cert_name,
                        svc.key_name,
                        service_name=spec.service_name(),
                        host=None,
                        ca_cert_name=getattr(svc, 'ca_cert_name', None),
                    )
                if not self.cert_mgr.cert_exists(svc.cert_name, service_name=spec.service_name(), host=None):
                    raise OrchestratorError(
                        f"\n\nSSL is configured with '{CertificateSource.REFERENCE.value}', but cannot find an entry for the service '{spec.service_name()}'"
                        f"\nunder the certificate '{svc.cert_name}' within the certmgr store. To set the certificate, use:\n"
                        f"\n  > ceph orch certmgr cert-key set --consumer {spec.service_type} --service-name {spec.service_name()} -i <cert-key-pem-file> \n"
                    )
            elif svc.SCOPE == TLSObjectScope.GLOBAL:
                cert_warning += (
                    f"\n\n\nWarning: SSL is configured with '{CertificateSource.REFERENCE.value}', and this service uses a global certificate.\n\n"
                    f"To configure the certificate/key, run:\n"
                    f"  > ceph orch certmgr cert-key set --consumer {spec.service_type} -i <cert-key-pem-file>\n\n"
                    f"Then run:\n"
                    f"  > ceph orch reconfig {spec.service_name()}\n"
                    f"to reconfigure the service with the certificate."
                )
            else:
                cert_warning += (
                    f"\n\n\nWarning: SSL is configured with '{CertificateSource.REFERENCE.value}', and this service uses per-host certificates.\n\n"
                    f"To configure keys/certificates, run the following command for each host daemons are deployed on:\n"
                    f"  > ceph orch certmgr cert-key set --consumer {spec.service_type} --service-name {spec.service_name()} --hostname <host> -i <cert-key-pem-file>\n\n"
                    f"Once all certificates are provisioned, run:\n"
                    f"  > ceph orch reconfig {spec.service_name()}\n"
                    f"to reconfigure the service with the certificates."
                )
        return cert_warning

    def _is_adding_nvmeof_group_to_existing_service(self, nvmeof_spec: NvmeofServiceSpec) -> bool:
        """
        Check whether this spec is assigning a group to an existing NVMe-oF
        service that does not have a group yet.

        This allows an existing service to keep its current service_id while adding
        a group for the first time. New services and services that already have a
        group must still follow the normal service_id/group validation.
        """
        existing_spec = self.spec_store.active_specs.get(nvmeof_spec.service_name())
        if existing_spec is None:
            return False

        if existing_spec.service_type != 'nvmeof':
            return False

        existing_nvmeof_spec = cast(NvmeofServiceSpec, existing_spec)

        return (
            existing_nvmeof_spec.service_id == nvmeof_spec.service_id
            and not existing_nvmeof_spec.group
            and bool(nvmeof_spec.group)
        )

    def _check_and_migrate_legacy_rgw_frontend_ssl_field(self, spec: ServiceSpec) -> None:
        """
        Strictly validate and migrate RGW's legacy ``rgw_frontend_ssl_certificate``
        field when a spec is applied through cephadm.

        ``RGWSpec.validate()`` already attempts a best-effort, non-destructive
        migration of this legacy field during spec deserialization. That path must
        not raise on parsing failures because it is also used when loading stored
        specs from the config-key store during mgr restart, failover, or upgrade.
        Failing there could prevent an existing RGW spec from being loaded.

        This helper is intentionally stricter and is meant for the user-facing apply
        path only, before the spec is persisted. If a newly applied RGW spec still
        uses ``rgw_frontend_ssl_certificate``, require it to contain a valid combined
        PEM bundle with one unencrypted private key and at least one certificate. On
        success, migrate it to ``ssl_cert`` / ``ssl_key`` and clear the legacy field.
        On failure, raise ``OrchestratorError`` so bad new input is rejected instead
        of being stored.
        """

        if spec.service_type != 'rgw':
            return

        from ceph.deployment.service_spec import RGWSpec
        spec = cast(RGWSpec, spec)

        if not spec.ssl:
            return

        # If ssl_cert is already set, do not touch the legacy field. The new
        # ssl_cert/ssl_key fields take precedence.
        if spec.ssl_cert:
            return

        legacy_cert = spec.rgw_frontend_ssl_certificate
        if legacy_cert is None:
            return

        from ceph.deployment.tls_utils import SSLConfigException, parse_tls_pem_bundle

        if isinstance(legacy_cert, list):
            combined_cert = '\n'.join(legacy_cert)
        else:
            combined_cert = legacy_cert

        try:
            ssl_cert, ssl_key = parse_tls_pem_bundle(combined_cert)
        except SSLConfigException as e:
            raise OrchestratorError(
                'Failed to parse rgw_frontend_ssl_certificate field. '
                'Expected a PEM bundle containing an unencrypted private key '
                'and at least one certificate: private key + leaf certificate '
                '+ optional intermediate CA certificates. '
                f'Parser error: {e}'
            ) from e

        if not (ssl_cert and ssl_key):
            raise OrchestratorError(
                'Invalid rgw_frontend_ssl_certificate field. '
                'Expected a combined PEM bundle containing both an unencrypted '
                'private key and at least one certificate: private key + leaf '
                'certificate + optional intermediate CA certificates. '
                'A certificate chain without the private key is not valid for '
                'this field.'
            )

        spec.ssl_cert = ssl_cert
        spec.ssl_key = ssl_key
        spec.certificate_source = CertificateSource.INLINE.value
        spec.rgw_frontend_ssl_certificate = None

    def _validate_jaeger_spec(self, spec: TracingSpec) -> None:
        """Jaeger needs an Elasticsearch backend: either es_nodes pointing at
        an external one, or a cephadm-managed elasticsearch service."""
        if (
            spec.es_nodes
            or any(s.service_type == 'elasticsearch'
                   for s in self.spec_store.active_specs.values())
            or any(s.service_type == 'elasticsearch'
                   for s in self.spec_store.spec_preview.values())
        ):
            return
        raise OrchestratorError(
            'A jaeger service requires an Elasticsearch backend: either set '
            '`es_nodes` in the jaeger spec to use an external Elasticsearch, or '
            'apply an `elasticsearch` service first.')

    def _apply_service_spec(self, spec: ServiceSpec) -> str:
        agent_note = ''
        if spec.service_type == 'agent':
            spec, agent_note = self.agent_helpers.check_agent_spec_apply(spec)
            if self.agent_helpers.agent_spec_unchanged(spec):
                return (
                    'The agent service is managed by the mgr/cephadm/use_agent setting'
                    ' and is already up to date; nothing to do.\n'
                    f'To redeploy the agents, run: ceph orch redeploy {spec.service_name()}'
                    f'{agent_note}'
                )

        if spec.placement.is_empty():
            # fill in default placement
            defaults = {
                'mon': PlacementSpec(count=5),
                'mgr': PlacementSpec(count=2),
                'mds': PlacementSpec(count=2),
                'rgw': PlacementSpec(count=2),
                'ingress': PlacementSpec(count=2),
                'iscsi': PlacementSpec(count=1),
                'nvmeof': PlacementSpec(count=1),
                'rbd-mirror': PlacementSpec(count=2),
                'cephfs-mirror': PlacementSpec(count=1),
                'nfs': PlacementSpec(count=1),
                'grafana': PlacementSpec(count=1),
                'alertmanager': PlacementSpec(count=1),
                'prometheus': PlacementSpec(count=1),
                'node-exporter': PlacementSpec(host_pattern='*'),
                'ceph-exporter': PlacementSpec(host_pattern='*'),
                'loki': PlacementSpec(count=1),
                'promtail': PlacementSpec(host_pattern='*'),
                'alloy': PlacementSpec(host_pattern='*'),
                'crash': PlacementSpec(host_pattern='*'),
                'container': PlacementSpec(count=1),
                'pushgateway': PlacementSpec(count=1),
                'rgw-gap-list': PlacementSpec(count=1),
                'snmp-gateway': PlacementSpec(count=1),
                'mgmt-gateway': PlacementSpec(count=1),
                'oauth2-proxy': PlacementSpec(count=1),
                'elasticsearch': PlacementSpec(count=1),
                'jaeger': PlacementSpec(count=1),
                'node-proxy': PlacementSpec(host_pattern='*'),
                SMBService.TYPE: PlacementSpec(count=1),
            }
            spec.placement = defaults[spec.service_type]
        elif spec.service_type in ['mon', 'mgr'] and \
                spec.placement.count is not None and \
                spec.placement.count < 1:
            raise OrchestratorError('cannot scale %s service below 1' % (
                spec.service_type))

        if spec.service_type == 'nfs':
            self._check_nfs_clients_per_pool(cast(NFSServiceSpec, spec))

        host_count = len(self.inventory.keys())
        max_count = self.max_count_per_host

        if spec.service_type == 'jaeger':
            self._validate_jaeger_spec(cast(TracingSpec, spec))

        self._check_and_migrate_legacy_rgw_frontend_ssl_field(spec)
        cert_warning = self._check_cert_source(spec)

        if spec.service_type == 'nvmeof':
            nvmeof_spec = cast(NvmeofServiceSpec, spec)
            assert nvmeof_spec.pool is not None, "Pool cannot be None for nvmeof services"
            assert nvmeof_spec.service_id is not None  # for mypy
            if nvmeof_spec.pool == '.nvmeof':
                NvmeofMetadataPoolHelper(self).create_pool_if_needed()
            try:
                self._check_pool_exists(nvmeof_spec.pool, nvmeof_spec.service_name())
                self._check_pool_supports_omap(nvmeof_spec.pool, nvmeof_spec.service_name())
            except OrchestratorError as e:
                self.log.debug(f"{e}")
                raise
            assert nvmeof_spec.service_id is not None  # for mypy
            if nvmeof_spec.group and not nvmeof_spec.service_id.endswith(nvmeof_spec.group):
                if not self._is_adding_nvmeof_group_to_existing_service(nvmeof_spec):
                    raise OrchestratorError(
                        "The 'nvmeof' service id/name must end with '.<nvmeof-group-name>'. Found "
                        f"group name '{nvmeof_spec.group}' and service id '{nvmeof_spec.service_id}'"
                    )
            for sspec in [s.spec for s in self.spec_store.get_by_service_type('nvmeof')]:
                nspec = cast(NvmeofServiceSpec, sspec)
                if nvmeof_spec.group == nspec.group and nvmeof_spec.service_id != nspec.service_id:
                    raise OrchestratorError(f"Cannot create nvmeof service with group {nvmeof_spec.group}. That group is already "
                                            f"being used by the service {nspec.service_name()}")

        if spec.placement.count is not None:
            if spec.service_type in ['mon', 'mgr']:
                if spec.placement.count > max(5, host_count):
                    raise OrchestratorError(
                        (f'The maximum number of {spec.service_type} daemons allowed with {host_count} hosts is {max(5, host_count)}.'))
            elif spec.service_type != 'osd':
                if spec.placement.count > (max_count * host_count):
                    raise OrchestratorError((f'The maximum number of {spec.service_type} daemons allowed with {host_count} hosts is {host_count * max_count} ({host_count}x{max_count}).'
                                             + ' This limit can be adjusted by changing the mgr/cephadm/max_count_per_host config option'))

        if spec.placement.count_per_host is not None and spec.placement.count_per_host > max_count and spec.service_type != 'osd':
            raise OrchestratorError((f'The maximum count_per_host allowed is {max_count}.'
                                     + ' This limit can be adjusted by changing the mgr/cephadm/max_count_per_host config option'))

        HostAssignment(
            spec=spec,
            hosts=self.inventory.all_specs(),  # All hosts, even those without daemon refresh
            unreachable_hosts=self.cache.get_unreachable_hosts(),
            draining_hosts=self.cache.get_draining_hosts(),
            networks=self.cache.networks,
            daemons=self.cache.get_daemons_by_service(spec.service_name()),
            allow_colo=service_registry.get_service(spec.service_type).allow_colo(),
        ).validate()

        revived = False
        if not spec.preview_only and self.spec_store.undelete(spec.service_name()):
            # Applying a service that is pending removal ('orch rm') cancels
            # the removal. Otherwise the spec would stay marked deleted: it
            # would not be reconciled and its daemons would be removed as
            # orphans, while 'orch apply' reported success.
            revived = True
            self.log.info('Cancelled the pending removal of service %s' % spec.service_name())
        self.log.info('Saving service %s spec with placement %s' % (
            spec.service_name(), spec.placement.pretty_str()))
        self.spec_store.save(spec)
        self._kick_serve_loop()
        msg = f"Scheduled {spec.service_name()} update...{cert_warning}{agent_note}"
        if revived:
            msg += (
                f'\nNOTE: {spec.service_name()} was pending removal. The'
                f' removal has been cancelled.'
            )
        if spec.unmanaged:
            # Spec is stored, but reconciliation/_check_daemons will no-op until
            # the service is managed again. Do not special-case OSDs here: an
            # unmanaged drive-group apply also creates no OSDs.
            msg += (
                f'\nNOTE: {spec.service_name()} is unmanaged. The spec has been'
                f' saved but daemon changes will take effect only when the'
                f' service becomes managed'
                f' (e.g. `ceph orch set-managed {spec.service_name()}`).'
            )
        # hosts pinned by the spec that are in maintenance mode get no
        # daemons until maintenance is exited
        if spec.placement.hosts:
            msg += self._maintenance_noop_notes(
                [h.hostname for h in spec.placement.hosts]
            )
        return msg

    def _hosts_for_placement_check(self) -> List[HostSpec]:
        """Hosts a new daemon may be scheduled onto."""
        return [
            h for h in self.inventory.all_specs()
            if SpecialHostLabels.DRAIN_DAEMONS not in h.labels
        ]

    def _nfs_and_ingress_specs(
        self,
        batch: Sequence[GenericSpec],
    ) -> Dict[str, ServiceSpec]:
        """Active NFS and ingress specs, with this apply batch overlaid."""
        merged: Dict[str, ServiceSpec] = {}
        for name, stored in self.spec_store.active_specs.items():
            if stored.service_type in ('nfs', 'ingress'):
                merged[name] = stored
        for item in batch:
            if getattr(item, 'service_type', None) in ('nfs', 'ingress'):
                spec = cast(ServiceSpec, item)
                merged[spec.service_name()] = spec
        return merged

    def _haproxy_protocol_nfs_pairs(
        self,
        spec: ServiceSpec,
        merged: Dict[str, ServiceSpec],
    ) -> List[Tuple[ServiceSpec, ServiceSpec]]:
        """Ingress/NFS pairs touched by ``spec`` that use HAProxy protocol."""
        pairs: List[Tuple[ServiceSpec, ServiceSpec]] = []
        if spec.service_type == 'ingress':
            if not getattr(spec, 'enable_haproxy_protocol', False):
                return []
            backend = getattr(spec, 'backend_service', None)
            nfs = merged.get(backend) if isinstance(backend, str) else None
            if nfs is not None and nfs.service_type == 'nfs':
                pairs.append((spec, nfs))
            return pairs
        if spec.service_type != 'nfs':
            return []
        nfs_name = spec.service_name()
        for other in merged.values():
            if other.service_type != 'ingress':
                continue
            if not getattr(other, 'enable_haproxy_protocol', False):
                continue
            if getattr(other, 'backend_service', None) != nfs_name:
                continue
            pairs.append((other, spec))
        return pairs

    def _haproxy_colocation_detail(
        self,
        ingress: ServiceSpec,
        nfs: ServiceSpec,
        hosts: List[HostSpec],
    ) -> Optional[str]:
        shares, shared = placements_share_scheduling_host(
            ingress.placement, nfs.placement, hosts)
        if not shares:
            return None
        known = {h.hostname for h in hosts}
        if shared and set(shared) != known:
            shown = shared[:8]
            names = ', '.join(shown)
            if len(shared) > len(shown):
                names += ' (+%d more)' % (len(shared) - len(shown))
            where = 'on %s' % names
        else:
            where = (
                'on the same host (the placements do not pin them '
                'to disjoint hosts)'
            )
        return (
            f'{ingress.service_name()} has enable_haproxy_protocol set and '
            f'can be scheduled {where} together with {nfs.service_name()}. '
            f'When the ingress VIP is on the NFS-Ganesha host, clients that '
            f'connect through that proxy are seen as the proxy itself, so '
            f'per-IP export access rules do not match. Place the ingress '
            f'and NFS daemons on disjoint hosts.'
        )

    def _nfs_ingress_haproxy_colocation(
        self,
        spec: GenericSpec,
        batch: Sequence[GenericSpec],
    ) -> List[str]:
        """Reasons this spec would colocate HAProxy-protocol ingress with NFS."""
        if getattr(spec, 'service_type', None) not in ('nfs', 'ingress'):
            return []
        service = cast(ServiceSpec, spec)
        merged = self._nfs_and_ingress_specs(batch)
        hosts = self._hosts_for_placement_check()
        details = []
        for ingress, nfs in self._haproxy_protocol_nfs_pairs(service, merged):
            detail = self._haproxy_colocation_detail(ingress, nfs, hosts)
            if detail:
                details.append(detail)
        return details

    @handle_orch_error
    def apply(
        self,
        specs: Sequence[GenericSpec],
        no_overwrite: bool = False,
        continue_on_error: bool = True,
        force: bool = False,
    ) -> List[str]:
        # When the specs add several hosts, check them all at once first
        # instead of one by one as each host is added.
        host_specs = [
            cast(HostSpec, spec) for spec in specs
            if spec.service_type == 'host'
            and not (no_overwrite and cast(HostSpec, spec).hostname in self.inventory)
        ]
        prechecks = self._check_hosts(host_specs) if len(host_specs) > 1 else {}

        results = []
        for spec in specs:
            if no_overwrite:
                if spec.service_type == 'host' and cast(HostSpec, spec).hostname in self.inventory:
                    results.append('Skipped %s host spec. To change %s spec omit --no-overwrite flag'
                                   % (cast(HostSpec, spec).hostname, spec.service_type))
                    continue
                elif spec.service_type != 'host' and cast(ServiceSpec, spec).service_name() in self.spec_store:
                    results.append('Skipped %s service spec. To change %s spec omit --no-overwrite flag'
                                   % (cast(ServiceSpec, spec).service_name(), cast(ServiceSpec, spec).service_name()))
                    continue
            try:
                if spec.service_type == 'host':
                    host_spec = cast(HostSpec, spec)
                    res = self._add_host(host_spec, prechecks.get(host_spec.hostname))
                else:
                    colo = self._nfs_ingress_haproxy_colocation(spec, specs)
                    if colo and not force:
                        msg = '\n'.join(
                            d + ' Pass --force to ceph orch apply to keep this placement.'
                            for d in colo
                        )
                        self.log.warning(msg)
                        raise OrchestratorError(msg)
                    res = self._apply(spec)
                    if colo:
                        warning = '\n'.join('WARNING: ' + d for d in colo)
                        self.log.warning(warning)
                        res += '\n' + warning
                results.append(res)
            except Exception as e:
                if continue_on_error:
                    results.append(f'Failed to apply spec for {spec}: {str(e)}')
                else:
                    # The hosts after this one were checked by _check_hosts()
                    # but will not be added: close the connections opened to
                    # check them, as _add_host() does for a host not added.
                    for host in prechecks:
                        self._close_unmanaged_host_con(host)
                    raise e
        return results

    @handle_orch_error
    def get_last_success_specs(self) -> Dict[str, ServiceSpec]:
        specs = {name: self.spec_store.get_last_working_spec(name) for name in self.spec_store.all_specs}
        return {name: spec for name, spec in specs.items() if spec}

    @handle_orch_error
    def apply_mgr(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_mds(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_rgw(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_ingress(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_iscsi(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_rbd_mirror(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    def _check_nfs_clients_per_pool(self, spec: NFSServiceSpec) -> None:
        """clients_per_pool may be enabled or grown, never shrunk or removed.

        Growing a pool only adds CephX users, so the exports keep working
        through it. Shrinking one would have to retire users that a running
        Ganesha still holds handles for, so it stays a recreate.
        """
        name = spec.service_name()
        if name not in self.spec_store:
            return
        existing_desc = self.spec_store[name]
        if existing_desc.deleted:
            # The cluster is on its way out, so this is a re-creation rather
            # than a change: the new value wins.
            return
        existing = existing_desc.spec
        old_n = getattr(existing, 'clients_per_pool', None)
        new_n = getattr(spec, 'clients_per_pool', None)
        if new_n is None:
            # An apply that stays silent about the pool leaves it as it is
            # rather than turning it off.
            spec.clients_per_pool = old_n
            return
        if old_n is not None and new_n < old_n:
            raise OrchestratorError(
                f"clients_per_pool cannot be lowered from {old_n} to {new_n}. "
                "It can be set on an NFS cluster that does not use a CephFS "
                "client pool yet, or raised on one that does, but lowering it "
                "requires deleting the cluster and creating a new one."
            )

    @handle_orch_error
    def apply_nfs(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    def _get_dashboard_url(self):
        # type: () -> str
        return self.get('mgr_map').get('services', {}).get('dashboard', '')

    @handle_orch_error
    def apply_prometheus(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_loki(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_promtail(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_alloy(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_pushgateway(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_node_exporter(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_ceph_exporter(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_rgw_gap_list(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_crash(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_grafana(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_alertmanager(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_container(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_snmp_gateway(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_smb(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_mgmt_gateway(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def apply_oauth2_proxy(self, spec: ServiceSpec) -> str:
        return self._apply(spec)

    @handle_orch_error
    def set_unmanaged(self, service_name: str, value: bool) -> str:
        return self.spec_store.set_unmanaged(service_name, value)

    @handle_orch_error
    def upgrade_check(self, image: str, version: str) -> str:
        if self.inventory.get_host_with_state("maintenance"):
            raise OrchestratorError("check aborted - you have hosts in maintenance state")

        if version:
            target_name = self.container_image_base + ':v' + version
        elif image:
            target_name = image
        else:
            raise OrchestratorError('must specify either image or version')

        with self.async_timeout_handler(cmd=f'cephadm inspect-image (image {target_name})'):
            image_info = self.wait_async(CephadmServe(self)._get_container_image_info(target_name))

        ceph_image_version = image_info.ceph_version
        if not ceph_image_version:
            return f'Unable to extract ceph version from {target_name}.'
        if ceph_image_version.startswith('ceph version '):
            ceph_image_version = ceph_image_version.split(' ')[2]
        version_error = self.upgrade._check_target_version(ceph_image_version)
        if version_error:
            return f'Incompatible upgrade: {version_error}'
        isa_errors = self.upgrade.check_host_cpu_isa_level(ceph_image_version)
        if isa_errors:
            return ('Incompatible upgrade: found host(s) with a CPU that '
                    f'cannot run ceph version {ceph_image_version}:\n'
                    + '\n'.join(self.upgrade._host_cpu_isa_error_detail(isa_errors)))

        self.log.debug(f'image info {image} -> {image_info}')
        r: dict = {
            'target_name': target_name,
            'target_id': image_info.image_id,
            'target_version': image_info.ceph_version,
            'needs_update': dict(),
            'up_to_date': list(),
            'non_ceph_image_daemons': list()
        }
        for host, dm in list(self.cache.daemons.items()):
            for name, dd in list(dm.items()):
                # check if the container digest for the digest we're checking upgrades for matches
                # the container digests for the daemon if "use_repo_digest" setting is true
                # or that the image name matches the daemon's image name if "use_repo_digest"
                # is false. The idea is to generally check if the daemon is already using
                # the image we're checking upgrade to.
                if (
                    (self.use_repo_digest and dd.matches_digests(image_info.repo_digests))
                    or (not self.use_repo_digest and dd.matches_image_name(image))
                ):
                    r['up_to_date'].append(dd.name())
                elif dd.daemon_type in CEPH_IMAGE_TYPES:
                    r['needs_update'][dd.name()] = {
                        'current_name': dd.container_image_name,
                        'current_id': dd.container_image_id,
                        'current_version': dd.version,
                    }
                else:
                    r['non_ceph_image_daemons'].append(dd.name())
        if self.use_repo_digest and image_info.repo_digests:
            # FIXME: we assume the first digest is the best one to use
            r['target_digest'] = image_info.repo_digests[0]

        return json.dumps(r, indent=4, sort_keys=True)

    @handle_orch_error
    def upgrade_status(self) -> orchestrator.UpgradeStatusSpec:
        return self.upgrade.upgrade_status()

    @handle_orch_error
    def upgrade_ls(self, image: Optional[str], tags: bool, show_all_versions: Optional[bool]) -> Dict[Any, Any]:
        return self.upgrade.upgrade_ls(image, tags, show_all_versions)

    @handle_orch_error
    def upgrade_start(self, image: str, version: str, daemon_types: Optional[List[str]] = None, host_placement: Optional[str] = None,
                      services: Optional[List[str]] = None, limit: Optional[int] = None,
                      bucket_type: Optional[str] = None, bucket_name: Optional[str] = None) -> str:
        if self.inventory.get_host_with_state("maintenance"):
            raise OrchestratorError("Upgrade aborted - you have host(s) in maintenance state")
        if self.offline_hosts:
            raise OrchestratorError(
                f"Upgrade aborted - Some host(s) are currently offline: {self.offline_hosts}")
        if daemon_types is not None and services is not None:
            raise OrchestratorError('--daemon-types and --services are mutually exclusive')
        if daemon_types is not None:
            # Strip any whitespace around daemon types provided via the CLI so that
            # `--daemon_types "mon, crash"` is treated the same as `--daemon_types "mon,crash"`.
            daemon_types = [dtype.strip() for dtype in daemon_types]
            for dtype in daemon_types:
                if dtype not in utils.SUPPORTED_UPGRADE_DAEMON_TYPE_FILTER_TYPES:
                    raise OrchestratorError(f'Upgrade aborted - Got unexpected daemon type "{dtype}".\n'
                                            f'Viable daemon types for this command are: {utils.SUPPORTED_UPGRADE_DAEMON_TYPE_FILTER_TYPES}')
        if services is not None:
            for service in services:
                if service not in self.spec_store:
                    raise OrchestratorError(f'Upgrade aborted - Got unknown service name "{service}".\n'
                                            f'Known services are: {self.spec_store.all_specs.keys()}')
        hosts: Optional[List[str]] = None
        if host_placement is not None:
            all_hosts = list(self.inventory.all_specs())
            placement = PlacementSpec.from_string(host_placement)
            hosts = placement.filter_matching_hostspecs(all_hosts)
            if not hosts:
                raise OrchestratorError(
                    f'Upgrade aborted - hosts parameter "{host_placement}" provided did not match any hosts')

        if hosts and (bucket_type is not None or bucket_name is not None):
            raise OrchestratorError(
                '--hosts cannot be combined with --crush_bucket_type or --crush_bucket_name')

        if services is not None and (bucket_type is not None or bucket_name is not None):
            raise OrchestratorError(
                '--services cannot be combined with --crush_bucket_type or --crush_bucket_name')

        if limit is not None:
            if limit < 1:
                raise OrchestratorError(
                    f'Upgrade aborted - --limit arg must be a positive integer, not {limit}')

        return self.upgrade.upgrade_start(
            image, version, daemon_types, hosts, services, limit, bucket_type, bucket_name)

    @handle_orch_error
    def upgrade_pause(self) -> str:
        return self.upgrade.upgrade_pause()

    @handle_orch_error
    def upgrade_resume(self) -> str:
        return self.upgrade.upgrade_resume()

    @handle_orch_error
    def upgrade_stop(self) -> str:
        return self.upgrade.upgrade_stop()

    @handle_orch_error
    def update_service(self, service_type: str, service_image: str, image: str) -> List[str]:
        return self.upgrade.update_service(service_type, service_image, image)

    @handle_orch_error
    def replace_device(self,
                       hostname: str,
                       device: str,
                       clear: bool = False,
                       yes_i_really_mean_it: bool = False) -> Any:
        output: str = ''
        hostname = normalize_hostname(hostname)

        self.ceph_volume.lvm_list.get_data(hostname=hostname)

        if clear:
            output = self.ceph_volume.clear_replace_header(hostname, device)
        else:
            osds_to_zap: List[str] = []
            if hostname not in self.inventory:
                raise OrchestratorError(f'{hostname} invalid host.')

            if device not in self.ceph_volume.lvm_list.all_devices():
                raise OrchestratorError(f"{device} doesn't appear to be used for an OSD, not a valid device in {hostname}.")

            device_osd_mapping = self.ceph_volume.lvm_list.device_osd_mapping()
            osds_to_zap = device_osd_mapping[device]['osd_ids']

            if self.ceph_volume.lvm_list.is_shared_device(device):
                if not yes_i_really_mean_it:
                    raise OrchestratorError(f'{device} is a shared device.\n'
                                            f'Replacing {device} implies destroying OSD(s): {osds_to_zap}.\n'
                                            'Please, *be very careful*, this can be a very dangerous operation.\n'
                                            'If you know what you are doing, pass --yes-i-really-mean-it')
            if not self.to_remove_osds.rm_util.safe_to_destroy([int(osd_id) for osd_id in osds_to_zap]):
                raise OrchestratorError(f"Destroying OSD(s) {osds_to_zap} would cause some PGs to be undersized/degraded.\n"
                                        'Refusing to proceed.')
            replace_block: bool = self.ceph_volume.lvm_list.is_block_device(device)
            replace_db: bool = self.ceph_volume.lvm_list.is_db_device(device)
            replace_wal: bool = self.ceph_volume.lvm_list.is_wal_device(device)

            self.remove_osds(list(osds_to_zap),
                             replace_block=replace_block,
                             replace_db=replace_db,
                             replace_wal=replace_wal)

            output = f'Scheduled to destroy osds: {osds_to_zap} and mark {device} as being replaced.'
        return output

    @handle_orch_error
    def remove_osds(self, osd_ids: List[str],
                    replace: bool = False,
                    replace_block: bool = False,
                    replace_db: bool = False,
                    replace_wal: bool = False,
                    force: bool = False,
                    zap: bool = False,
                    no_destroy: bool = False) -> str:
        """
        Takes a list of OSDs and schedules them for removal.
        The function that takes care of the actual removal is
        process_removal_queue().
        """

        daemons: List[orchestrator.DaemonDescription] = self.cache.get_daemons_by_type('osd')
        to_remove_daemons = list()
        for daemon in daemons:
            if daemon.daemon_id in osd_ids:
                to_remove_daemons.append(daemon)
        if not to_remove_daemons:
            return f"Unable to find OSDs: {osd_ids}"

        for daemon in to_remove_daemons:
            assert daemon.daemon_id is not None
            try:
                self.to_remove_osds.enqueue(OSD(osd_id=int(daemon.daemon_id),
                                                replace=replace,
                                                replace_block=replace_block,
                                                replace_db=replace_db,
                                                replace_wal=replace_wal,
                                                force=force,
                                                zap=zap,
                                                no_destroy=no_destroy,
                                                hostname=daemon.hostname,
                                                process_started_at=datetime_now(),
                                                remove_util=self.to_remove_osds.rm_util))
            except NotFoundError:
                return f"Unable to find OSDs: {osd_ids}"

        # trigger the serve loop to initiate the removal
        self._kick_serve_loop()
        warning_zap = "" if zap else ("\nVG/LV for the OSDs won't be zapped (--zap wasn't passed).\n"
                                      "Run the `ceph-volume lvm zap` command with `--destroy`"
                                      " against the VG/LV if you want them to be destroyed.")
        return f"Scheduled OSD(s) for removal.{warning_zap}"

    @handle_orch_error
    def stop_remove_osds(self, osd_ids: List[str]) -> str:
        """
        Stops a `removal` process for a List of OSDs.
        This will revert their weight and remove it from the osds_to_remove queue
        """
        for osd_id in osd_ids:
            try:
                self.to_remove_osds.rm_by_osd_id(int(osd_id))
            except (NotFoundError, KeyError, ValueError):
                return f'Unable to find OSD in the queue: {osd_id}'

        # trigger the serve loop to halt the removal
        self._kick_serve_loop()
        return "Stopped OSD(s) removal"

    @handle_orch_error
    def remove_osds_status(self) -> List[Dict[str, Any]]:
        """
        The CLI call to retrieve an osd removal report
        """
        return self.to_remove_osds.all_osds_status_json()

    @handle_orch_error
    def set_osd_spec(self, service_name: str, osd_ids: List[str]) -> str:
        """
        Update unit.meta, BlueStore bdev label and filesystem osdspec_affinity
        for the given OSDs so that `ceph osd metadata` reflects the new spec.
        """
        if service_name not in self.spec_store:
            raise OrchestratorError(f"Cannot find service '{service_name}' in the inventory. "
                                    "Please try again after applying an OSD service that matches "
                                    "the service name to which you want to attach OSDs.")

        # Verify that service_type is of osd type
        spec = self.spec_store[service_name].spec
        if spec.service_type != 'osd':
            raise OrchestratorError(f"Service '{service_name}' is not an OSD service (type: {spec.service_type}). "
                                    "OSDs can only be assigned to OSD service specs.")

        daemons: List[orchestrator.DaemonDescription] = self.cache.get_daemons_by_type('osd')
        update_osd = defaultdict(list)
        for daemon in daemons:
            if daemon.daemon_id in osd_ids and daemon.hostname:
                update_osd[daemon.hostname].append(daemon.daemon_id)

        if not update_osd:
            raise OrchestratorError(f"Unable to find OSDs: {osd_ids}")

        failed_osds = []
        success_osds = []
        for host in update_osd:
            osds = ",".join(update_osd[host])
            # run cephadm command with all host osds on specific host,
            # if it fails, continue with other hosts
            try:
                with self.async_timeout_handler(host):
                    outs, errs, _code = self.wait_async(
                        CephadmServe(self)._run_cephadm(host,
                                                        cephadmNoImage,
                                                        'update-osd-service',
                                                        ['--service-name', service_name, '--osd-ids', osds]))
                    if _code:
                        self.log.error(f"Failed to update service for {osds} osd. Cephadm error: {errs}")
                        failed_osds.extend(update_osd[host])
                    else:
                        success_osds.extend(update_osd[host])
            except Exception:
                self.log.exception(f"Failed to set service name for {osds}")
                failed_osds.extend(update_osd[host])
            self.cache.invalidate_host_daemons(host)
        self._kick_serve_loop()
        return f"Updated service for osd {','.join(success_osds)}" + (f" and failed for {','.join(failed_osds)}" if failed_osds else "")

    @handle_orch_error
    @host_exists()
    def drain_host(self, hostname: str, force: bool = False, keep_conf_keyring: bool = False, zap_osd_devices: bool = False) -> str:
        """
        Drain all daemons from a host.
        :param host: host name
        """

        # if we drain the last admin host we could end up removing the only instance
        # of the config and keyring and cause issues
        if not force:
            p = PlacementSpec(label=SpecialHostLabels.ADMIN)
            admin_hosts = p.filter_matching_hostspecs(self.inventory.all_specs())
            if len(admin_hosts) == 1 and admin_hosts[0] == hostname:
                raise OrchestratorValidationError(f"Host {hostname} is the last host with the '{SpecialHostLabels.ADMIN}'"
                                                  " label.\nDraining this host could cause the removal"
                                                  " of the last cluster config/keyring managed by cephadm.\n"
                                                  f"It is recommended to add the {SpecialHostLabels.ADMIN} label to another host"
                                                  " before completing this operation.\nIf you're certain this is"
                                                  " what you want rerun this command with --force.")
            # if the user has specified the host we are going to drain
            # explicitly in any service spec, warn the user. Having a
            # drained host listed in a placement provides no value, so
            # they may want to fix it.
            services_matching_drain_host: List[str] = []
            for sname, sspec in self.spec_store.all_specs.items():
                if sspec.placement.hosts and hostname in [h.hostname for h in sspec.placement.hosts]:
                    services_matching_drain_host.append(sname)
            if services_matching_drain_host:
                raise OrchestratorValidationError(f'Host {hostname} was found explicitly listed in the placements '
                                                  f'of services:\n  {services_matching_drain_host}.\nPlease update those '
                                                  'specs to not list this host.\nThis warning can be bypassed with --force')

        self.add_host_label(hostname, '_no_schedule')
        if not keep_conf_keyring:
            self.add_host_label(hostname, SpecialHostLabels.DRAIN_CONF_KEYRING)

        daemons: List[orchestrator.DaemonDescription] = self.cache.get_daemons_by_host(hostname)

        osd_daemons = [d for d in daemons if d.daemon_type == 'osd']
        error_osds = [d.daemon_id for d in osd_daemons
                      if d.status == DaemonDescriptionStatus.error]
        other_osds = [d.daemon_id for d in osd_daemons
                      if d.status != DaemonDescriptionStatus.error]
        if error_osds:
            self.remove_osds(error_osds, zap=zap_osd_devices, force=True)
        if other_osds or not error_osds:
            self.remove_osds(other_osds, zap=zap_osd_devices)

        daemons_table = ""
        daemons_table += "{:<20} {:<15}\n".format("type", "id")
        daemons_table += "{:<20} {:<15}\n".format("-" * 20, "-" * 15)
        for d in daemons:
            daemons_table += "{:<20} {:<15}\n".format(d.daemon_type, d.daemon_id)

        return "Scheduled to remove the following daemons from host '{}'\n{}".format(hostname, daemons_table)

    @handle_orch_error
    @host_exists()
    def stop_drain_host(self, hostname: str) -> str:
        if not self.inventory.has_label(hostname, '_no_schedule'):
            raise OrchestratorValidationError(f'The host {hostname} is currently not draining.')
        self.remove_host_label(hostname, '_no_schedule')
        self.remove_host_label(hostname, SpecialHostLabels.DRAIN_CONF_KEYRING)
        # stop osd removal for the host osds which are in to_remove_osds queue
        osds = [d.daemon_id for d in self.cache.get_daemons_by_type('osd', hostname)]
        self.stop_remove_osds(osds)
        return f'Stopped host drain for {hostname}'

    def trigger_connect_dashboard_rgw(self) -> None:
        self.need_connect_dashboard_rgw = True
        self.event.set()

    @CephadmCLICommand.Read('cephadm get-cluster-version-history')
    def do_get_cluster_version_history(self, show_config: Optional[bool] = False) -> HandleCommandResult:
        '''
        Shows all previous and current cluster versions ordered chronologically
        '''
        out = self.version_tracker.get_cluster_version_history(show_config)
        return HandleCommandResult(stdout=out)

    @CephadmCLICommand.Write('cephadm remove-cluster-version-history')
    def do_remove_cluster_version_history(self, all: Optional[bool] = False, before: Optional[str] = None, after: Optional[str] = None) -> HandleCommandResult:
        '''
        Delete cluster versions stored in history
        '''
        err, msg = self.version_tracker.remove_cluster_version_history(all, before, after)
        kwargs = {'stderr': msg} if err else {'stdout': msg}
        return HandleCommandResult(retval=err, **kwargs)
