import errno
import json
import logging
import time
import traceback
import datetime
import uuid
from dataclasses import dataclass, field, asdict
from typing import TYPE_CHECKING, Optional, Dict, List, Tuple, Any, cast, Set, Union
from cephadm.services.service_registry import service_registry

import orchestrator
from cephadm.image_prepull import (
    PrePullBatchResult,
    UpgradeImagePrePull,
)
from cephadm.registry import Registry
from cephadm.serve import CephadmServe
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec
from cephadm.utils import (
    ceph_release_to_major,
    name_to_config_section,
    CEPH_UPGRADE_ORDER,
    CEPH_TYPES,
    CEPH_IMAGE_TYPES,
    NON_CEPH_IMAGE_TYPES,
    MONITORING_STACK_TYPES,
    GATEWAY_TYPES,
    SERIAL_UPGRADE_DAEMON_TYPES,
    ALL_GATEWAY_TYPES,
    ALLOWED_CIPHERS,
    SERVICE_CIPHER,
    allowed_ciphers_are_aes256k_only,
    auth_allowed_cipher_names_from_mon_map,
    auth_service_cipher_name_from_mon_map,
    SUPPORTED_UPGRADE_DAEMON_TYPE_FILTER_TYPES,
)
from cephadm.ssh import HostConnectionError
from orchestrator import OrchestratorError, DaemonDescription, DaemonDescriptionStatus, daemon_type_to_service
from ceph.cephadm.version_entry import UpgradeStatus
from ceph.deployment.service_spec import NvmeofServiceSpec
from cephadm.services.nvmeof import NvmeofService
from mgr_module import MonCommandFailed

if TYPE_CHECKING:
    from .module import CephadmOrchestrator


logger = logging.getLogger(__name__)

# Underlying mon ok-to-upgrade command supports the following
# OSD upgrade failure domain types relevant for parallelization.
CEPH_ORCH_VALID_OSD_UPGRADE_CRUSH_BUCKETS = frozenset({'rack', 'chassis', 'host'})

# from ceph_fs.h
CEPH_MDSMAP_ALLOW_STANDBY_REPLAY = (1 << 5)
CEPH_MDSMAP_NOT_JOINABLE = (1 << 0)

# Health warnings to mute when upgrade starts and unmute
# when upgrade completes as they could be handled by the
# upgrade process.
#
# Mutes an operator already applied are left alone. Cephadm records
# the warnings it mutes itself and clears only those when the upgrade
# finishes or is stopped, so an existing sticky mute is not removed.
#
# TODO: need a better way to handle these for staggered upgrades
# currently they just disappear and re-appear as each bit of the
# staggered upgrade starts and stops
# mon option that cephadm turns off for the duration of an upgrade, so that
# the daemon restarts of an upgrade are not counted as pool downtime
AVAILABILITY_TRACKING_OPTION = 'enable_availability_tracking'

MID_UPGRADE_MUTED_WARNINGS = [
    'AUTH_INSECURE_KEYS_ALLOWED',
    'AUTH_INSECURE_KEYS_CREATABLE',
    'AUTH_INSECURE_SERVICE_TICKETS',
    'AUTH_INSECURE_CLIENT_KEY_TYPE',
    'AUTH_INSECURE_SERVICE_KEY_TYPE',
    'AUTH_INSECURE_ROTATING_SERVICE_KEY_TYPE'
]

# Minimum x86-64 microarchitecture level required to run the official builds
# of a given major release. Hosts whose CPUs do not support that level will
# crash with SIGILL when running the release's binaries, so upgrades to it
# are blocked while any such host is present. Later majors inherit the
# highest requirement of all earlier entries. Levels are compared against
# the 'cpu_isa_level' host fact gathered by cephadm (e.g. 'x86-64-v2').
UPGRADE_MIN_X86_64_ISA_LEVEL: Dict[int, int] = {
    21: 3,  # umbrella containers/packages are built for x86-64-v3
}


def x86_64_isa_level_to_int(level: Optional[str]) -> Optional[int]:
    """Parse an x86-64 microarchitecture level string (e.g. 'x86-64-v3')
    into its numeric level; return None if missing or unparseable.
    """
    if not isinstance(level, str):
        return None
    prefix = 'x86-64-v'
    if not level.startswith(prefix):
        return None
    try:
        return int(level[len(prefix):])
    except ValueError:
        return None


def health_mute_flags_from_report(health: Any) -> Optional[Dict[str, bool]]:
    """Map muted health-check code to its sticky flag.

    ``None`` means the report has no usable ``mutes`` array. An empty
    dict means nothing is currently muted.
    """
    if not isinstance(health, dict):
        return None
    if 'mutes' in health:
        mutes = health.get('mutes')
    elif isinstance(health.get('health'), dict) and 'mutes' in health['health']:
        mutes = health['health'].get('mutes')
    else:
        return None
    if not isinstance(mutes, list):
        return None
    flags: Dict[str, bool] = {}
    for mute in mutes:
        if not isinstance(mute, dict):
            continue
        code = mute.get('code')
        if isinstance(code, str) and code:
            flags[code] = bool(mute.get('sticky', False))
    return flags


def normalize_image_digest(digest: str, default_registry: str) -> str:
    """
    Normal case:
    >>> normalize_image_digest('ceph/ceph', 'quay.io')
    'quay.io/ceph/ceph'

    No change:
    >>> normalize_image_digest('quay.ceph.io/ceph/ceph', 'quay.io')
    'quay.ceph.io/ceph/ceph'

    >>> normalize_image_digest('quay.io/centos', 'quay.io')
    'quay.io/centos'

    >>> normalize_image_digest('localhost/ceph', 'quay.io')
    'localhost/ceph'
    """
    known_shortnames = [
        'ceph/ceph',
        'ceph/daemon',
        'ceph/daemon-base',
    ]
    for image in known_shortnames:
        if digest.startswith(image):
            return f'{default_registry}/{digest}'
    return digest


def _get_bool_value_from_mon_json(value: Any) -> Optional[bool]:
    """Handle only JSON booleans for ``ok_to_upgrade`` / ``all_osds_upgraded``."""
    if isinstance(value, bool):
        return value
    if value is not None:
        logger.warning('osd ok-to-upgrade: expected boolean, got %s: %r', type(value), value)
    return None


def _get_osd_ids_from_mon_json(value: Any) -> List[int]:
    """
    OSD id list fields from ``osd ok-to-upgrade`` inner JSON.

    Per-element types are not checked: the monitor's ``upgrade_osd_report::dump``
    path emits bare integer arrays for these keys, and the mgr treats that as the
    contract for this command.
    """
    if isinstance(value, list):
        return list(value)
    if value is not None:
        logger.warning(
            'osd ok-to-upgrade: expected list of osd ids, got %s: %r',
            type(value),
            value,
        )
    return []


@dataclass(frozen=True)
class OkToUpgradeMonReport:
    """
    Normalized view of the inner mon JSON for osd ok-to-upgrade after
    parse_ok_to_upgrade_mon_json unwraps the top-level ok_to_upgrade object.

    Field names match the keys in the inner report object from the mon JSON.
    ok_to_upgrade: : JSON bool; True if mon found a safe batch of OSDs to upgrade.
    all_osds_upgraded: : JSON bool; True if every bucket OSD already on target ceph_version.
    osds_ok_to_upgrade: List[int] : OSD ids safe to upgrade this step
    osds_in_crush_bucket: List[int] : OSD ids under the named CRUSH bucket
    osds_upgraded: List[int] : OSD ids already matching target ceph_version_short in metadata.
    bad_no_version: List[int] : OSD ids with missing ceph_version_short in mgr metadata.
    """

    ok_to_upgrade: Optional[bool]
    all_osds_upgraded: Optional[bool]
    osds_ok_to_upgrade: List[int] = field(default_factory=list)
    osds_in_crush_bucket: List[int] = field(default_factory=list)
    osds_upgraded: List[int] = field(default_factory=list)
    bad_no_version: List[int] = field(default_factory=list)

    @classmethod
    def from_parsed_body(cls, body: Any) -> 'OkToUpgradeMonReport':
        if not isinstance(body, dict):
            raise ValueError(
                f'osd ok-to-upgrade: expected JSON object after unwrap, got {type(body)!r}')
        b = dict(body)
        return cls(
            ok_to_upgrade=_get_bool_value_from_mon_json(b.get('ok_to_upgrade')),
            all_osds_upgraded=_get_bool_value_from_mon_json(b.get('all_osds_upgraded')),
            osds_ok_to_upgrade=_get_osd_ids_from_mon_json(b.get('osds_ok_to_upgrade')),
            osds_in_crush_bucket=_get_osd_ids_from_mon_json(b.get('osds_in_crush_bucket')),
            osds_upgraded=_get_osd_ids_from_mon_json(b.get('osds_upgraded')),
            bad_no_version=_get_osd_ids_from_mon_json(b.get('bad_no_version')),
        )

    def mon_resp_as_dict(self) -> Dict[str, Any]:
        return asdict(self)


def parse_ok_to_upgrade_mon_json(out: str) -> dict:
    """
    Parse mon JSON from ``osd ok-to-upgrade``.
    osd ok-to-upgrade implementation in DaemonServer.cc dumps the response
    as a top-level boolean object with the inner report object as the key-values

    """
    parsed = json.loads(out)
    nested_ok_report = parsed.get('ok_to_upgrade')
    if isinstance(nested_ok_report, dict):
        return nested_ok_report
    return parsed


def request_osd_ok_to_upgrade_report(
    mgr: "CephadmOrchestrator",
    crush_bucket: str,
    ceph_version_short: str,
    max_osds: int,
) -> OkToUpgradeMonReport:
    """
    Send ``osd ok-to-upgrade`` to the monitor.

    *ceph_version_short* must be the **inspected** short token from the target
    image's ``ceph version …`` line (same as ``upgrade_state.target_version``
    after the first pull in ``_do_upgrade``). It is not necessarily the same
    string as CLI ``--ceph-version`` (e.g. tag ``18.2.1`` vs build suffix).
    """
    cmd: Dict[str, Any] = {
        'prefix': 'osd ok-to-upgrade',
        'crush_bucket': crush_bucket,
        'ceph_version': ceph_version_short,
        'max': max_osds,
    }
    _return_code, mon_out, _stderr = mgr.check_mon_command(cmd)
    body = parse_ok_to_upgrade_mon_json(mon_out)
    report = OkToUpgradeMonReport.from_parsed_body(body)
    logger.debug(
        'Upgrade: osd ok-to-upgrade mon response: requested max=%s crush_bucket=%r '
        'ceph_version=%r ok_to_upgrade=%s all_osds_upgraded=%s osds_ok_to_upgrade=%s '
        'osds_in_crush_bucket=%s osds_upgraded=%s bad_no_version=%s',
        max_osds,
        crush_bucket,
        ceph_version_short,
        report.ok_to_upgrade,
        report.all_osds_upgraded,
        report.osds_ok_to_upgrade,
        report.osds_in_crush_bucket,
        report.osds_upgraded,
        report.bad_no_version,
    )
    return report


def _short_ceph_version(version: Optional[str]) -> Optional[str]:
    if not version:
        return None
    if version.startswith('ceph version'):
        parts = version.split(' ')
        if len(parts) >= 3 and parts[2]:
            return parts[2]
        return None
    return version


class UpgradeState:
    def __init__(self,
                 target_name: str,
                 progress_id: str,
                 target_id: Optional[str] = None,
                 target_digests: Optional[List[str]] = None,
                 target_version: Optional[str] = None,
                 error: Optional[str] = None,
                 paused: Optional[bool] = None,
                 fail_fs: bool = False,
                 fs_original_max_mds: Optional[Dict[str, int]] = None,
                 fs_original_allow_standby_replay: Optional[Dict[str, bool]] = None,
                 daemon_types: Optional[List[str]] = None,
                 hosts: Optional[List[str]] = None,
                 services: Optional[List[str]] = None,
                 total_count: Optional[int] = None,
                 remaining_count: Optional[int] = None,
                 crush_bucket_type: Optional[str] = None,
                 # Single bucket name specified with crush bucket type and name.
                 crush_bucket_name: Optional[str] = None,
                 # Ordered list of bucket names for crush bucket type auto-iterate.
                 crush_iterative_bucket_names: Optional[List[str]] = None,
                 noautoscale_set: Optional[bool] = False,
                 prior_autoscale: Optional[bool] = True,
                 rotated_mgr_mon_auth_key_daemons: Optional[List[str]] = None,
                 has_set_cephx_allowed_ciphers: Optional[bool] = False,
                 health_warnings_muted: Optional[bool] = False,
                 health_warnings_mute_skipped: Optional[bool] = False,
                 health_warnings_muted_by_upgrade: Optional[List[str]] = None,
                 target_image_pre_pull_hosts: Optional[List[str]] = None,
                 availability_tracking_disabled: Optional[bool] = False,
                 availability_tracking_skipped: Optional[bool] = False,
                 availability_tracking_prior_value: Optional[str] = None,
                 ):

        self._target_name: str = target_name  # Use CephadmUpgrade.target_image instead.
        self.progress_id: str = progress_id
        self.target_id: Optional[str] = target_id
        self.target_digests: Optional[List[str]] = target_digests
        self.target_version: Optional[str] = target_version
        self.error: Optional[str] = error
        self.paused: bool = paused or False
        self.fs_original_max_mds: Optional[Dict[str, int]] = fs_original_max_mds
        self.fs_original_allow_standby_replay: Optional[Dict[str,
                                                             bool]] = fs_original_allow_standby_replay
        self.fail_fs = fail_fs
        self.daemon_types = daemon_types
        self.hosts = hosts
        self.services = services
        self.total_count = total_count
        self.remaining_count = remaining_count
        self.crush_bucket_type = crush_bucket_type
        # Current bucket being upgraded (single-bucket or current item in auto-iterate).
        self.crush_bucket_name = crush_bucket_name
        # Frozen auto-iterate queue for bucket type auto-iterate. None means
        # single-bucket mode (explicit name) or no CRUSH bucket scope.
        # Persisted so mgr failover resumes the queue from the last bucket.
        self.crush_iterative_bucket_names = crush_iterative_bucket_names
        self.noautoscale_set = noautoscale_set
        self.prior_autoscale = prior_autoscale
        self.rotated_mgr_mon_auth_key_daemons = rotated_mgr_mon_auth_key_daemons
        self.has_set_cephx_allowed_ciphers = has_set_cephx_allowed_ciphers
        self.health_warnings_muted = health_warnings_muted
        # set when the mutes were deliberately not applied, so the decision is
        # made once per upgrade rather than on every _do_upgrade pass
        self.health_warnings_mute_skipped = health_warnings_mute_skipped
        # Warnings this upgrade muted. None means the upgrade started
        # before that list was stored, so every mid-upgrade mute is cleared.
        self.health_warnings_muted_by_upgrade = health_warnings_muted_by_upgrade
        self.target_image_pre_pull_hosts = list(target_image_pre_pull_hosts or [])
        # True while this upgrade holds enable_availability_tracking off.
        # Stored, so that a new mgr does not record its own 'false' as the
        # value to restore.
        self.availability_tracking_disabled = availability_tracking_disabled
        # set when tracking was found off (or is kept on by the operator), so
        # the decision is made once per upgrade
        self.availability_tracking_skipped = availability_tracking_skipped
        # mon section value before the upgrade; None means there was no mon
        # section entry, and the restore removes the entry
        self.availability_tracking_prior_value = availability_tracking_prior_value

    def to_json(self) -> dict:
        return {
            'target_name': self._target_name,
            'progress_id': self.progress_id,
            'target_id': self.target_id,
            'target_digests': self.target_digests,
            'target_version': self.target_version,
            'fail_fs': self.fail_fs,
            'fs_original_max_mds': self.fs_original_max_mds,
            'fs_original_allow_standby_replay': self.fs_original_allow_standby_replay,
            'error': self.error,
            'paused': self.paused,
            'daemon_types': self.daemon_types,
            'hosts': self.hosts,
            'services': self.services,
            'total_count': self.total_count,
            'remaining_count': self.remaining_count,
            'crush_bucket_type': self.crush_bucket_type,
            'crush_bucket_name': self.crush_bucket_name,
            'crush_iterative_bucket_names': self.crush_iterative_bucket_names,
            'noautoscale_set': self.noautoscale_set,
            'prior_autoscale': self.prior_autoscale,
            'rotated_mgr_mon_auth_key_daemons': self.rotated_mgr_mon_auth_key_daemons,
            'has_set_cephx_allowed_ciphers': self.has_set_cephx_allowed_ciphers,
            'health_warnings_muted': self.health_warnings_muted,
            'health_warnings_mute_skipped': self.health_warnings_mute_skipped,
            'health_warnings_muted_by_upgrade': self.health_warnings_muted_by_upgrade,
            'target_image_pre_pull_hosts': self.target_image_pre_pull_hosts,
            'availability_tracking_disabled': self.availability_tracking_disabled,
            'availability_tracking_skipped': self.availability_tracking_skipped,
            'availability_tracking_prior_value': self.availability_tracking_prior_value,
        }

    @classmethod
    def from_json(cls, data: dict) -> Optional['UpgradeState']:
        valid_params = UpgradeState.__init__.__code__.co_varnames
        if data:
            c = {k: v for k, v in data.items() if k in valid_params}
            if 'repo_digest' in c:
                c['target_digests'] = [c.pop('repo_digest')]
            return cls(**c)
        else:
            return None


class CephadmUpgrade:
    UPGRADE_ERRORS = [
        'UPGRADE_NO_STANDBY_MGR',
        'UPGRADE_FAILED_PULL',
        'UPGRADE_REDEPLOY_DAEMON',
        'UPGRADE_BAD_TARGET_VERSION',
        'UPGRADE_EXCEPTION',
        'UPGRADE_OFFLINE_HOST',
        'UPGRADE_INVALID_CRUSH_BUCKET',
        'UPGRADE_INCOMPATIBLE_BUCKET_TYPE',
        'UPGRADE_BAD_ARGUMENTS',
        'UPGRADE_OSD_NO_VERSION',
        'UPGRADE_KEY_ROTATION',
        'UPGRADE_INCOMPATIBLE_HOST_CPU'
    ]

    def __init__(self, mgr: "CephadmOrchestrator"):
        self.mgr = mgr

        t = self.mgr.get_store('upgrade_state')
        if t:
            self.upgrade_state: Optional[UpgradeState] = UpgradeState.from_json(json.loads(t))
        else:
            self.upgrade_state = None
        self.upgrade_info_str: str = ''
        # Set during _to_upgrade when last osd ok-to-upgrade reported all bucket OSDs
        # on target version (all_osds_upgraded=True). For OSDs still in need_upgrade for an
        # image/digest mismatch, this helps the code fall back to ok-to-stop for
        # per-daemon PG safety.
        self._ok_to_upgrade_all_osds_upgraded: bool = False
        # osd.<id> names under the upgrade CRUSH bucket from the last osd ok-to-upgrade
        # report (``osds_in_crush_bucket``). Used so ok-to-stop ``known`` (cluster-wide)
        # cannot schedule OSDs outside the bucket.
        self._ok_to_upgrade_osds_in_crush_bucket: Optional[Set[str]] = None
        self._logged_health_mute_read_failure = False
        self._logged_availability_tracking_failure = False
        self._nvmeof_disabled_daemons: Set[str] = set()
        self.image_prepull = UpgradeImagePrePull(self)

    @property
    def target_image(self) -> str:
        assert self.upgrade_state
        if not self.mgr.use_repo_digest:
            return self.upgrade_state._target_name
        if not self.upgrade_state.target_digests:
            return self.upgrade_state._target_name

        # FIXME: we assume the first digest is the best one to use
        return self.upgrade_state.target_digests[0]

    def _announce_target(self, target_version: str,
                         target_digests: Optional[List[str]]) -> None:
        (target_major, _) = target_version.split('.', 1)
        target_major_name = self.mgr.lookup_release_name(int(target_major))
        logger.info('Upgrade: Target is version %s (%s)' % (
            target_version, target_major_name))
        logger.info('Upgrade: Target container is %s, digests %s' % (
            self.target_image, target_digests))

    def _upgrade_status_osd_bucket_scope_active(self) -> bool:
        """True when upgrade state selects OSD bucket scope"""
        st = self.upgrade_state
        return bool(st and st.crush_bucket_name and st.crush_bucket_type)

    def upgrade_status(self) -> orchestrator.UpgradeStatusSpec:
        r = orchestrator.UpgradeStatusSpec()
        if self.upgrade_state:
            r.target_image = self.target_image
            r.in_progress = True
            r.progress, r.services_complete = self._get_upgrade_info()
            r.is_paused = self.upgrade_state.paused

            osd_bucket_scope = self._upgrade_status_osd_bucket_scope_active()
            if self.upgrade_state.daemon_types is not None:
                daemon_types = self.upgrade_state.daemon_types
                which_str = f'Upgrading daemons of type(s) {",".join(daemon_types)}'
                types_norm = [(dt or '').strip().lower() for dt in daemon_types]
                if osd_bucket_scope and 'osd' in types_norm:
                    which_str += ' (OSDs in bucket scope)'
                if self.upgrade_state.hosts is not None:
                    which_str += f' on host(s) {",".join(self.upgrade_state.hosts)}'
            elif self.upgrade_state.services is not None:
                which_str = f'Upgrading daemons in service(s) {",".join(self.upgrade_state.services)}'
                if self.upgrade_state.hosts is not None:
                    which_str += f' on host(s) {",".join(self.upgrade_state.hosts)}'
            elif self.upgrade_state.hosts is not None:
                which_str = f'Upgrading all daemons on host(s) {",".join(self.upgrade_state.hosts)}'
            else:
                which_str = 'Upgrading all daemon types on all hosts'
            if self.upgrade_state.total_count is not None and self.upgrade_state.remaining_count is not None:
                which_str += f'. Upgrade limited to {self.upgrade_state.total_count} daemons ({self.upgrade_state.remaining_count} remaining).'
            r.which = which_str

            # accessing self.upgrade_info_str will throw an exception if it
            # has not been set in _do_upgrade yet
            try:
                r.message = self.upgrade_info_str
            except AttributeError:
                pass
            if self.upgrade_state.error:
                r.message = 'Error: ' + self.upgrade_state.error
            elif self.upgrade_state.paused:
                r.message = 'Upgrade paused'
        return r

    def _get_upgrade_info(self) -> Tuple[str, List[str]]:
        if not self.upgrade_state or not self.upgrade_state.target_digests:
            return '', []

        daemons = self._get_filtered_daemons()

        if any(not d.container_image_digests for d in daemons if d.daemon_type == 'mgr'):
            return '', []

        completed_daemons = []
        for d in daemons:
            if not d.daemon_type:
                continue
            if d.daemon_type in NON_CEPH_IMAGE_TYPES:
                upgraded = any(dig in self.upgrade_state.target_digests
                               for dig in (d.deployed_by or []))
            else:
                upgraded = any(dig in self.upgrade_state.target_digests
                               for dig in (d.container_image_digests or []))
            completed_daemons.append((d.daemon_type, upgraded))

        done = len([True for completion in completed_daemons if completion[1]])

        completed_types = list(set([completion[0] for completion in completed_daemons if all(
            c[1] for c in completed_daemons if c[0] == completion[0])]))

        return '%s/%s daemons upgraded' % (done, len(daemons)), completed_types

    def _get_filtered_daemons(self) -> List[DaemonDescription]:
        # Return the set of daemons set to be upgraded with out current
        # filtering parameters (or all daemons in upgrade order if no filtering
        # parameter are set).
        assert self.upgrade_state is not None
        if self._upgrade_uses_ok_to_upgrade_for_osds():
            logger.debug(
                f'Filtering OSD daemons to upgrade in CRUSH bucket '
                f'{self.upgrade_state.crush_bucket_type}='
                f'{self.upgrade_state.crush_bucket_name!r}')
            daemons = self._get_bucket_scoped_osd_daemons()
        elif self.upgrade_state.daemon_types is not None:
            logger.debug(
                f'Filtering daemons to upgrade by daemon types: {self.upgrade_state.daemon_types}')
            daemons = [d for d in self.mgr.cache.get_daemons(
            ) if d.daemon_type in self.upgrade_state.daemon_types]
        elif self.upgrade_state.services is not None:
            logger.debug(
                f'Filtering daemons to upgrade by services: {self.upgrade_state.services}')
            daemons = []
            for service in self.upgrade_state.services:
                daemons += self.mgr.cache.get_daemons_by_service(service)
        else:
            daemons = [d for d in self.mgr.cache.get_daemons(
            ) if d.daemon_type in CEPH_UPGRADE_ORDER]
        if self.upgrade_state.hosts is not None:
            logger.debug(
                f'Filtering daemons to upgrade by hosts: {self.upgrade_state.hosts}')
            daemons = [d for d in daemons if d.hostname in self.upgrade_state.hosts]
        return daemons

    def _get_bucket_scoped_osd_daemons(self) -> List[DaemonDescription]:
        assert self.upgrade_state is not None
        bset = self._get_osds_in_crush_bucket_names()

        if bset is None:
            logger.warning(
                'Upgrade: could not determine OSDs in CRUSH bucket %r, '
                'returning empty daemon list',
                self.upgrade_state.crush_bucket_name)
            return []

        if not bset:
            logger.info(
                'Upgrade: CRUSH bucket %r contains no OSDs',
                self.upgrade_state.crush_bucket_name)
            return []

        return [
            d for d in self.mgr.cache.get_daemons()
            if d.daemon_type == 'osd' and d.name() in bset]

    def _get_osds_in_crush_bucket_names(self) -> Optional[Set[str]]:
        """
        Return ``osd.<id>`` names for OSDs under the upgrade CRUSH bucket.
        """
        # Return the cached value if it exists from an earlier ok-to-upgrade batch
        if self._ok_to_upgrade_osds_in_crush_bucket is not None:
            return self._ok_to_upgrade_osds_in_crush_bucket

        # Otherwise, refresh the cache using ok-to-upgrade with max_osds=0
        if self._refresh_osds_in_crush_bucket_for_upgrade_status():
            return self._ok_to_upgrade_osds_in_crush_bucket
        return None

    def _refresh_osds_in_crush_bucket_for_upgrade_status(self) -> bool:
        """
        Populate bucket OSD cache for upgrade status using ``osd ok-to-upgrade``
        with max_osds=0.
        """
        assert self.upgrade_state is not None

        if not self._upgrade_uses_ok_to_upgrade_for_osds():
            return False

        crush_bucket_name = self.upgrade_state.crush_bucket_name
        target_version_short = self.upgrade_state.target_version

        if not crush_bucket_name or not target_version_short:
            return False
        try:
            ok_to_upgrade_report = request_osd_ok_to_upgrade_report(
                self.mgr,
                crush_bucket_name,
                target_version_short,
                max_osds=0,
            )
        except (json.JSONDecodeError, MonCommandFailed) as err:
            logger.debug(
                'Upgrade: could not refresh osds_in_crush_bucket for upgrade status: %s',
                err)
            return False
        self._cache_osds_in_crush_bucket_from_ok_to_upgrade_report(
            ok_to_upgrade_report)
        return self._ok_to_upgrade_osds_in_crush_bucket is not None

    def _get_current_version(self) -> Tuple[int, int, str]:
        current_version = self.mgr.version.split('ceph version ')[1]
        (current_major, current_minor, _) = current_version.split('-')[0].split('.', 2)
        return (int(current_major), int(current_minor), current_version)

    def _check_target_version(self, version: str) -> Optional[str]:
        try:
            v = version.split('.', 2)
            (major, minor) = (int(v[0]), int(v[1]))
            assert minor >= 0
            # patch might be a number or {number}-g{sha1}
        except ValueError:
            return 'version must be in the form X.Y.Z (e.g., 15.2.3)'
        if major < 15 or (major == 15 and minor < 2):
            return 'cephadm only supports octopus (15.2.0) or later'

        # to far a jump?
        (current_major, current_minor, current_version) = self._get_current_version()
        if current_major < major - 2:
            return f'ceph can only upgrade 1 or 2 major versions at a time; {current_version} -> {version} is too big a jump'
        if current_major > major:
            return f'ceph cannot downgrade major versions (from {current_version} to {version})'
        if current_major == major:
            if current_minor > minor:
                return f'ceph cannot downgrade to a {"rc" if minor == 1 else "dev"} release'

        # check mon min
        monmap = self.mgr.get("mon_map")
        mon_min = monmap.get("min_mon_release", 0)
        if mon_min < major - 2:
            return f'min_mon_release ({mon_min}) < target {major} - 2; first complete an upgrade to an earlier release'

        # check osd min
        osdmap = self.mgr.get("osd_map")
        osd_min_name = osdmap.get("require_osd_release", "argonaut")
        osd_min = ceph_release_to_major(osd_min_name)
        if osd_min < major - 2:
            return f'require_osd_release ({osd_min_name} or {osd_min}) < target {major} - 2; first complete an upgrade to an earlier release'

        return None

    def check_host_cpu_isa_level(self, target_version: str,
                                 hosts: Optional[List[str]] = None) -> List[str]:
        """Verify host CPUs can run the binaries of the target release.

        Returns one error string per host whose CPU does not support the
        x86-64 microarchitecture level the target release's official builds
        are compiled for. Hosts whose ISA level is unknown (no facts yet,
        non-x86 architecture, or a pre-existing cephadm that does not gather
        the 'cpu_isa_level' fact) are skipped. An empty list means no
        incompatibility was detected.
        """
        if not self.mgr.upgrade_cpu_isa_check:
            return []
        try:
            target_major = int(target_version.split('.', 1)[0])
        except ValueError:
            return []
        required = max((level for major, level in UPGRADE_MIN_X86_64_ISA_LEVEL.items()
                        if target_major >= major), default=None)
        if required is None:
            return []
        errors: List[str] = []
        for host in sorted(self.mgr.inventory.keys()):
            if hosts is not None and host not in hosts:
                continue
            facts = self.mgr.cache.get_facts(host)
            host_level = x86_64_isa_level_to_int(facts.get('cpu_isa_level'))
            if host_level is not None and host_level < required:
                cpu_model = facts.get('cpu_model', 'unknown CPU')
                errors.append(
                    f'host {host} ({cpu_model}) only supports '
                    f'{facts.get("cpu_isa_level")}, but ceph {target_major}.x '
                    f'requires a CPU supporting x86-64-v{required}')
        return errors

    def _host_cpu_isa_error_detail(self, errors: List[str]) -> List[str]:
        return errors + [
            'Running ceph on these hosts would crash with an illegal '
            'instruction (SIGILL) error. Replace or remove the hosts before '
            'upgrading, or, if you are using custom-built images targeting '
            'an older CPU generation, disable this check with '
            "'ceph config set mgr mgr/cephadm/upgrade_cpu_isa_check false'"
        ]

    def upgrade_ls(self, image: Optional[str], tags: bool, show_all_versions: Optional[bool]) -> Dict:
        if not image:
            image = self.mgr.container_image_base
        reg_name, bare_image = image.split('/', 1)
        if ':' in bare_image:
            # for our purposes, we don't want to use the tag here
            bare_image = bare_image.split(':')[0]
        reg = Registry(reg_name)
        (current_major, current_minor, _) = self._get_current_version()
        versions = []
        r: Dict[Any, Any] = {
            "image": image,
            "registry": reg_name,
            "bare_image": bare_image,
        }

        try:
            ls = reg.get_tags(bare_image)
        except ValueError as e:
            raise OrchestratorError(f'{e}')
        if not tags:
            for t in ls:
                if t[0] != 'v':
                    continue
                v = t[1:].split('.')
                if len(v) != 3:
                    continue
                if '-' in v[2]:
                    continue
                v_major = int(v[0])
                v_minor = int(v[1])
                candidate_version = (v_major > current_major
                                     or (v_major == current_major and v_minor >= current_minor))
                if show_all_versions or candidate_version:
                    versions.append('.'.join(v))
            r["versions"] = sorted(
                versions,
                key=lambda k: list(map(int, k.split('.'))),
                reverse=True
            )
        else:
            r["tags"] = sorted(ls)
        return r

    def _validate_bucket_upgrade_options(
        self,
        crush_bucket_type: Optional[str],
        crush_bucket_name: Optional[str],
        daemon_types: Optional[List[str]],
    ) -> None:
        # Validates syntax only. Bucket existence for an explicit name is still
        # confirmed by the monitor's osd ok-to-upgrade. When only type is given,
        # bucket names are discovered from osd_map_tree at upgrade_start.
        if crush_bucket_type is None and crush_bucket_name is None:
            return

        bucket_type = (crush_bucket_type or '').strip().lower()
        bucket_name = (crush_bucket_name or '').strip()

        if bucket_name and not bucket_type:
            raise OrchestratorError(
                '--crush_bucket_name requires --crush_bucket_type')

        if bucket_type not in CEPH_ORCH_VALID_OSD_UPGRADE_CRUSH_BUCKETS:
            allowed = ', '.join(sorted(CEPH_ORCH_VALID_OSD_UPGRADE_CRUSH_BUCKETS))
            raise OrchestratorError(
                f'Supported bucket types for OSD upgrade are: {allowed} (specified: {crush_bucket_type!r})')

        # Name is optional: type-only means auto-iterate all buckets of that type.
        if bucket_name:
            single_bucket_name = (
                ',' not in bucket_name
                and len(bucket_name.split()) == 1
                and bool(bucket_name)
            )
            if not single_bucket_name:
                raise OrchestratorError(
                    'Invalid --crush_bucket_name: use a single name token without commas')

        osd_only = (
            daemon_types is not None
            and len(daemon_types) == 1
            and (daemon_types[0] or '').strip().lower() == 'osd'
        )
        if not osd_only:
            raise OrchestratorError(
                'Bucket parameters for OSD upgrade require --daemon-types to be "osd"')

    def _list_crush_bucket_names_of_type(self, bucket_type: str) -> List[str]:
        """
        Discover CRUSH bucket names of the given type from osd_map_tree.

        Order follows the CRUSH tree dump (same source as ``ceph osd tree``).
        """
        tree = self.mgr.get('osd_map_tree') or {}
        nodes = tree.get('nodes') or []
        bucket_names: List[str] = []
        for node in nodes:
            if not isinstance(node, dict):
                continue
            if node.get('type') != bucket_type:
                continue
            name = node.get('name')
            if isinstance(name, str) and name:
                bucket_names.append(name)
        # A bucket can be linked under more than one parent (e.g. the same
        # host bucket referenced from two roots), so de-duplicate while
        # preserving first-seen order.
        bucket_names = list(dict.fromkeys(bucket_names))
        logger.info(
            'Upgrade: Found %s CRUSH bucket(s) of type %r: %s',
            len(bucket_names),
            bucket_type,
            bucket_names,
        )
        return bucket_names

    @staticmethod
    def is_mon_error_for_empty_bucket(err: MonCommandFailed) -> bool:
        """
        ``osd ok-to-upgrade`` ENOENT: the crush_bucket exists but currently
        has no OSDs under it.
        """
        msg = str(err)
        # Check retval with word boundaries to avoid substring matches
        if not (f'retval: {-errno.ENOENT}\n' in msg or msg.endswith(f'retval: {-errno.ENOENT}')):
            return False
        return 'no osds found in crush bucket' in msg or 'has no children' in msg

    def _should_skip_cephx_health_mutes(self) -> bool:
        """Checked before muting: on a cluster that is already fully on aes256k the
        upgrade has no insecure auth state to fix, so muting only produces a
        misleading '(muted: AUTH_INSECURE_*)' line in ceph -s. Note the mutes are
        sticky, so they are listed whether or not the alert is actually raised.
        """
        mon_map = self.mgr.get('mon_map')
        # mons predating the cephx cipher settings report neither field, which
        # leaves no names to compare and correctly reads as 'not secure yet'
        if not allowed_ciphers_are_aes256k_only(auth_allowed_cipher_names_from_mon_map(mon_map)):
            return False
        # mons issuing service tickets under an insecure cipher raise
        # AUTH_INSECURE_SERVICE_TICKETS, so read the setting rather than
        # relying on the mons having already published that check
        if auth_service_cipher_name_from_mon_map(mon_map) != SERVICE_CIPHER:
            return False
        try:
            health_checks = json.loads(self.mgr.get('health')['json']).get('checks', {})
        except Exception as e:
            logger.error('Upgrade: could not read health checks (%s), assuming insecure cephx state', e)
            return False
        # ciphers are secure but an entity may still hold an insecure key that
        # the upgrade is going to rotate for us
        return not any(w in health_checks for w in MID_UPGRADE_MUTED_WARNINGS)

    def _current_health_mute_flags(self) -> Optional[Dict[str, bool]]:
        """Return code -> sticky for mutes currently set on the cluster.

        ``None`` means the current mutes could not be read. Callers must
        not add or remove mutes in that case.
        """
        try:
            _, out, _ = self.mgr.check_mon_command({
                'prefix': 'health',
                'format': 'json',
            })
            health = json.loads(out)
        except Exception as e:
            self._log_health_mute_read_failure(str(e))
            return None
        flags = health_mute_flags_from_report(health)
        if flags is None:
            self._log_health_mute_read_failure('health report has no mutes array')
        return flags

    def _log_health_mute_read_failure(self, reason: str) -> None:
        # _do_upgrade retries until this succeeds, so log the first failure
        # loudly and keep later ones quiet.
        message = 'Failed to read health mutes before changing them for upgrade: %s'
        if self._logged_health_mute_read_failure:
            self.mgr.log.debug(message, reason)
            return
        self._logged_health_mute_read_failure = True
        self.mgr.log.error(message, reason)

    def _mute_upgrade_related_health_warnings(self) -> Optional[bool]:
        """Mute the upgrade warnings the operator has not already muted.

        Returns True when the mute pass ran, False when muting was
        skipped because the cluster's cephx state is already secure and
        None when the mutes currently set on the cluster could not be
        read -- no mute is changed in that case and the caller should
        retry on its next pass.
        """
        if self._should_skip_cephx_health_mutes():
            logger.info(
                'Upgrade: cephx keys and ciphers are already secure, not muting auth health warnings'
            )
            return False
        already_muted = self._current_health_mute_flags()
        if already_muted is None:
            return None
        to_mute: List[str] = []
        for health_warning_name in MID_UPGRADE_MUTED_WARNINGS:
            if health_warning_name in already_muted:
                self.mgr.log.info(
                    'Leaving existing mute for %s (sticky=%s) in place during upgrade',
                    health_warning_name, already_muted[health_warning_name])
                continue
            to_mute.append(health_warning_name)
        if self.upgrade_state is not None:
            self.upgrade_state.health_warnings_muted_by_upgrade = list(to_mute)
        muted: List[str] = []
        for health_warning_name in to_mute:
            try:
                self.mgr.log.info(
                    'Muting %s warning for the duration of the upgrade',
                    health_warning_name)
                self.mgr.check_mon_command({
                    'prefix': 'health mute',
                    'code': health_warning_name,
                    'sticky': True,
                })
            except Exception as e:
                self.mgr.log.error(
                    f'Failed to mute health warning {health_warning_name} during upgrade: {str(e)}'
                )
            else:
                muted.append(health_warning_name)
        if self.upgrade_state is not None and muted != to_mute:
            self.upgrade_state.health_warnings_muted_by_upgrade = muted
        return True

    def _ensure_upgrade_health_mutes(self) -> None:
        """Mute upgrade warnings that the operator has not already muted.

        The list of warnings muted by the upgrade is recorded on the
        upgrade state, so only those mutes are cleared when the upgrade
        finishes or is stopped and operator-set mutes survive it.
        """
        assert self.upgrade_state
        if (self.upgrade_state.health_warnings_muted
                or self.upgrade_state.health_warnings_mute_skipped):
            return
        ret = self._mute_upgrade_related_health_warnings()
        if ret is None:
            # the mutes currently set could not be read; retry on the
            # next pass through _do_upgrade
            return
        if ret:
            self.upgrade_state.health_warnings_muted = True
        else:
            self.upgrade_state.health_warnings_mute_skipped = True
        self._save_upgrade_state()

    def _warnings_muted_by_this_upgrade(self) -> List[str]:
        assert self.upgrade_state
        recorded = self.upgrade_state.health_warnings_muted_by_upgrade
        if not isinstance(recorded, list):
            # Upgrade began before the added mutes were recorded.
            return list(MID_UPGRADE_MUTED_WARNINGS)
        return [code for code in recorded if isinstance(code, str)]

    def _unmute_upgrade_related_health_warnings(self) -> None:
        for health_warning_name in self._warnings_muted_by_this_upgrade():
            try:
                self.mgr.log.info(
                    'Unmuting %s warning as upgrade is completed or has been stopped',
                    health_warning_name)
                self.mgr.check_mon_command({
                    'prefix': 'health unmute',
                    'code': health_warning_name,
                })
            except Exception as e:
                self.mgr.log.error(
                    f'Failed to unmute health warning {health_warning_name} after upgrade: {str(e)}'
                )

    def _log_availability_tracking_failure(self, message: str, *args: Any) -> None:
        # _do_upgrade retries on every pass, so log the first failure as an
        # error and later ones at debug level
        if self._logged_availability_tracking_failure:
            self.mgr.log.debug(message, *args)
            return
        self._logged_availability_tracking_failure = True
        self.mgr.log.error(message, *args)

    def _availability_tracking_mon_value(self) -> Optional[str]:
        """Return the value set for the mon section, or None if not set.

        Only an entry without a mask counts: that is the entry that this
        upgrade sets and removes.
        """
        _, out, _ = self.mgr.check_mon_command({
            'prefix': 'config dump',
            'format': 'json',
        })
        for entry in json.loads(out):
            if (entry.get('section') == 'mon'
                    and entry.get('name') == AVAILABILITY_TRACKING_OPTION
                    and not entry.get('mask')):
                return str(entry.get('value'))
        return None

    def _ensure_availability_tracking_disabled(self) -> None:
        """Turn pool availability tracking off for the duration of the upgrade.

        The daemon restarts of an upgrade are planned, so they must not be
        counted as pool downtime. This runs on every pass of _do_upgrade, so
        a mgr that takes over an upgrade started by an older mgr also turns
        tracking off before it upgrades the mons and OSDs.
        """
        assert self.upgrade_state
        if (self.upgrade_state.availability_tracking_disabled
                or self.upgrade_state.availability_tracking_skipped):
            return
        if self.mgr.availability_tracking_during_upgrade:
            logger.info('Upgrade: mgr/cephadm/availability_tracking_during_upgrade is true, '
                        'leaving pool availability tracking as it is')
            self.upgrade_state.availability_tracking_skipped = True
            self._save_upgrade_state()
            return
        try:
            _, out, _ = self.mgr.check_mon_command({
                'prefix': 'config get',
                'who': 'mon',
                'key': AVAILABILITY_TRACKING_OPTION,
            })
            if out.strip().lower() not in ('true', '1', 'yes', 'on'):
                logger.info('Upgrade: pool availability tracking is off, nothing to do')
                self.upgrade_state.availability_tracking_skipped = True
                self._save_upgrade_state()
                return
            prior = self._availability_tracking_mon_value()
            self.mgr.check_mon_command({
                'prefix': 'config set',
                'who': 'mon',
                'name': AVAILABILITY_TRACKING_OPTION,
                'value': 'false',
            })
        except MonCommandFailed as e:
            if f'retval: {-errno.ENOENT}' in str(e):
                # mons from before the option existed do not track availability
                logger.info('Upgrade: mons do not know %s, nothing to do',
                            AVAILABILITY_TRACKING_OPTION)
                self.upgrade_state.availability_tracking_skipped = True
                self._save_upgrade_state()
                return
            self._log_availability_tracking_failure(
                'Upgrade: failed to turn off pool availability tracking: %s', e)
            return
        except Exception as e:
            self._log_availability_tracking_failure(
                'Upgrade: failed to turn off pool availability tracking: %s', e)
            return
        logger.info('Upgrade: turned off pool availability tracking for the upgrade '
                    '(mon value before: %s)', prior)
        self.upgrade_state.availability_tracking_disabled = True
        self.upgrade_state.availability_tracking_prior_value = prior
        self._save_upgrade_state()

    def _restore_availability_tracking(self) -> None:
        """Restore the value that enable_availability_tracking had before the upgrade.

        If the operator changed the mon value during the upgrade, keep the
        operator's value.
        """
        assert self.upgrade_state
        if not self.upgrade_state.availability_tracking_disabled:
            return
        prior = self.upgrade_state.availability_tracking_prior_value
        try:
            current = self._availability_tracking_mon_value()
            if current != 'false':
                logger.info('Upgrade: %s was changed during the upgrade (mon value: %s), '
                            'not restoring it', AVAILABILITY_TRACKING_OPTION, current)
            elif prior is None:
                self.mgr.check_mon_command({
                    'prefix': 'config rm',
                    'who': 'mon',
                    'name': AVAILABILITY_TRACKING_OPTION,
                })
            else:
                self.mgr.check_mon_command({
                    'prefix': 'config set',
                    'who': 'mon',
                    'name': AVAILABILITY_TRACKING_OPTION,
                    'value': prior,
                })
        except Exception as e:
            self.mgr.log.error(
                f'Upgrade: failed to restore pool availability tracking: {e}. Restore it '
                f'with: ceph config set mon {AVAILABILITY_TRACKING_OPTION} true')
            return
        logger.info('Upgrade: restored pool availability tracking')
        self.upgrade_state.availability_tracking_disabled = False

    def _hosts_include_osds(self, hosts: List[str]) -> bool:
        """Return True if any OSD daemon is on one of the given hosts."""
        osds = self.mgr.cache.get_daemons_by_type('osd')
        hosts_set = set(hosts)
        for d in osds:
            if d.hostname in hosts_set:
                return True
        return False

    def _services_include_osds(self, services: List[str]) -> bool:
        for s in services:
            if s in self.mgr.spec_store:
                spec = self.mgr.spec_store[s].spec
                if (spec is not None
                        and 'osd' in orchestrator.service_to_daemon_types(spec.service_type)):
                    return True
        return False

    def _upgrade_includes_osds(self, daemon_types: Optional[List[str]],
                               hosts: Optional[List[str]],
                               services: Optional[List[str]]) -> bool:
        """Return True if this upgrade will include OSD daemons."""
        if daemon_types is not None:
            return 'osd' in daemon_types
        if services is not None:
            return self._services_include_osds(services)
        if hosts is not None:
            return self._hosts_include_osds(hosts)
        # No filter = full upgrade, includes OSDs
        return True

    def upgrade_start(self, image: str, version: str, daemon_types: Optional[List[str]] = None,
                      hosts: Optional[List[str]] = None, services: Optional[List[str]] = None, limit: Optional[int] = None,
                      bucket_type: Optional[str] = None, bucket_name: Optional[str] = None) -> str:
        # params variable needs to be at the top to only capture the parameters
        params = locals()

        fail_fs_value = cast(bool, self.mgr.get_module_option_ex(
            'orchestrator', 'fail_fs', False))
        if self.mgr.mode != 'root':
            raise OrchestratorError('upgrade is not supported in %s mode' % (
                self.mgr.mode))
        if version:
            version_error = self._check_target_version(version)
            if version_error:
                raise OrchestratorError(version_error)
            isa_errors = self.check_host_cpu_isa_level(version, hosts=hosts)
            if isa_errors:
                raise OrchestratorError(
                    'Cannot start upgrade. Found host(s) with a CPU that '
                    f'cannot run ceph version {version}:\n'
                    + '\n'.join(self._host_cpu_isa_error_detail(isa_errors)))
            target_name = self.mgr.container_image_base + ':v' + version
        elif image:
            target_name = normalize_image_digest(image, self.mgr.default_registry)
        else:
            raise OrchestratorError('must specify either image or version')

        # Validate the crush bucket options if the user has provided just
        # bucket type or both bucket type and name.
        if bucket_type is not None or bucket_name is not None:
            self._validate_bucket_upgrade_options(
                bucket_type, bucket_name, daemon_types)

        # If bucket type is provided, auto-iterate through all buckets of that type.
        crush_iterative_bucket_names: Optional[List[str]] = None
        if bucket_type is not None or bucket_name is not None:
            bucket_type = (bucket_type or '').strip().lower() or None
            bucket_name = (bucket_name or '').strip() or None
            if bucket_type and not bucket_name:
                crush_iterative_bucket_names = self._list_crush_bucket_names_of_type(
                    bucket_type)
                if not crush_iterative_bucket_names:
                    raise OrchestratorError(
                        f'No CRUSH buckets of type {bucket_type!r} found in '
                        'osd crush tree; cannot start auto-iterate OSD upgrade')
                bucket_name = crush_iterative_bucket_names[0]
                logger.info(
                    'Upgrade: Auto-iterate mode for crush_bucket_type=%r; '
                    'starting with crush_bucket_name=%r (%s buckets total)',
                    bucket_type,
                    bucket_name,
                    len(crush_iterative_bucket_names),
                )

        # Reuse the validation pull's metadata only when pre-pull is enabled.
        # Otherwise _do_upgrade() still does the normal first pull.
        prepull = self.image_prepull.enabled()
        if daemon_types is not None or services is not None or hosts is not None:
            scoped_id, scoped_ver, scoped_digests, scoped_host = (
                self._validate_upgrade_filters(target_name, daemon_types, hosts, services))
            if not prepull:
                scoped_id = scoped_ver = scoped_host = None
                scoped_digests = None
        else:
            scoped_id = scoped_ver = scoped_host = None
            scoped_digests = None

        if self.upgrade_state:
            if self.upgrade_state._target_name != target_name:
                raise OrchestratorError(
                    'Upgrade to %s (not %s) already in progress' %
                    (self.upgrade_state._target_name, target_name))
            if self.upgrade_state.paused:
                self.upgrade_state.paused = False
                self._save_upgrade_state()
                return 'Resumed upgrade to %s' % self.target_image
            return 'Upgrade to %s in progress' % self.target_image

        running_mgr_count = len([daemon for daemon in self.mgr.cache.get_daemons_by_type(
            'mgr') if daemon.status == DaemonDescriptionStatus.running])

        if running_mgr_count < 2:
            raise OrchestratorError('Need at least 2 running mgr daemons for upgrade')

        self.mgr.log.info('Upgrade: Started with target %s' % target_name)
        self.upgrade_state = UpgradeState(
            target_name=target_name,
            progress_id=str(uuid.uuid4()),
            target_id=scoped_id,
            target_digests=scoped_digests,
            target_version=scoped_ver,
            fail_fs=fail_fs_value,
            daemon_types=daemon_types,
            hosts=hosts,
            services=services,
            total_count=limit,
            remaining_count=limit,
            crush_bucket_type=bucket_type,
            crush_bucket_name=bucket_name,
            crush_iterative_bucket_names=crush_iterative_bucket_names,
        )
        if scoped_host:
            scope_hosts = self.image_prepull.get_upgrade_scope_hosts(
                self._get_filtered_daemons())
            if scoped_host in scope_hosts:
                self.image_prepull.mark_host_done(scoped_host)
        if prepull and scoped_ver:
            self._announce_target(scoped_ver, scoped_digests)
        # One-time PG autoscaling decision when upgrade includes OSDs
        if self._upgrade_includes_osds(daemon_types, hosts, services):
            # prior_autoscale: current OSD noautoscale status from osd_map flags (before we touch it)
            prior_autoscale = self._is_upgrade_autoscaling_allowed()
            opt_in = bool(self.mgr.pg_autoscale_during_upgrade)
            # Only opt-in keeps autoscaling on during upgrade; otherwise turn off and restore after
            autoscale_during_upgrade = opt_in
            logger.info(
                'Upgrade: PG autoscaling prior=%s, mgr/cephadm/pg_autoscale_during_upgrade=%s, '
                'autoscaling during upgrade=%s',
                prior_autoscale, opt_in, autoscale_during_upgrade
            )
            if not autoscale_during_upgrade:
                # If not opted-in disable the autoscale during upgrade and
                # restore the state after upgrade complete/stops
                if self._set_noautoscale():
                    self.upgrade_state.noautoscale_set = True
                    # Store prior state from current OSD noautoscale status for restore
                    self.upgrade_state.prior_autoscale = prior_autoscale
        self._update_upgrade_progress(0.0)
        self._save_upgrade_state()
        self._clear_upgrade_health_checks()
        self.mgr.event.set()
        # Stores upgrade attempt in version tracker
        self.mgr.version_tracker.add_cluster_version(
            version=target_name,
            time=datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%d %H:%M:%S'),
            status=UpgradeStatus.STARTED,
            params={k: v for k, v in params.items() if k != 'self'}
        )
        return 'Initiating upgrade to %s' % (target_name)

    def _validate_upgrade_filters(self, target_name: str, daemon_types: Optional[List[str]] = None, hosts: Optional[List[str]] = None, services: Optional[List[str]] = None) -> Tuple[Optional[str], Optional[str], Optional[List[str]], Optional[str]]:
        def _latest_type(dtypes: List[str]) -> str:
            # [::-1] gives the list in reverse
            for daemon_type in CEPH_UPGRADE_ORDER[::-1]:
                if daemon_type in dtypes:
                    return daemon_type
            return ''

        def _get_earlier_daemons(dtypes: List[str], candidates: List[DaemonDescription]) -> List[DaemonDescription]:
            # this function takes a list of daemon types and first finds the daemon
            # type from that list that is latest in our upgrade order. Then, from
            # that latest type, it filters the list of candidate daemons received
            # for daemons with types earlier in the upgrade order than the latest
            # type found earlier. That filtered list of daemons is returned. The
            # purpose of this function is to help in finding daemons that must have
            # already been upgraded for the given filtering parameters (--daemon-types,
            # --services, --hosts) to be valid.
            latest = _latest_type(dtypes)
            if not latest:
                return []
            earlier_types = '|'.join(CEPH_UPGRADE_ORDER).split(latest)[0].split('|')[:-1]
            earlier_types = [t for t in earlier_types if t not in dtypes]
            return [d for d in candidates if d.daemon_type in earlier_types]

        def _filter_by_hosts(daemons: List[DaemonDescription], hosts: List[str], on_hosts: bool) -> List[DaemonDescription]:
            if on_hosts:
                return [d for d in daemons if d.hostname is not None and d.hostname in hosts]
            return [d for d in daemons if d.hostname is not None and d.hostname not in hosts]

        if self.upgrade_state:
            raise OrchestratorError(
                'Cannot set values for --daemon-types, --services or --hosts when upgrade already in progress.')
        # remember the host the validation pull runs on so pre-pull can
        # count it as already done
        first_host = self.mgr._any_inventory_host()
        try:
            # keep the normal command timeout here: this runs in the CLI
            # command thread and must not hang the client behind the long
            # pre-pull timeout. The long pull happens in serve.
            with self.mgr.async_timeout_handler('cephadm inspect-image'):
                target_id, target_version, target_digests = self.mgr.wait_async(
                    CephadmServe(self.mgr)._get_container_image_info(target_name))
        except OrchestratorError as e:
            raise OrchestratorError(f'Failed to pull {target_name}: {str(e)}')
        # what we need to do here is build a list of daemons that must already be upgraded
        # in order for the user's selection of daemons to upgrade to be valid. for example,
        # if they say --daemon-types 'osd,mds' but mons have not been upgraded, we block.
        # We include NON_CEPH_IMAGE_TYPES that are supported as --daemon-types filter
        # targets (e.g. nvmeof) so ordering is validated between them and other types.
        # Types that are NOT supported filter targets (monitoring, mgmt-gateway) are
        # excluded as they only need redeploying and don't participate in ordering checks.
        non_filter_types = [t for t in NON_CEPH_IMAGE_TYPES
                            if t not in SUPPORTED_UPGRADE_DAEMON_TYPE_FILTER_TYPES]
        daemons = [d for d in self.mgr.cache.get_daemons(
        ) if d.daemon_type not in non_filter_types]
        err_msg_base = 'Cannot start upgrade. '
        # "dtypes" will later be filled in with the types of daemons that will be upgraded with the given parameters
        dtypes = []
        if daemon_types is not None:
            dtypes = daemon_types
            if hosts is not None:
                daemons = (_get_earlier_daemons([_latest_type(dtypes)], _filter_by_hosts(daemons, hosts, False))
                           + _get_earlier_daemons(dtypes, _filter_by_hosts(daemons, hosts, True)))
            else:
                daemons = _get_earlier_daemons(dtypes, daemons)
            err_msg_base += 'Daemons with types earlier in upgrade order than given types need upgrading.\n'
        elif services is not None:
            # for our purposes here we can effectively convert our list of services into the
            # set of daemon types the services contain. This works because we don't allow --services
            # and --daemon-types at the same time and we only allow services of the same type
            sspecs = [
                self.mgr.spec_store[s].spec for s in services if self.mgr.spec_store[s].spec is not None]
            stypes = list(set([s.service_type for s in sspecs]))
            if len(stypes) != 1:
                raise OrchestratorError('Doing upgrade by service only support services of one type at '
                                        f'a time. Found service types: {stypes}')
            for stype in stypes:
                dtypes += orchestrator.service_to_daemon_types(stype)
            dtypes = list(set(dtypes))
            if hosts is not None:
                daemons = (_get_earlier_daemons([_latest_type(dtypes)], _filter_by_hosts(daemons, hosts, False))
                           + _get_earlier_daemons(dtypes, _filter_by_hosts(daemons, hosts, True)))
            else:
                daemons = _get_earlier_daemons(dtypes, daemons)
            err_msg_base += 'Daemons with types earlier in upgrade order than daemons from given services need upgrading.\n'
        elif hosts is not None:
            # hosts must be handled a bit differently. For this, we really need to find all the daemon types
            # that reside on hosts in the list of hosts we will upgrade. Then take the type from
            # that list that is latest in the upgrade order and check if any daemons on hosts not in the
            # provided list of hosts have a daemon with a type earlier in the upgrade order that is not upgraded.
            dtypes = list(
                set([d.daemon_type for d in daemons if d.daemon_type is not None and d.hostname in hosts]))
            other_hosts_daemons = [
                d for d in daemons if d.hostname is not None and d.hostname not in hosts]
            daemons = _get_earlier_daemons([_latest_type(dtypes)], other_hosts_daemons)
            err_msg_base += 'Daemons with types earlier in upgrade order than daemons on given host need upgrading.\n'
        need_upgrade_self, n1, n2, _ = self._detect_need_upgrade(daemons, target_digests, target_name)
        if need_upgrade_self and ('mgr' not in dtypes or (daemon_types is None and services is None)):
            # also report active mgr as needing to be upgraded. It is not included in the resulting list
            # by default as it is treated special and handled via the need_upgrade_self bool
            n1.insert(0, (self.mgr.mgr_service.get_active_daemon(
                self.mgr.cache.get_daemons_by_type('mgr')), True))
        if n1 or n2:
            raise OrchestratorError(f'{err_msg_base}Please first upgrade '
                                    f'{", ".join(list(set([d[0].name() for d in n1] + [d[0].name() for d in n2])))}\n'
                                    f'NOTE: Enforced upgrade order is: {" -> ".join(CEPH_TYPES + GATEWAY_TYPES)}')
        return target_id, _short_ceph_version(target_version), target_digests, first_host

    def upgrade_pause(self) -> str:
        if not self.upgrade_state:
            raise OrchestratorError('No upgrade in progress')
        if self.upgrade_state.paused:
            return 'Upgrade to %s already paused' % self.target_image
        self.upgrade_state.paused = True
        self.mgr.log.info('Upgrade: Paused upgrade to %s' % self.target_image)
        self._save_upgrade_state()
        return 'Paused upgrade to %s' % self.target_image

    def upgrade_resume(self) -> str:
        if not self.upgrade_state:
            raise OrchestratorError('No upgrade in progress')
        if not self.upgrade_state.paused:
            return 'Upgrade to %s not paused' % self.target_image
        self.upgrade_state.paused = False
        self.upgrade_state.error = ''
        self.mgr.log.info('Upgrade: Resumed upgrade to %s' % self.target_image)
        self._save_upgrade_state()
        self.mgr.event.set()
        for alert_id in self.UPGRADE_ERRORS:
            self.mgr.remove_health_warning(alert_id)
        return 'Resumed upgrade to %s' % self.target_image

    def upgrade_stop(self) -> str:
        if not self.upgrade_state:
            return 'No upgrade in progress'
        if getattr(self.upgrade_state, 'noautoscale_set', False):
            self._unset_noautoscale()
        if self.upgrade_state.progress_id:
            self.mgr.remote('progress', 'complete',
                            self.upgrade_state.progress_id)

        if self.upgrade_state.health_warnings_muted:
            self._unmute_upgrade_related_health_warnings()

        self._restore_availability_tracking()

        target_image = self.target_image
        self.mgr.log.info('Upgrade: Stopped')
        self.mgr.version_tracker.update_cluster_version_status(upgrade_state=self.upgrade_state, status=UpgradeStatus.STOPPED)
        self.upgrade_state = None
        self._ok_to_upgrade_osds_in_crush_bucket = None
        # cancel any in-flight background pre-pulls: they belong to the
        # stopped upgrade, and the next `ceph orch upgrade start` must be
        # able to start its own pulls right away instead of waiting for
        # these to finish or time out
        self.image_prepull.reset()
        self._save_upgrade_state()
        self._clear_upgrade_health_checks()
        self.mgr.event.set()
        return 'Stopped upgrade to %s' % target_image

    def update_service(self, service_type: str, service_image: str, image: str) -> List[str]:
        out = []
        self.mgr.set_module_option(f"container_image_{service_image}", image)
        # Redeploy all the service daemons of provided service type
        for service_name, spec in self.mgr.spec_store.get_specs_by_type(service_type).items():
            out.append(f'Processing "{service_name}" service\n')
            try:
                res = self.mgr.perform_service_action('redeploy', service_name)
            except Exception as exp:
                self.mgr.log.exception(f"Failed to redeploy service {service_name}")
                out.append(f'{exp}\n')
            else:
                out.extend(res)
        return out

    def continue_upgrade(self) -> bool:
        """
        Returns false, if nothing was done.
        :return:
        """
        if self.upgrade_state and not self.upgrade_state.paused:
            try:
                self._do_upgrade()
            except HostConnectionError as e:
                self._fail_upgrade('UPGRADE_OFFLINE_HOST', {
                    'severity': 'error',
                    'summary': f'Upgrade: Failed to connect to host {e.hostname} at addr ({e.addr})',
                    'count': 1,
                    'detail': [f'SSH connection failed to {e.hostname} at addr ({e.addr}): {str(e)}'],
                })
                return False
            except Exception as e:
                logger.error(
                    f'Upgrade: unexpected exception during _do_upgrade: {str(e)}\n'
                    f'{traceback.format_exc()}')
                self._fail_upgrade('UPGRADE_EXCEPTION', {
                    'severity': 'error',
                    'summary': 'Upgrade: failed due to an unexpected exception',
                    'count': 1,
                    'detail': [f'Unexpected exception occurred during upgrade process: {str(e)}'],
                })
                return False
            if self.image_prepull.pending():
                # a background pre-pull is in flight: _do_upgrade() only
                # polled it and did no other work. Report "nothing was
                # done" so the serve loop sleeps in _serve_sleep() (the
                # pull's done-callback sets mgr.event and wakes the loop
                # as soon as the pull finishes) instead of looping
                # without a pause until then.
                return False
            return True
        return False

    def _wait_for_ok_to_stop(
            self, s: DaemonDescription,
            known: Optional[List[str]] = None,  # NOTE: output argument!
    ) -> bool:
        # only wait a little bit; the service might go away for something
        assert s.daemon_type is not None
        assert s.daemon_id is not None
        tries = 4
        while tries > 0:
            if not self.upgrade_state or self.upgrade_state.paused:
                return False

            # setting force flag to retain old functionality.
            # note that known is an output argument for ok_to_stop()
            r = service_registry.get_service(daemon_type_to_service(s.daemon_type)).ok_to_stop([
                s.daemon_id], known=known, force=True)

            if not r.retval:
                logger.info(f'Upgrade: {r.stdout}')
                return True
            logger.info(f'Upgrade: {r.stderr}')

            time.sleep(15)
            tries -= 1
        return False

    def _upgrade_uses_ok_to_upgrade_for_osds(self) -> bool:
        """
        When ``upgrade_start`` persisted CRUSH bucket scope (bucket type/name
        and upgrade includes OSDs, validated there), OSDs that still need the target
        image are batched via ``osd ok-to-upgrade``. If the mon reports
        ``all_osds_upgraded`` but mgr still has ``(daemon, redeploy_only=False)``
        rows (same Ceph version string, different container digest/name),
        ``_to_upgrade`` falls back to ``_wait_for_ok_to_stop`` per daemon like the
        non-bucket path. Redeploy-only rows are also handled with ok-to-stop.
        """
        if not self.upgrade_state:
            return False
        state = self.upgrade_state
        if not state.crush_bucket_name or not state.crush_bucket_type:
            return False

        return True

    def _cache_osds_in_crush_bucket_from_ok_to_upgrade_report(
            self, report: OkToUpgradeMonReport) -> None:
        ids = report.osds_in_crush_bucket
        if not ids:
            # set empty set to indicate no OSDs in CRUSH bucket
            self._ok_to_upgrade_osds_in_crush_bucket = set()
            return
        self._ok_to_upgrade_osds_in_crush_bucket = {
            f'osd.{osd_id}' for osd_id in ids
        }

    def is_osd_upgrade_valid_for_failure_domain(self, d: DaemonDescription) -> bool:
        # If not using ok-to-upgrade for OSDs, any OSD is valid.
        if not self._upgrade_uses_ok_to_upgrade_for_osds():
            return True

        if d.daemon_type != 'osd':
            return True
        # If not in the CRUSH bucket, it is not valid.
        bset = self._ok_to_upgrade_osds_in_crush_bucket
        if not bset:
            return False
        return d.name() in bset

    def _wait_for_ok_to_upgrade_osd_batch(
            self,
            known_ok_to_upgrade: List[str],
    ) -> bool:
        """
        Query ``osd ok-to-upgrade`` once and append approved daemon names
        (``osd.<id>``) to *known_ok_to_upgrade*.

        *max* is ``mgr.max_parallel_osd_upgrades``, matching ``osd ok-to-stop``.

        The monitor's ``ceph_version`` argument is *upgrade_state.target_version*:
        the short token taken from the target image after inspect in ``_do_upgrade``
        (not the raw CLI ``--ceph-version`` string).
        """
        assert self.upgrade_state is not None
        bucket_name = self.upgrade_state.crush_bucket_name
        ceph_version_short = self.upgrade_state.target_version
        if not bucket_name or not ceph_version_short:
            logger.error(
                'Upgrade: CRUSH bucket OSD upgrade missing bucket name or '
                'target_version (inspected short from image); cannot call '
                'osd ok-to-upgrade (no ok-to-stop fallback for this mode)')
            return False

        max_parallel = self.mgr.max_parallel_osd_upgrades
        remaining_tries = 4
        while remaining_tries > 0:
            if not self.upgrade_state or self.upgrade_state.paused:
                return False

            try:
                report = request_osd_ok_to_upgrade_report(
                    self.mgr,
                    bucket_name,
                    ceph_version_short,
                    max_osds=max_parallel,
                )
            except json.JSONDecodeError as err:
                logger.error('Upgrade: osd ok-to-upgrade JSON parse failed: %s', err)
                self._fail_upgrade('UPGRADE_EXCEPTION', {
                    'severity': 'error',
                    'summary': 'Upgrade: osd ok-to-upgrade returned invalid JSON',
                    'count': 1,
                    'detail': [str(err)],
                })
                return False
            except ValueError as err:
                logger.error(
                    'Upgrade: osd ok-to-upgrade unexpected response shape: %s', err)
                self._fail_upgrade('UPGRADE_EXCEPTION', {
                    'severity': 'error',
                    'summary': 'Upgrade: osd ok-to-upgrade returned unexpected JSON shape',
                    'count': 1,
                    'detail': [str(err)],
                })
                return False
            except MonCommandFailed as err:
                if self.is_mon_error_for_empty_bucket(err):
                    # Bucket exists but has no OSDs right now. Treat the
                    # bucket as done.
                    logger.info(
                        'Upgrade: osd ok-to-upgrade reports no OSDs in crush_bucket=%r; '
                        'treating bucket as done', bucket_name)
                    self._ok_to_upgrade_all_osds_upgraded = True
                    self._ok_to_upgrade_osds_in_crush_bucket = set()
                    return True
                # Check retval with word boundaries to avoid substring matches
                # (e.g., "retval: -2" matching "retval: -22")
                err_str = str(err)
                if f'retval: {-errno.ENOENT}\n' in err_str or err_str.endswith(f'retval: {-errno.ENOENT}'):
                    # Check for unknown bucket name or any other CRUSH
                    # bucket ENOENT. Pause the upgrade.
                    st = self.upgrade_state
                    btype = st.crush_bucket_type if st else None
                    logger.error('Upgrade: osd ok-to-upgrade failed (CRUSH bucket): %s', err)
                    self._fail_upgrade('UPGRADE_INVALID_CRUSH_BUCKET', {
                        'severity': 'error',
                        'summary': 'Upgrade: invalid failure domain for OSD upgrade',
                        'count': 1,
                        'detail': [
                            str(err),
                            f'Invalid failure domain for OSD upgrade: --crush_bucket_type={btype!r} '
                            f'--crush_bucket_name={bucket_name!r}',
                        ],
                    })
                    return False
                if f'retval: {-errno.ENOTSUP}\n' in err_str or err_str.endswith(f'retval: {-errno.ENOTSUP}'):
                    # Incompatible bucket type (not rack/chassis/host).
                    # This is a user configuration error, not transient.
                    st = self.upgrade_state
                    btype = st.crush_bucket_type if st else None
                    logger.error('Upgrade: osd ok-to-upgrade failed (incompatible bucket type): %s', err)
                    allowed = ', '.join(sorted(CEPH_ORCH_VALID_OSD_UPGRADE_CRUSH_BUCKETS))
                    self._fail_upgrade('UPGRADE_INCOMPATIBLE_BUCKET_TYPE', {
                        'severity': 'error',
                        'summary': 'Upgrade: incompatible CRUSH bucket type for OSD upgrade',
                        'count': 1,
                        'detail': [
                            str(err),
                            f'Incompatible bucket type for OSD upgrade: --crush_bucket_type={btype!r} '
                            f'--crush_bucket_name={bucket_name!r}. '
                            f'Valid bucket types are: {allowed}.',
                        ],
                    })
                    return False
                if f'retval: {-errno.EINVAL}\n' in err_str or err_str.endswith(f'retval: {-errno.EINVAL}'):
                    # Invalid argument: either malformed ceph_version format or negative max.
                    # The mon command validates that ceph_version matches expected pattern
                    # (e.g., "20.3.0-3803-g63ca1ffb5a2" or "20.1.0-144.el9cp") and max >= 0.
                    logger.error('Upgrade: osd ok-to-upgrade failed (invalid arguments): %s', err)
                    self._fail_upgrade('UPGRADE_BAD_ARGUMENTS', {
                        'severity': 'error',
                        'summary': 'Upgrade: invalid arguments to ok-to-upgrade command',
                        'count': 1,
                        'detail': [
                            str(err),
                        ],
                    })
                    return False
                logger.info('Upgrade: osd ok-to-upgrade not ready: %s', err)
                time.sleep(15)
                remaining_tries -= 1
                continue

            self._cache_osds_in_crush_bucket_from_ok_to_upgrade_report(report)

            if report.bad_no_version:
                osd_names = ', '.join(f'osd.{i}' for i in report.bad_no_version)
                self._fail_upgrade('UPGRADE_OSD_NO_VERSION', {
                    'severity': 'error',
                    'summary': (
                        'Upgrade: osd ok-to-upgrade reported OSDs without a detectable '
                        'Ceph version'
                    ),
                    'count': len(report.bad_no_version),
                    'detail': [
                        f'The monitor cannot compare these OSDs to the target version '
                        f'({ceph_version_short!r}): {osd_names}. '
                        'Resolve daemon or version reporting on those OSDs before '
                        'continuing the upgrade.',
                    ],
                })
                return False

            # Detailed mon fields logged in ``request_osd_ok_to_upgrade_report``.
            approved_names = [f'osd.{osd_id}' for osd_id in report.osds_ok_to_upgrade]
            if (
                not approved_names
                and report.all_osds_upgraded is True
                and not report.bad_no_version
            ):
                self._ok_to_upgrade_all_osds_upgraded = True
                logger.info(
                    'Upgrade: osd ok-to-upgrade reports all OSDs under crush_bucket=%r '
                    'on ceph_version=%r',
                    bucket_name,
                    ceph_version_short,
                )
                return True

            if not approved_names:
                logger.info(
                    'Upgrade: osd ok-to-upgrade returned no OSDs for '
                    'crush_bucket=%r ceph_version=%r (wrong or missing CRUSH '
                    'bucket name is a common cause; also check bucket has OSDs '
                    'not yet on the target version). Report: %s',
                    bucket_name,
                    ceph_version_short,
                    report.mon_resp_as_dict(),
                )
                time.sleep(15)
                remaining_tries -= 1
                continue

            # gets reset for each batch of OSDs
            self._ok_to_upgrade_all_osds_upgraded = False

            known_ok_to_upgrade.extend(approved_names)
            logger.info(
                'Upgrade: osd ok-to-upgrade bucket=%r max=%s approved %s',
                bucket_name,
                max_parallel,
                approved_names,
            )
            return True

        return False

    def _is_upgrade_autoscaling_allowed(self) -> bool:
        """Return True if PG autoscaling is allowed based on current OSD noautoscale status.
        Reads osd_map flags; True when noautoscale is not set, False when it is set.
        """
        osdmap = self.mgr.get("osd_map")
        flags_str = (osdmap.get('flags') or '') if osdmap else ''
        return 'noautoscale' not in flags_str

    def _set_noautoscale(self) -> bool:
        """Set noautoscale (disable PG autoscaling) before OSD upgrade. Returns True on success."""
        try:
            self.mgr.check_mon_command({
                'prefix': 'config set',
                'who': 'global',
                'name': 'osd_pool_default_pg_autoscale_mode',
                'value': 'off',
            })
            try:
                self.mgr.check_mon_command({
                    'prefix': 'osd set',
                    'key': 'noautoscale',
                })
            except Exception as e:
                logger.warning('Upgrade: Failed to set noautoscale: %s', e)
                logger.warning(
                    'Upgrade: Partial state: osd_pool_default_pg_autoscale_mode set to off '
                    'but osd noautoscale flag not set. Check cluster config.'
                )
                return False
            logger.info('Upgrade: Set noautoscale (disable PG autoscaling) for OSD upgrade')
            return True
        except Exception as e:
            logger.warning('Upgrade: Failed to set noautoscale: %s', e)
            return False

    def _unset_noautoscale(self) -> None:
        """Restore PG autoscaling to prior state on upgrade completion/stop/failure.
        Retries on failure to improve resilience against transient mon command failures.
        """
        prior_autoscale = getattr(self.upgrade_state, 'prior_autoscale', True)
        restore_on = prior_autoscale
        retry_delays = [2, 5, 10]
        for i, sleep_secs in enumerate(retry_delays):
            try:
                self.mgr.check_mon_command({
                    'prefix': 'config set',
                    'who': 'global',
                    'name': 'osd_pool_default_pg_autoscale_mode',
                    'value': 'on' if restore_on else 'off',
                })
                if restore_on:
                    self.mgr.check_mon_command({
                        'prefix': 'osd unset',
                        'key': 'noautoscale',
                    })
                else:
                    self.mgr.check_mon_command({
                        'prefix': 'osd set',
                        'key': 'noautoscale',
                    })
                logger.info(
                    'Upgrade: Restored PG autoscaling to %s',
                    'on' if restore_on else 'off'
                )
                return
            except Exception as e:
                logger.warning(
                    'Upgrade: Failed to restore noautoscale (retry in %ds): %s',
                    sleep_secs, e
                )
                if i < len(retry_delays) - 1:
                    time.sleep(sleep_secs)
        logger.warning('Upgrade: Failed to restore noautoscale after retries')

    def _clear_upgrade_health_checks(self) -> None:
        for k in self.UPGRADE_ERRORS:
            if k in self.mgr.health_checks:
                del self.mgr.health_checks[k]
        self.mgr.set_health_checks(self.mgr.health_checks)

    def _fail_upgrade(self, alert_id: str, alert: dict) -> None:
        assert alert_id in self.UPGRADE_ERRORS
        if not self.upgrade_state:
            # this could happen if the user canceled the upgrade while we
            # were doing something
            return

        logger.error('Upgrade: Paused due to %s: %s' % (alert_id,
                                                        alert['summary']))
        self.upgrade_state.error = alert_id + ': ' + alert['summary']
        self.upgrade_state.paused = True
        # Do not restore PG autoscaling here: upgrade is only paused. Restore
        # only on upgrade_stop or _mark_upgrade_complete so that resume
        # continues with autoscaling still disabled for OSD upgrades.
        self._save_upgrade_state()
        self.mgr.health_checks[alert_id] = alert
        self.mgr.set_health_checks(self.mgr.health_checks)

    def _update_upgrade_progress(self, progress: float) -> None:
        if not self.upgrade_state:
            assert False, 'No upgrade in progress'

        if not self.upgrade_state.progress_id:
            self.upgrade_state.progress_id = str(uuid.uuid4())
            self._save_upgrade_state()
        self.mgr.remote('progress', 'update', self.upgrade_state.progress_id,
                        ev_msg='Upgrade to %s' % (
                            self.upgrade_state.target_version or self.target_image
                        ),
                        ev_progress=progress,
                        add_to_ceph_s=True)

    def _save_upgrade_state(self) -> None:
        if not self.upgrade_state:
            self.mgr.set_store('upgrade_state', None)
            return
        self.mgr.set_store('upgrade_state', json.dumps(self.upgrade_state.to_json()))

    def _clear_rotated_daemon_entry(self) -> None:
        # this is only on clusters that upgraded to a specific set of
        # releases just where OSD/MDS key rotation had to be done
        # after all OSD/MDS daemons were upgraded and should be
        # removed at some point. For the meantime it's inexpensive
        # and safe to always do it.
        self.mgr.set_store('rotated_osd_mds_daemons', None)

    def get_distinct_container_image_settings(self) -> Dict[str, str]:
        # get all distinct container_image settings
        image_settings = {}
        ret, out, err = self.mgr.check_mon_command({
            'prefix': 'config dump',
            'format': 'json',
        })
        config = json.loads(out)
        for opt in config:
            if opt['name'] == 'container_image':
                image_settings[opt['section']] = opt['value']
        return image_settings

    def _mds_in_rank_active(
        self,
        mdsmap: Dict[str, Any],
        fs_name: Optional[str] = None,
    ) -> bool:
        for rank in mdsmap.get('in', []):
            gid = mdsmap['up'].get(f'mds_{rank}')
            if gid is None:
                return False
            mds = mdsmap['info'].get(f'gid_{gid}')
            if mds is None or mds['state'] != 'up:active':
                if fs_name and mds:
                    self.mgr.log.info(
                        'Upgrade: Waiting for fs %s mds.%s to be up:active (currently %s)',
                        fs_name, mds['name'], mds['state'])
                return False
        return True

    def _wait_for_fs_mdss_active(self, fs_name: str, timeout: int = 600) -> bool:
        elapsed = 0
        while elapsed < timeout:
            fsmap = self.mgr.get("fs_map")
            for fs in fsmap.get('filesystems', []):
                mdsmap = fs['mdsmap']
                if mdsmap['fs_name'] != fs_name:
                    continue
                if self._mds_in_rank_active(mdsmap, fs_name):
                    return True
                break
            time.sleep(10)
            elapsed += 10
        return False

    def _prepare_for_mds_upgrade(
        self,
        target_major: str,
        need_upgrade: List[DaemonDescription]
    ) -> bool:
        # scale down all filesystems to 1 MDS
        assert self.upgrade_state
        if not self.upgrade_state.fs_original_max_mds:
            self.upgrade_state.fs_original_max_mds = {}
        if not self.upgrade_state.fs_original_allow_standby_replay:
            self.upgrade_state.fs_original_allow_standby_replay = {}
        fsmap = self.mgr.get("fs_map")
        continue_upgrade = True
        for fs in fsmap.get('filesystems', []):
            fscid = fs["id"]
            mdsmap = fs["mdsmap"]
            fs_name = mdsmap["fs_name"]

            # disable allow_standby_replay?
            if mdsmap['flags'] & CEPH_MDSMAP_ALLOW_STANDBY_REPLAY:
                self.mgr.log.info('Upgrade: Disabling standby-replay for filesystem %s' % (
                    fs_name
                ))
                if fscid not in self.upgrade_state.fs_original_allow_standby_replay:
                    self.upgrade_state.fs_original_allow_standby_replay[fscid] = True
                    self._save_upgrade_state()
                ret, out, err = self.mgr.check_mon_command({
                    'prefix': 'fs set',
                    'fs_name': fs_name,
                    'var': 'allow_standby_replay',
                    'val': '0',
                })
                continue_upgrade = False
                continue

            # scale down this filesystem?
            if mdsmap["max_mds"] > 1:
                if self.upgrade_state.fail_fs:
                    if not (mdsmap['flags'] & CEPH_MDSMAP_NOT_JOINABLE) and \
                            len(mdsmap['up']) > 0:
                        self.mgr.log.info(f'Upgrade: failing fs {fs_name} for '
                                          f'rapid multi-rank mds upgrade')
                        ret, out, err = self.mgr.check_mon_command({
                            'prefix': 'fs fail',
                            'fs_name': fs_name
                        })
                        if ret != 0:
                            self.mgr.log.error(
                                'Upgrade: fs fail for %s failed: %s', fs_name, err)
                            continue_upgrade = False
                            continue
                        continue_upgrade = False
                        continue
                    # fs already failed: fall through to wait for in-rank active
                else:
                    self.mgr.log.info('Upgrade: Scaling down filesystem %s' % (
                        fs_name
                    ))
                    if fscid not in self.upgrade_state.fs_original_max_mds:
                        self.upgrade_state.fs_original_max_mds[fscid] = \
                            mdsmap['max_mds']
                        self._save_upgrade_state()
                    ret, out, err = self.mgr.check_mon_command({
                        'prefix': 'fs set',
                        'fs_name': fs_name,
                        'var': 'max_mds',
                        'val': '1',
                    })
                    continue_upgrade = False
                    continue

            if not self.upgrade_state.fail_fs:
                if not (mdsmap['in'] == [0] and len(mdsmap['up']) <= 1):
                    self.mgr.log.info(
                        'Upgrade: Waiting for fs %s to scale down to reach 1 MDS' % (
                            fs_name))
                    time.sleep(10)
                    continue_upgrade = False
                    continue

            if len(mdsmap['up']) == 0:
                self.mgr.log.warning(
                    "Upgrade: No mds is up; continuing upgrade procedure to poke things in the right direction")
                # This can happen because the current version MDS have
                # incompatible compatsets; the mons will not do any promotions.
                # We must upgrade to continue.
            elif len(mdsmap['up']) > 0:
                if self.upgrade_state.fail_fs and mdsmap['max_mds'] > 1:
                    if not self._mds_in_rank_active(mdsmap, fs_name):
                        time.sleep(10)
                        continue_upgrade = False
                        continue
                else:
                    mdss = list(mdsmap['info'].values())
                    assert len(mdss) == 1
                    lone_mds = mdss[0]
                    if lone_mds['state'] != 'up:active':
                        self.mgr.log.info('Upgrade: Waiting for mds.%s to be up:active (currently %s)' % (
                            lone_mds['name'],
                            lone_mds['state'],
                        ))
                        time.sleep(10)
                        continue_upgrade = False
                        continue
            else:
                assert False

        return continue_upgrade

    def _enough_mons_for_ok_to_stop(self) -> bool:
        # type () -> bool
        ret, out, err = self.mgr.check_mon_command({
            'prefix': 'quorum_status',
        })
        try:
            j = json.loads(out)
        except Exception:
            logger.exception('Upgrade: failed to parse quorum_status JSON: %s', out)
            raise OrchestratorError('failed to parse quorum status')

        mons = [m['name'] for m in j['monmap']['mons']]
        return len(mons) > 2

    def _enough_mds_for_ok_to_stop(self, mds_daemon: DaemonDescription) -> bool:
        # type (DaemonDescription) -> bool

        # find fs this mds daemon belongs to
        fsmap = self.mgr.get("fs_map")
        for fs in fsmap.get('filesystems', []):
            mdsmap = fs["mdsmap"]
            fs_name = mdsmap["fs_name"]

            assert mds_daemon.daemon_id
            if fs_name != mds_daemon.service_name().split('.', 1)[1]:
                # wrong fs for this mds daemon
                continue

            # get number of mds daemons for this fs
            mds_count = len(
                [daemon for daemon in self.mgr.cache.get_daemons_by_service(mds_daemon.service_name())])

            # standby mds daemons for this fs?
            if mdsmap["max_mds"] < mds_count:
                return True
            return False

        return True  # if mds has no fs it should pass ok-to-stop

    def _detect_need_upgrade(self, daemons: List[DaemonDescription], target_digests: Optional[List[str]] = None, target_name: Optional[str] = None) -> Tuple[bool, List[Tuple[DaemonDescription, bool]], List[Tuple[DaemonDescription, bool]], int]:
        # this function takes a list of daemons and container digests. The purpose
        # is to go through each daemon and check if the current container digests
        # for that daemon match the target digests. The purpose being that we determine
        # if a daemon is upgraded to a certain container image or not based on what
        # container digests it has. By checking the current digests against the
        # targets we can determine which daemons still need to be upgraded
        need_upgrade_self = False
        need_upgrade: List[Tuple[DaemonDescription, bool]] = []
        need_upgrade_deployer: List[Tuple[DaemonDescription, bool]] = []
        done = 0
        if target_digests is None:
            target_digests = []
        if target_name is None:
            target_name = ''
        for d in daemons:
            assert d.daemon_type is not None
            assert d.daemon_id is not None
            assert d.hostname is not None
            if self.mgr.use_agent and not self.mgr.cache.host_metadata_up_to_date(d.hostname):
                continue
            correct_image = False
            # check if the container digest for the digest we're upgrading to matches
            # the container digest for the daemon if "use_repo_digest" setting is true
            # or that the image name matches the daemon's image name if "use_repo_digest"
            # is false. The idea is to generally check if the daemon is already using
            # the image we're upgrading to or not. Additionally, since monitoring stack
            # daemons are included in the upgrade process but don't use the ceph images
            # we are assuming any monitoring stack daemon is on the "correct" image already
            if (
                (self.mgr.use_repo_digest and d.matches_digests(target_digests))
                or (not self.mgr.use_repo_digest and d.matches_image_name(target_name))
                or (d.daemon_type in NON_CEPH_IMAGE_TYPES)
            ):
                logger.debug('daemon %s.%s on correct image' % (
                    d.daemon_type, d.daemon_id))
                correct_image = True
                # do deployed_by check using digest no matter what. We don't care
                # what repo the image used to deploy the daemon was as long
                # as the image content is correct
                if any(d in target_digests for d in (d.deployed_by or [])):
                    logger.debug('daemon %s.%s deployed by correct version' % (
                        d.daemon_type, d.daemon_id))
                    done += 1
                    continue

            if self.mgr.daemon_is_self(d.daemon_type, d.daemon_id):
                if correct_image:
                    logger.debug('daemon %s.%s already on target image', d.daemon_type, d.daemon_id)
                    done += 1
                    continue
                logger.info('Upgrade: Need to upgrade myself (mgr.%s)' %
                            self.mgr.get_mgr_id())
                need_upgrade_self = True
                continue

            if correct_image:
                # Matches target (digests or image name per use_repo_digest) but not
                # deployed_by target digests; redeploy only.
                logger.debug('daemon %s.%s not deployed by correct version' % (
                    d.daemon_type, d.daemon_id))
                need_upgrade_deployer.append((d, True))
            else:
                # Does not match target digests or target image name
                logger.debug('daemon %s.%s not correct (%s, %s, %s)' % (
                    d.daemon_type, d.daemon_id,
                    d.container_image_name, d.container_image_digests, d.version))
                need_upgrade.append((d, False))

        return (need_upgrade_self, need_upgrade, need_upgrade_deployer, done)

    def _limit_gateway_upgrade_batch(
        self, to_upgrade: List[Tuple[DaemonDescription, bool]]
    ) -> List[Tuple[DaemonDescription, bool]]:
        # Cap the batch at mgr/cephadm/max_gateway_upgrades_per_pass;
        # the rest is picked up by the following upgrade passes.
        max_batch = self.mgr.max_gateway_upgrades_per_pass
        if max_batch <= 0 or len(to_upgrade) <= max_batch:
            return to_upgrade
        daemon_types = {str(d_entry[0].daemon_type) for d_entry in to_upgrade}
        if not daemon_types.issubset(ALL_GATEWAY_TYPES):
            return to_upgrade

        batch: List[Tuple[DaemonDescription, bool]] = []
        if daemon_types == {'nfs'}:
            # The first service is always included, even when it alone is
            # larger than the limit, otherwise the upgrade would not progress.
            by_service: Dict[str, List[Tuple[DaemonDescription, bool]]] = {}
            for d_entry in to_upgrade:
                by_service.setdefault(d_entry[0].service_name(), []).append(d_entry)

            for service_name, entries in by_service.items():
                if batch and len(batch) + len(entries) > max_batch:
                    break
                if not batch and len(entries) > max_batch:
                    logger.warning(
                        'Upgrade: Service %s has %d daemons, more than '
                        'max_gateway_upgrades_per_pass (%d). All of its daemons are '
                        'upgraded in this pass, as an nfs service is never split '
                        'across passes.',
                        service_name, len(entries), max_batch)
                batch.extend(entries)
        else:
            batch = to_upgrade[:max_batch]

        logger.info(
            'Upgrade: Upgrading %d of %d %s daemons in this pass '
            '(service(s) %s, max_gateway_upgrades_per_pass %d)',
            len(batch), len(to_upgrade), ','.join(sorted(daemon_types)),
            ','.join(dict.fromkeys(d_entry[0].service_name() for d_entry in batch)),
            max_batch)
        return batch

    # return True if the upgrade is safe to proceed, False otherwise
    # to_upgrade is a list of daemons that need to be upgraded
    def _to_upgrade(self, need_upgrade: List[Tuple[DaemonDescription, bool]], target_image: str) -> Tuple[bool, List[Tuple[DaemonDescription, bool]]]:
        to_upgrade: List[Tuple[DaemonDescription, bool]] = []

        # Track RGWs already selected on each host so that daemons with
        # overlapping listeners are not restarted in the same batch.
        # RGWs using the same port on different explicit IPs are independent
        # listeners and may be upgraded together.
        selected_rgws_by_host: Dict[str, List[DaemonDescription]] = {}
        known_ok_to_stop: List[str] = []
        known_ok_to_upgrade: List[str] = []
        nvmeof_upgrade_groups: Set[Tuple[str, str]] = set()
        nvmeof_seen = False
        self._ok_to_upgrade_all_osds_upgraded = False
        for d_entry in need_upgrade:
            d = d_entry[0]
            assert d.daemon_type is not None
            assert d.daemon_id is not None
            assert d.hostname is not None

            if not d.container_image_id:
                if d.container_image_name == target_image:
                    logger.debug(
                        'daemon %s has unknown container_image_id but has correct image name' % (d.name()))
                    continue

            # d_entry[1] True means that the daemon is already on the target image and
            # just needs redeployment. Use ok-to-stop for PG safety.
            # Without this branch, redeploy-only bucket OSDs never appear in the osd
            # ok-to-upgrade batch and are skipped (continue), so they never reach
            # to_upgrade and the upgrade can stall while they remain in need_upgrade.
            if (
                d.daemon_type == 'osd'
                and self._upgrade_uses_ok_to_upgrade_for_osds()
                and d_entry[1]
            ):
                if not self.is_osd_upgrade_valid_for_failure_domain(d):
                    continue
                if not self._wait_for_ok_to_stop(d, known_ok_to_stop):
                    return False, to_upgrade
                logger.info(f'Upgrade: {d.name()} is safe to redeploy')
                to_upgrade.append(d_entry)
                if not known_ok_to_stop:
                    break
                continue

            if known_ok_to_stop or known_ok_to_upgrade:
                if (
                    (d.name() in known_ok_to_stop or d.name() in known_ok_to_upgrade)
                    and self.is_osd_upgrade_valid_for_failure_domain(d)
                ):
                    logger.info(f'Upgrade: {d.name()} is safe to restart')
                    to_upgrade.append(d_entry)
                continue

            if d.daemon_type == 'osd':
                if self._upgrade_uses_ok_to_upgrade_for_osds():
                    # Refresh ok-to-upgrade batch when we do not have one yet.
                    if not known_ok_to_upgrade and not self._ok_to_upgrade_all_osds_upgraded:
                        if not self._wait_for_ok_to_upgrade_osd_batch(known_ok_to_upgrade):
                            return False, to_upgrade

                    if d.name() not in known_ok_to_upgrade:
                        # Mon ok-to-upgrade state (all upgraded) can disagree with cephadm's
                        # view of this OSD (still wrong image in need_upgrade);
                        # Handle with ok-to-stop for PG safety.
                        if (
                            self._ok_to_upgrade_all_osds_upgraded
                            and not known_ok_to_upgrade
                            and not d_entry[1]
                        ):
                            if not self.is_osd_upgrade_valid_for_failure_domain(d):
                                continue
                            if not self._wait_for_ok_to_stop(d, known_ok_to_stop):
                                return False, to_upgrade
                            # Add to to_upgrade list for redeployment.
                            to_upgrade.append(d_entry)
                            if not known_ok_to_stop:
                                break
                        continue
                else:
                    # NOTE: known_ok_to_stop is an output argument for
                    # _wait_for_ok_to_stop
                    if not self._wait_for_ok_to_stop(d, known_ok_to_stop):
                        return False, to_upgrade

            if d.daemon_type == 'mon' and self._enough_mons_for_ok_to_stop():
                if not self._wait_for_ok_to_stop(d, known_ok_to_stop):
                    return False, to_upgrade

            if d.daemon_type == 'mds' and self._enough_mds_for_ok_to_stop(d):
                # When fail_fs is set to true, all MDS daemons will be moved to
                # up:standby state. ok-to-stop would then warn with "It is NOT
                # safe to stop mds.<daemon_name> at this time: one or more
                # filesystems is currently degraded", so we bypass this check
                # when fail_fs is set (via `not self.upgrade_state.fail_fs`).
                assert self.upgrade_state is not None
                if not self.upgrade_state.fail_fs \
                        and not self._wait_for_ok_to_stop(d, known_ok_to_stop):
                    return False, to_upgrade

            if d.daemon_type == 'nvmeof':
                nvme_spec = self.mgr.spec_store.all_specs.get(
                    d.service_name()
                )
                if not nvme_spec:
                    logger.warning(
                        'Upgrade: unable to find NVMe-oF service spec for %s; '
                        'continuing upgrade without NVMe-oF group safety checks',
                        d.name(),
                    )
                else:
                    nvmeof_seen = True
                    nvme_spec = cast(NvmeofServiceSpec, nvme_spec)
                    group_key = (
                        nvme_spec.pool,
                        nvme_spec.group,
                    )
                    if group_key in nvmeof_upgrade_groups:
                        continue
                    nvmeof_upgrade_groups.add(group_key)

            if (
                d.daemon_type == 'osd'
                and self._upgrade_uses_ok_to_upgrade_for_osds()
                and not self.is_osd_upgrade_valid_for_failure_domain(d)
            ):
                continue

            if d.daemon_type == 'rgw' and d.ports:
                selected_rgws = selected_rgws_by_host.setdefault(d.hostname, [])

                conflicting_rgw = None
                shared_ports: Set[int] = set()

                for selected in selected_rgws:
                    ports = set(d.ports) & set(selected.ports or [])
                    if not ports:
                        continue

                    # Different explicit bind IPs are independent listeners.
                    # If either IP is unset, treat it as a wildcard listener
                    # which conflicts with every address on the shared port.
                    if d.ip and selected.ip and d.ip != selected.ip:
                        continue

                    conflicting_rgw = selected
                    shared_ports = ports
                    break

                if conflicting_rgw:
                    logger.info(
                        'Upgrade: Deferring %s to a later pass because %s on host %s '
                        'has an overlapping listener on port(s) %s',
                        d.name(),
                        conflicting_rgw.name(),
                        d.hostname,
                        sorted(shared_ports),
                    )
                    continue

                selected_rgws.append(d)

            to_upgrade.append(d_entry)

            # ok-to-stop did not add peer names to known_ok_to_stop.
            # For osd/mds/mon we then stop scanning need_upgrade this pass.
            # This helps:
            # 1. Limit how many core daemons get queued in a single pass without
            #    a mon-supplied peer batch in known_ok_to_stop.
            # 2. Yield between batches of core daemons to allow the mon to catch up.
            # Ingress daemons (haproxy, keepalived) are also rate-limited to
            # one-at-a-time to preserve HA during upgrade: redeploying all
            # instances simultaneously would take down the VIP and all client
            # connections.  There is no ceph ok-to-stop for these types, so
            # known_ok_to_stop is always empty and the break always fires.
            if d.daemon_type in SERIAL_UPGRADE_DAEMON_TYPES and not known_ok_to_stop:
                # osd ok-to-upgrade batch is not empty, so keep looping to
                # add more OSDs to the batch
                if d.daemon_type == 'osd' and self._upgrade_uses_ok_to_upgrade_for_osds() and (len(known_ok_to_upgrade) > 0):
                    continue  # do not break
                # fail_fs already took the filesystem down; upgrade all MDS
                # in one pass rather than one daemon per upgrade cycle.
                if (d.daemon_type == 'mds'
                        and self.upgrade_state is not None
                        and self.upgrade_state.fail_fs):
                    continue  # do not break
                break

        if nvmeof_seen and not to_upgrade:
            return False, to_upgrade

        return True, self._limit_gateway_upgrade_batch(to_upgrade)

    def _maybe_set_cephx_allowed_ciphers(self) -> None:
        """Set auth_allowed_ciphers for mixed-version upgrade, unless already aes256k-only."""
        assert self.upgrade_state
        current = auth_allowed_cipher_names_from_mon_map(self.mgr.get('mon_map'))
        if allowed_ciphers_are_aes256k_only(current):
            logger.info(
                'Upgrade: auth_allowed_ciphers is already aes256k-only; skipping set'
            )
        else:
            ret, image, err = self.mgr.check_mon_command({
                'prefix': 'mon set',
                'name': 'auth_allowed_ciphers',
                'value': ','.join(ALLOWED_CIPHERS),
            })
        self.upgrade_state.has_set_cephx_allowed_ciphers = True
        self._save_upgrade_state()

    def _rotate_mgr_mon_auth_keys(self, target_image: str, target_digests: Optional[List[str]] = None) -> None:
        if self.upgrade_state:
            if self.upgrade_state.rotated_mgr_mon_auth_key_daemons is None:
                self.upgrade_state.rotated_mgr_mon_auth_key_daemons = []
            # do mgr and mon keyrings as one off after mons have been upgraded
            mon_daemons = self.mgr.cache.get_daemons_by_service('mon')
            if not mon_daemons:
                # Without any mon daemons in the cache we cannot tell whether
                # the mons have been upgraded, and there is no mon keyring to
                # rotate either.  Try again on the next upgrade pass.
                self.mgr.log.debug('Skipping mgr/mon key rotation, no mon daemons known')
                return
            _, mons_needing_upgrade, __, ___ = self._detect_need_upgrade(mon_daemons, target_digests, target_image)
            need_rotate_self = False
            if not mons_needing_upgrade:
                if not self.upgrade_state.has_set_cephx_allowed_ciphers:
                    # all mons have been upgraded if we get here so keyrings can be rotated
                    # start by setting the allowed ciphers. Preferred ciphers should be left
                    # to the user to not potentially brake clusters and the service cipher
                    # cannot be set until after all keyrings have been rotated.
                    # If the cluster already allows only aes256k, skip so we do
                    # not re-enable the weaker aes cipher.
                    self._maybe_set_cephx_allowed_ciphers()
                for dd in self.mgr.cache.get_daemons_by_service('mgr'):
                    if dd.name() in self.upgrade_state.rotated_mgr_mon_auth_key_daemons:
                        continue
                    assert dd.daemon_type is not None
                    assert dd.daemon_id is not None
                    if self.mgr.daemon_is_self(dd.daemon_type, dd.daemon_id):
                        logger.info('Delaying rotation of %s, cannot rotate self', dd.name())
                        need_rotate_self = True
                        continue
                    daemon_spec = CephadmDaemonDeploySpec.from_daemon_description(dd)
                    logger.info('Rotating keyring for %s', dd.name())
                    self.mgr.key_rotate(daemon_spec)
                    assert dd.daemon_type is not None
                    assert dd.daemon_id is not None
                    self.mgr._daemon_action_set_image(
                        'redeploy',
                        target_image,
                        dd.daemon_type,
                        dd.daemon_id
                    )
                    logger.info('Redeploying %s with new keyring', dd.name())
                    self.mgr._daemon_action(daemon_spec, action='redeploy')
                    self.upgrade_state.rotated_mgr_mon_auth_key_daemons.append(daemon_spec.name())
                    self._save_upgrade_state()
                # mon daemons share a key, only do one key rotation
                # but still trigger redeploy for each mon
                if 'mon' not in self.upgrade_state.rotated_mgr_mon_auth_key_daemons:
                    logger.info('Rotating mon keyring')
                    self.mgr.key_rotate(
                        CephadmDaemonDeploySpec.from_daemon_description(
                            mon_daemons[0]
                        )
                    )
                    self.upgrade_state.rotated_mgr_mon_auth_key_daemons.append('mon')
                    self._save_upgrade_state()
                for dd in mon_daemons:
                    if dd.name() in self.upgrade_state.rotated_mgr_mon_auth_key_daemons:
                        continue
                    assert dd.daemon_type is not None
                    assert dd.daemon_id is not None
                    logger.info('Redeploying %s with new keyring', dd.name())
                    self.mgr._daemon_action_set_image(
                        'redeploy',
                        target_image,
                        dd.daemon_type,
                        dd.daemon_id
                    )
                    daemon_spec = CephadmDaemonDeploySpec.from_daemon_description(dd)
                    self.mgr._daemon_action(daemon_spec, action='redeploy')
                    self.upgrade_state.rotated_mgr_mon_auth_key_daemons.append(daemon_spec.name())
                    self._save_upgrade_state()
            else:
                self.mgr.log.debug('Skipping mgr/mon key rotation, mons not upgraded')
            if need_rotate_self:
                logger.info('Failing over to standby mgr to handle key rotation of current active mgr')
                self.mgr.mgr_service.fail_over()

    def _upgrade_daemons(self, to_upgrade: List[Tuple[DaemonDescription, bool]], target_image: str, target_digests: Optional[List[str]] = None) -> None:
        assert self.upgrade_state is not None
        num = 1
        if target_digests is None:
            target_digests = []
        self._rotate_mgr_mon_auth_keys(target_image, target_digests)
        for d_entry in to_upgrade:
            # d_entry[1] is True for redeploys, False for image upgrades.
            # For NON_CEPH_IMAGE_TYPES that are supported as --daemon-types
            # targets (e.g. nvmeof), redeploys are real upgrades that must
            # count toward the --limit quota.
            is_real_upgrade = not d_entry[1] or (
                d_entry[0].daemon_type in SUPPORTED_UPGRADE_DAEMON_TYPE_FILTER_TYPES
                and d_entry[0].daemon_type not in CEPH_IMAGE_TYPES)
            if self.upgrade_state.remaining_count is not None and self.upgrade_state.remaining_count <= 0 and is_real_upgrade:
                self.mgr.log.info(
                    f'Hit upgrade limit of {self.upgrade_state.total_count}. Stopping upgrade')
                return
            d = d_entry[0]
            assert d.daemon_type is not None
            assert d.daemon_id is not None
            assert d.hostname is not None

            # make sure host has latest container image
            with self.mgr.async_timeout_handler(d.hostname, 'cephadm inspect-image'):
                out, errs, code = self.mgr.wait_async(CephadmServe(self.mgr)._run_cephadm(
                    d.hostname, '', 'inspect-image', [],
                    image=target_image, no_fsid=True, error_ok=True))
            if code or not any(d in target_digests for d in json.loads(''.join(out)).get('repo_digests', [])):
                logger.info('Upgrade: Pulling %s on %s' % (target_image,
                                                           d.hostname))
                self.upgrade_info_str = 'Pulling %s image on host %s' % (
                    target_image, d.hostname)
                with self.mgr.async_timeout_handler(d.hostname, 'cephadm pull'):
                    out, errs, code = self.mgr.wait_async(CephadmServe(self.mgr)._run_cephadm(
                        d.hostname, '', 'pull', [],
                        image=target_image, no_fsid=True, error_ok=True))
                if code:
                    self._fail_upgrade('UPGRADE_FAILED_PULL', {
                        'severity': 'warning',
                        'summary': 'Upgrade: failed to pull target image',
                        'count': 1,
                        'detail': [
                            'failed to pull %s on host %s' % (target_image,
                                                              d.hostname)],
                    })
                    return
                r = json.loads(''.join(out))
                if not any(d in target_digests for d in r.get('repo_digests', [])):
                    logger.info('Upgrade: image %s pull on %s got new digests %s (not %s), restarting' % (
                        target_image, d.hostname, r['repo_digests'], target_digests))
                    self.upgrade_info_str = 'Image %s pull on %s got new digests %s (not %s), restarting' % (
                        target_image, d.hostname, r['repo_digests'], target_digests)
                    self.upgrade_state.target_digests = r['repo_digests']
                    self._save_upgrade_state()
                    return

                self.upgrade_info_str = 'Currently upgrading %s daemons' % (d.daemon_type)

            if len(to_upgrade) > 1:
                logger.info('Upgrade: Updating %s.%s (%d/%d)' % (d.daemon_type, d.daemon_id, num, min(len(to_upgrade),
                            self.upgrade_state.remaining_count if self.upgrade_state.remaining_count is not None else 9999999)))
            else:
                logger.info('Upgrade: Updating %s.%s' %
                            (d.daemon_type, d.daemon_id))

        def _rotate_key(dspec: CephadmDaemonDeploySpec) -> bool:
            # attempts to rotate keyring. Returns boolean marking if rotation succeeded
            try:
                dspec.keyring = None
                logger.info('Rotating keyring for %s', dspec.name())
                self.mgr.key_rotate(dspec)
            except Exception as e:
                self._fail_upgrade('UPGRADE_KEY_ROTATION', {
                    'severity': 'warning',
                    'summary': f'Rotation of cephx key for daemon {dspec.name()} on host {dspec.host} failed.',
                    'count': 1,
                    'detail': [
                        f'Upgrade daemon key rotation: {dspec.name()}: {e}'
                    ],
                })
                logger.error(f'Exception during rotation of osd/mds keyrings: {str(e)}')
                return False
            return True

        insecure_key_daemons: List[str] = []
        if to_upgrade and to_upgrade[0][0].daemon_type in ['osd', 'mds']:
            # for tracking if we need to rotate the keyring of an OSD/MDS daemon
            # Since https://github.com/ceph/ceph/commit/63839dc9960fdf069c2032eb1a0df9c9540005b2
            # this can be done at upgrade time. Check if the health warning mentions the
            # OSD/MDS we're upgrading should also get a key rotation first
            # this could be done in less lines but I like keeping a note
            # of what we expect the types to be at each level since it comes
            # in as an unstructured dict we have minimal control over
            health_checks: Dict[str, Any] = json.loads(self.mgr.get('health')['json']).get('checks')
            insecure_service_key_warnings: Dict[str, Union[Dict[str, str], List[Dict[str, str]]]] = \
                health_checks.get('AUTH_INSECURE_SERVICE_KEY_TYPE', {})
            # ignoring type on this next line as mypy will complain that
            # List[Dict[str, str]] != Union[Dict[str, str], List[Dict[str, str]]]
            # but we're expecting this entry in the dict to be List[Dict[str, str]]
            insecure_key_details: List[Dict[str, str]] = insecure_service_key_warnings.get('detail', [])  # type: ignore
            for detail in insecure_key_details:
                msg: str = detail.get('message', '')
                # expected format of this error message is
                # "entity <daemon-name> using insecure key type: <key-type>"
                # for example: "entity osd.0 using insecure key type: aes"
                # If this format changes in the future this will need to
                # be updated
                if msg and 'using insecure key' in msg:
                    try:
                        dname = msg.split(' ')[1]
                        insecure_key_daemons.append(dname)
                    except Exception as e:
                        logger.error(
                            'Failed to get daemon name from insecure key warning %s: %s',
                            msg, str(e)
                        )

        for d_entry in to_upgrade:
            if self.upgrade_state.remaining_count is not None and self.upgrade_state.remaining_count <= 0 and not d_entry[1]:
                self.mgr.log.info(
                    f'Hit upgrade limit of {self.upgrade_state.total_count}. Stopping upgrade')
                return

            daemon = d_entry[0]
            daemon_spec = CephadmDaemonDeploySpec.from_daemon_description(daemon)

            if daemon_spec.daemon_type in ['osd', 'mds'] and daemon_spec.name() in insecure_key_daemons:
                # if _rotate_key fails fails it will mark the upgrade as
                # failed and return False. Otherwise returns True
                if not _rotate_key(daemon_spec):
                    return

            action = 'Upgrading' if not d_entry[1] else 'Redeploying'
            nvmeof_service: Optional[NvmeofService] = None
            gateway_disabled = (
                daemon_spec.name() in self._nvmeof_disabled_daemons
            )
            try:
                if daemon_spec.daemon_type == 'nvmeof':
                    nvmeof_service = cast(
                        NvmeofService,
                        service_registry.get_service(
                            daemon_type_to_service('nvmeof')
                        ),
                    )

                    # Only ask MON to stop a gateway which is currently
                    # running. An already-down gateway must remain repairable.
                    #
                    # If this gateway was disabled by a previous failed
                    # redeploy attempt, don't disable it again.
                    if (
                        daemon.status == DaemonDescriptionStatus.running
                        and not gateway_disabled
                        and self.mgr.spec_store.all_specs.get(
                            daemon.service_name()
                        )
                    ):
                        result, gateway_disabled = (
                            nvmeof_service.check_and_disable_gateway(
                                daemon
                            )
                        )

                        if result.retval:
                            logger.info(
                                'Upgrade: %s is not safe to stop: %s',
                                daemon.name(),
                                result.stderr,
                            )
                            continue

                        if gateway_disabled:
                            self._nvmeof_disabled_daemons.add(
                                daemon_spec.name()
                            )
                self.mgr._daemon_action(
                    daemon_spec,
                    'redeploy',
                    image=target_image if not d_entry[1] else None
                )
                if gateway_disabled:
                    assert nvmeof_service is not None
                    enable_result = nvmeof_service.enable_gateway(
                        daemon
                    )
                    if enable_result.retval:
                        raise OrchestratorError(
                            f'Failed to re-enable NVMe-oF gateway '
                            f'{daemon_spec.name()} after '
                            f'{action.lower()}: '
                            f'{enable_result.stderr}'
                        )
                    self._nvmeof_disabled_daemons.discard(
                        daemon_spec.name()
                    )
                self.mgr.cache.metadata_up_to_date[daemon_spec.host] = False
            except Exception as e:
                logger.exception(
                    'Upgrade: %s daemon %s on host %s failed',
                    action.lower(),
                    daemon_spec.name(),
                    daemon_spec.host)
                self._fail_upgrade('UPGRADE_REDEPLOY_DAEMON', {
                    'severity': 'warning',
                    'summary': f'{action} daemon {daemon_spec.name()} on host {daemon_spec.host} failed.',
                    'count': 1,
                    'detail': [
                        f'Upgrade daemon: {daemon_spec.name()}: {e}'
                    ],
                })
                return
            num += 1
            is_real_upgrade = not d_entry[1] or (
                d_entry[0].daemon_type in SUPPORTED_UPGRADE_DAEMON_TYPE_FILTER_TYPES
                and d_entry[0].daemon_type not in CEPH_IMAGE_TYPES)
            if self.upgrade_state.remaining_count is not None and is_real_upgrade:
                self.upgrade_state.remaining_count -= 1
                self._save_upgrade_state()

    def _handle_need_upgrade_self(self, need_upgrade_self: bool, upgrading_mgrs: bool) -> None:
        if need_upgrade_self:
            try:
                self.mgr.mgr_service.fail_over()
            except OrchestratorError as e:
                self._fail_upgrade('UPGRADE_NO_STANDBY_MGR', {
                    'severity': 'warning',
                    'summary': f'Upgrade: {e}',
                    'count': 1,
                    'detail': [
                        'The upgrade process needs to upgrade the mgr, '
                        'but it needs at least one standby to proceed.',
                    ],
                })
                return

            return  # unreachable code, as fail_over never returns
        elif upgrading_mgrs:
            if 'UPGRADE_NO_STANDBY_MGR' in self.mgr.health_checks:
                del self.mgr.health_checks['UPGRADE_NO_STANDBY_MGR']
                self.mgr.set_health_checks(self.mgr.health_checks)

    def _set_container_images(self, daemon_type: str, target_image: str, image_settings: Dict[str, str]) -> None:
        # push down configs
        daemon_type_section = name_to_config_section(daemon_type)
        if image_settings.get(daemon_type_section) != target_image:
            logger.info('Upgrade: Setting container_image for all %s' %
                        daemon_type)
            self.mgr.set_container_image(daemon_type_section, target_image)
        to_clean = []
        for section in image_settings.keys():
            if section.startswith(name_to_config_section(daemon_type) + '.'):
                to_clean.append(section)
        if to_clean:
            logger.debug('Upgrade: Cleaning up container_image for %s' %
                         to_clean)
            for section in to_clean:
                ret, image, err = self.mgr.check_mon_command({
                    'prefix': 'config rm',
                    'name': 'container_image',
                    'who': section,
                })

    def _complete_osd_upgrade(self, target_major: str, target_major_name: str) -> None:
        osdmap = self.mgr.get("osd_map")
        osd_min_name = osdmap.get("require_osd_release", "argonaut")
        osd_min = ceph_release_to_major(osd_min_name)
        if osd_min < int(target_major):
            logger.info(
                f'Upgrade: Setting require_osd_release to {target_major} {target_major_name}')
            try:
                ret, out, err = self.mgr.check_mon_command({
                    'prefix': 'osd require-osd-release',
                    'release': target_major_name,
                })
            except MonCommandFailed as e:
                # recently it was changed so that `ceph osd require-osd-release`
                # will fail if run on a cluster with no OSDs unless --yes-i-really-mean-it
                # is passed. If we get that specific failure and we actually have no OSD
                # daemons, we should just try to pass the flag
                if "no OSDs are up" in str(e):
                    if not self.mgr.cache.get_daemons_by_type('osd'):
                        # this is the case where we actually have no OSDs in the cluster
                        ret, _, err = self.mgr.check_mon_command({
                            'prefix': 'osd require-osd-release',
                            'release': target_major_name,
                            'yes_i_really_mean_it': True
                        })
                    else:
                        # this is the case where we do have OSDs listed, but none of them are up
                        raise OrchestratorError(
                            'All OSDs down, causing a failure setting the minimum required OSD release. '
                            'If you are sure you\'d like to move forward, please run '
                            '"ceph osd require-osd-release --yes-i-really-mean-it" then resume the upgrade')
                else:
                    raise

    def _complete_mds_upgrade(self) -> None:
        assert self.upgrade_state is not None
        if self.upgrade_state.fail_fs:
            for fs in self.mgr.get("fs_map")['filesystems']:
                fs_name = fs['mdsmap']['fs_name']
                self.mgr.log.info('Upgrade: Setting filesystem '
                                  f'{fs_name} Joinable')
                try:
                    ret, _, err = self.mgr.check_mon_command({
                        'prefix': 'fs set',
                        'fs_name': fs_name,
                        'var': 'joinable',
                        'val': 'true',
                    })
                except Exception as e:
                    logger.error("Failed to set fs joinable "
                                 f"true due to {e}")
                    raise OrchestratorError("Failed to set"
                                            "fs joinable true"
                                            f"due to {e}")
                if not self._wait_for_fs_mdss_active(fs_name):
                    raise OrchestratorError(
                        f'MDS daemons for filesystem {fs_name} did not become '
                        f'up:active after fail_fs upgrade')
        elif self.upgrade_state.fs_original_max_mds:
            for fs in self.mgr.get("fs_map")['filesystems']:
                fscid = fs["id"]
                fs_name = fs['mdsmap']['fs_name']
                new_max = self.upgrade_state.fs_original_max_mds.get(fscid, 1)
                if new_max > 1:
                    self.mgr.log.info('Upgrade: Scaling up filesystem %s max_mds to %d' % (
                        fs_name, new_max
                    ))
                    ret, _, err = self.mgr.check_mon_command({
                        'prefix': 'fs set',
                        'fs_name': fs_name,
                        'var': 'max_mds',
                        'val': str(new_max),
                    })

            self.upgrade_state.fs_original_max_mds = {}
            self._save_upgrade_state()
        if self.upgrade_state.fs_original_allow_standby_replay:
            for fs in self.mgr.get("fs_map")['filesystems']:
                fscid = fs["id"]
                fs_name = fs['mdsmap']['fs_name']
                asr = self.upgrade_state.fs_original_allow_standby_replay.get(fscid, False)
                if asr:
                    self.mgr.log.info('Upgrade: Enabling allow_standby_replay on filesystem %s' % (
                        fs_name
                    ))
                    ret, _, err = self.mgr.check_mon_command({
                        'prefix': 'fs set',
                        'fs_name': fs_name,
                        'var': 'allow_standby_replay',
                        'val': '1'
                    })

            self.upgrade_state.fs_original_allow_standby_replay = {}
            self._save_upgrade_state()

    def _is_current_crush_bucket_upgrade_done(
        self,
        target_digests: Optional[List[str]],
        target_name: str,
    ) -> bool:
        """
        True when every OSD in the current CRUSH bucket matches the target image,
        confirmed via the mon's ok-to-upgrade state and cached daemon digests.
        """
        assert self.upgrade_state is not None
        bucket_name = self.upgrade_state.crush_bucket_name
        if not bucket_name:
            # Not in bucket-scoped mode.
            return False

        if target_digests is None:
            target_digests = []

        # Refresh after mgr failover, or until mon reports the bucket is upgraded.
        if (
            self._ok_to_upgrade_osds_in_crush_bucket is None
            or not self._ok_to_upgrade_all_osds_upgraded
        ):
            known_ok_to_upgrade: List[str] = []
            if not self._wait_for_ok_to_upgrade_osd_batch(known_ok_to_upgrade):
                # Mon call failed or retries exhausted; try again next tick.
                return False
            if known_ok_to_upgrade:
                # Mon still has OSDs in this bucket it would need to approve.
                return False

        if not self._ok_to_upgrade_all_osds_upgraded:
            # Mon hasn't confirmed every OSD in this bucket is upgraded yet.
            return False

        # Cross-check cached daemon digests for this bucket's OSDs against the target image.
        bucket_osd_names = self._ok_to_upgrade_osds_in_crush_bucket or set()
        for daemon in self.mgr.cache.get_daemons_by_type('osd'):
            if daemon.name() not in bucket_osd_names:
                # Not part of the current bucket.
                continue
            if daemon.daemon_type not in CEPH_IMAGE_TYPES:
                continue
            matches_target = (
                (self.mgr.use_repo_digest and daemon.matches_digests(target_digests))
                or (not self.mgr.use_repo_digest and daemon.matches_image_name(target_name))
            )
            if not matches_target:
                # At least one OSD in the bucket hasn't picked up the new image yet.
                logger.info(
                    'Upgrade: Waiting for %s in crush_bucket=%r to match target image',
                    daemon.name(),
                    bucket_name,
                )
                return False

        # Every OSD in the bucket (per cache) matches the target image.
        logger.info('Upgrade: All OSDs in crush_bucket=%r match target image', bucket_name)
        return True

    def _crush_bucket_upgrade_info_str(self, bucket_name: str) -> str:
        """Status line for bucket-scoped OSD upgrade; adds progress in auto-iterate mode."""
        msg = f'Currently upgrading osd daemons in {bucket_name}'
        st = self.upgrade_state
        if not st or not st.crush_iterative_bucket_names:
            # Single-bucket mode: no queue, no progress suffix.
            return msg
        try:
            current_index = st.crush_iterative_bucket_names.index(bucket_name)
        except ValueError:
            # Bucket not in the frozen queue; fall back to the plain message.
            return msg
        # Build the "(N buckets complete, M in progress)" suffix.
        total = len(st.crush_iterative_bucket_names)
        complete = current_index
        in_progress = total - current_index
        complete_noun = 'bucket' if complete == 1 else 'buckets'
        return (
            f'{msg} ({complete} {complete_noun} complete, '
            f'{in_progress} in progress)'
        )

    def _advance_to_next_crush_bucket(self) -> bool:
        """
        Sets crush_bucket_name to the next entry in crush_iterative_bucket_names,
        resets the cached ok-to-upgrade state, and persists both so mgr failover
        resumes auto-iterate from here. Returns False for single-bucket mode or
        when the queue is exhausted.
        """
        st = self.upgrade_state
        assert st is not None
        queue = st.crush_iterative_bucket_names
        if not queue or not st.crush_bucket_name:
            # Single-bucket mode or no CRUSH bucket scope; nothing to advance.
            return False

        try:
            current_index = queue.index(st.crush_bucket_name)
        except ValueError:
            # Current bucket dropped from the queue; don't guess, stay put.
            logger.error(
                'Upgrade: crush_bucket_name=%r not in queue %s; not advancing',
                st.crush_bucket_name,
                queue,
            )
            return False

        next_index = current_index + 1
        if next_index >= len(queue):
            # Queue exhausted; caller handles final completion.
            logger.info(
                'Upgrade: Finished last crush bucket %r (%s/%s)',
                st.crush_bucket_name,
                len(queue),
                len(queue),
            )
            return False

        # Advance the cursor and persist immediately so mgr failover resumes from here.
        next_bucket = queue[next_index]
        logger.info(
            'Upgrade: Finished crush_bucket=%r (%s/%s); advancing to %r',
            st.crush_bucket_name,
            next_index,
            len(queue),
            next_bucket,
        )
        st.crush_bucket_name = next_bucket
        self._ok_to_upgrade_all_osds_upgraded = False
        self._ok_to_upgrade_osds_in_crush_bucket = None
        self._save_upgrade_state()
        self.upgrade_info_str = self._crush_bucket_upgrade_info_str(next_bucket)
        return True

    def _filtered_scope_up_to_date(
        self,
        target_digests: Optional[List[str]],
        target_name: str,
        daemons: Optional[List[DaemonDescription]] = None,
    ) -> bool:
        assert self.upgrade_state is not None
        if target_digests is None:
            target_digests = []
        if daemons is None:
            daemons = self._get_filtered_daemons()

        if self.mgr.use_agent:
            hosts: Set[str] = set()
            if self.upgrade_state.hosts is not None:
                hosts.update(self.upgrade_state.hosts)
            for d in daemons:
                if d.hostname is not None:
                    hosts.add(d.hostname)
            for hostname in hosts:
                if not self.mgr.cache.host_metadata_up_to_date(hostname):
                    logger.info(
                        'Upgrade: Waiting for host %s metadata before completing',
                        hostname,
                    )
                    self.mgr.agent_helpers._request_ack_all_not_up_to_date()
                    return False

        for d in daemons:
            if d.daemon_type not in CEPH_IMAGE_TYPES:
                continue
            if (
                (self.mgr.use_repo_digest and d.matches_digests(target_digests))
                or (not self.mgr.use_repo_digest and d.matches_image_name(target_name))
            ):
                continue
            logger.info(
                'Upgrade: Waiting for %s to match target image before completing',
                d.name(),
            )
            return False
        return True

    def _mark_upgrade_complete(self, target_digests: Optional[List[str]], target_image: str) -> None:
        if not self.upgrade_state:
            logger.debug('_mark_upgrade_complete upgrade already marked complete, exiting')
            return

        logger.info('Upgrade: checking if all mon, mgr, OSD, mds daemons upgraded before changing service cipher')
        daemons_to_check = (
            self.mgr.cache.get_daemons_by_service('mon')
            + self.mgr.cache.get_daemons_by_service('mgr')
            + self.mgr.cache.get_daemons_by_type('osd')
            + self.mgr.cache.get_daemons_by_type('mds')
        )
        assert target_digests is not None
        _, still_needing_upgrade, __, ___ = self._detect_need_upgrade(daemons_to_check, target_digests, target_image)
        if not still_needing_upgrade:
            # set the default service cipher to whatever
            # the preference is this release
            ret, image, err = self.mgr.check_mon_command({
                'prefix': 'mon set',
                'name': 'auth_service_cipher',
                'value': SERVICE_CIPHER,
            })
        else:
            logger.info('Found mon/mgr/OSD/mds daemons still needing upgrade. Service cipher not set')

        # TODO: remove me when we're sure the entry this removes can't be
        # present. I think that's N+2 for the latest version we did an initial
        # release for for the CVE that required updating the keys to aes256k
        self._clear_rotated_daemon_entry()

        if self.upgrade_state.health_warnings_muted:
            self._unmute_upgrade_related_health_warnings()

        if getattr(self.upgrade_state, 'noautoscale_set', False):
            self._unset_noautoscale()
            self.upgrade_state.noautoscale_set = False
        self._restore_availability_tracking()
        logger.info('Upgrade: Complete!')
        self.mgr.version_tracker.update_cluster_version_status(upgrade_state=self.upgrade_state, status=UpgradeStatus.COMPLETE)
        if self.upgrade_state.progress_id:
            self.mgr.remote('progress', 'complete',
                            self.upgrade_state.progress_id)
        self.upgrade_state = None
        self._ok_to_upgrade_osds_in_crush_bucket = None
        self._save_upgrade_state()

    def _do_upgrade(self):
        # type: () -> None
        if not self.upgrade_state:
            logger.debug('_do_upgrade no state, exiting')
            return

        if self.mgr.offline_hosts:
            # offline host(s), on top of potential connection errors when trying to upgrade a daemon
            # or pull an image, can cause issues where daemons are never ok to stop. Since evaluating
            # whether or not that risk is present for any given offline hosts is a difficult problem,
            # it's best to just fail upgrade cleanly so user can address the offline host(s)

            # the HostConnectionError expects a hostname and addr, so let's just take
            # one at random. It doesn't really matter which host we say we couldn't reach here.
            hostname: str = list(self.mgr.offline_hosts)[0]
            addr: str = self.mgr.inventory.get_addr(hostname)
            raise HostConnectionError(f'Host(s) were marked offline: {self.mgr.offline_hosts}', hostname, addr)

        target_image = self.target_image
        target_id = self.upgrade_state.target_id
        target_digests = self.upgrade_state.target_digests
        target_version = self.upgrade_state.target_version

        prepull = self.image_prepull.enabled()

        first = False
        first_host: Optional[str] = None
        need_metadata = not target_id or not target_version or not target_digests
        if need_metadata:
            # Serial pull on one host is the source of target metadata. Pre-pull
            # then distributes self.target_image (digest by default) in batches.
            logger.info('Upgrade: First pull of %s' % target_image)
            self.upgrade_info_str = 'Doing first pull of %s image' % (target_image)
            if prepull:
                # The long-timeout pull runs as a background task so the
                # serve loop keeps running; completion is polled on later
                # serve iterations.
                outcome = self.image_prepull.first_pull_start_or_poll(target_image)
                if outcome is None:
                    return
                kind, value = outcome
                if kind == 'error':
                    self._fail_upgrade('UPGRADE_FAILED_PULL', {
                        'severity': 'warning',
                        'summary': 'Upgrade: failed to pull target image',
                        'count': 1,
                        'detail': [str(value)],
                    })
                    return
                target_id, target_version, target_digests = value
                first_host = self.image_prepull.first_pull_host
            else:
                try:
                    with self.mgr.async_timeout_handler(
                            f'cephadm inspect-image (image {target_image})'):
                        target_id, target_version, target_digests = self.mgr.wait_async(
                            CephadmServe(self.mgr)._get_container_image_info(target_image))
                except OrchestratorError as e:
                    self._fail_upgrade('UPGRADE_FAILED_PULL', {
                        'severity': 'warning',
                        'summary': 'Upgrade: failed to pull target image',
                        'count': 1,
                        'detail': [str(e)],
                    })
                    return
            version_token = _short_ceph_version(target_version)
            if not version_token:
                self._fail_upgrade('UPGRADE_FAILED_PULL', {
                    'severity': 'warning',
                    'summary': 'Upgrade: failed to pull target image',
                    'count': 1,
                    'detail': ['unable to extract ceph version from container'],
                })
                return
            self.upgrade_state.target_id = target_id
            # Short token from ``ceph version …`` inside the target image; this
            # is what the monitor expects for ``osd ok-to-upgrade`` ceph_version
            # (may differ from CLI --ceph-version, e.g. full build id vs tag).
            self.upgrade_state.target_version = version_token
            self.upgrade_state.target_digests = target_digests
            self._save_upgrade_state()
            target_image = self.target_image
            target_version = self.upgrade_state.target_version
            first = True

        if target_digests is None:
            target_digests = []
        assert target_version is not None
        if target_version.startswith('ceph version '):
            # tolerate/fix upgrade state from older version
            self.upgrade_state.target_version = target_version.split(' ')[2]
            target_version = self.upgrade_state.target_version
        (target_major, _) = target_version.split('.', 1)
        target_major_name = self.mgr.lookup_release_name(int(target_major))

        if first:
            self._announce_target(target_version, target_digests)

        version_error = self._check_target_version(target_version)
        if version_error:
            self._fail_upgrade('UPGRADE_BAD_TARGET_VERSION', {
                'severity': 'error',
                'summary': f'Upgrade: cannot upgrade/downgrade to {target_version}',
                'count': 1,
                'detail': [version_error],
            })
            return

        isa_errors = self.check_host_cpu_isa_level(
            target_version, hosts=self.upgrade_state.hosts)
        if isa_errors:
            self._fail_upgrade('UPGRADE_INCOMPATIBLE_HOST_CPU', {
                'severity': 'error',
                'summary': f'Upgrade: {len(isa_errors)} host(s) have a CPU '
                           f'that cannot run ceph version {target_version}',
                'count': len(isa_errors),
                'detail': self._host_cpu_isa_error_detail(isa_errors),
            })
            return

        if prepull:
            daemons = self._get_filtered_daemons()
            hosts = self.image_prepull.get_upgrade_scope_hosts(daemons)
            if first and first_host and first_host in hosts:
                self.image_prepull.mark_host_done(first_host)
            if hosts and not self.image_prepull.all_hosts_done(hosts):
                result = self.image_prepull.pre_pull_next_batch(
                    self.target_image, target_digests, hosts)
                if result != PrePullBatchResult.COMPLETE:
                    return

        image_settings = self.get_distinct_container_image_settings()

        self._ensure_upgrade_health_mutes()
        self._ensure_availability_tracking_disabled()
        daemons = self._get_filtered_daemons()
        upgraded_daemon_count: int = 0
        for daemon_type in CEPH_UPGRADE_ORDER:
            if self.upgrade_state.remaining_count is not None and self.upgrade_state.remaining_count <= 0:
                # we hit our limit and should end the upgrade
                # except for cases where we only need to redeploy, but not actually upgrade
                # the image (which we don't count towards our limit). This case only occurs with mgr
                # and monitoring/mgmt-gateway daemons. Additionally, this case is only valid if
                # the active mgr is already upgraded.
                # NON_CEPH_IMAGE_TYPES that are supported as --daemon-types targets
                # (e.g. nvmeof) get real upgrades and must respect the limit.
                redeploy_only_types = [t for t in NON_CEPH_IMAGE_TYPES
                                       if t not in SUPPORTED_UPGRADE_DAEMON_TYPE_FILTER_TYPES]
                if any(d in target_digests for d in self.mgr.get_active_mgr_digests()):
                    if daemon_type not in redeploy_only_types and daemon_type != 'mgr':
                        continue
                else:
                    self._mark_upgrade_complete(target_digests, target_image)
                    return
            logger.debug('Upgrade: Checking %s daemons' % daemon_type)
            daemons_of_type = [d for d in daemons if d.daemon_type == daemon_type]

            # need_upgrade_self: True if the daemon is active mgr itself and needs to be upgraded
            # need_upgrade: List of daemons that need to be upgraded
            # need_upgrade_deployer: List of daemons that need to be redeployed
            # done: Number of daemons that have been upgraded
            need_upgrade_self, need_upgrade, need_upgrade_deployer, done = self._detect_need_upgrade(
                daemons_of_type, target_digests, target_image)
            upgraded_daemon_count += done
            progress = upgraded_daemon_count / len(daemons) if len(daemons) > 0 else 0.0
            self._update_upgrade_progress(progress)

            # make sure mgr and monitoring stack daemons are properly redeployed in staggered upgrade scenarios
            # The idea here is to upgrade the mointoring daemons after the mgr is done upgrading as
            # that means cephadm and the dashboard modules themselves have been upgraded
            if daemon_type == 'mgr' or daemon_type in MONITORING_STACK_TYPES:
                if any(d in target_digests for d in self.mgr.get_active_mgr_digests()):
                    need_upgrade_names = [d[0].name() for d in need_upgrade] + \
                        [d[0].name() for d in need_upgrade_deployer]
                    dds = [d for d in self.mgr.cache.get_daemons_by_type(
                        daemon_type) if d.name() not in need_upgrade_names]
                    need_upgrade_active, n1, n2, __ = self._detect_need_upgrade(dds, target_digests, target_image)
                    if not n1:
                        if not need_upgrade_self and need_upgrade_active:
                            need_upgrade_self = True
                        need_upgrade_deployer += n2
                else:
                    # no point in trying to redeploy with new version if active mgr is not on the new version
                    need_upgrade_deployer = []
            elif daemon_type in NON_CEPH_IMAGE_TYPES:
                # Also handle daemons that are not on the ceph image but aren't monitoring daemons.
                # This needs to be handled differently than the monitoring daemons as the nvmeof daemon,
                # which falls in this category, relies on the mons being upgraded as well. This block
                # sets these daemon types to be upgraded only when all ceph image daemons have been upgraded
                if any(d in target_digests for d in self.mgr.get_active_mgr_digests()):
                    ceph_daemons = [d for d in self.mgr.cache.get_daemons() if d.daemon_type in CEPH_IMAGE_TYPES]
                    _, n1, n2, __ = self._detect_need_upgrade(ceph_daemons, target_digests, target_image)
                    if not n1 and not n2:
                        # no ceph daemons need upgrade.
                        # Types selectable via --daemon-types (nvmeof) are already in
                        # daemons_of_type, which honours the upgrade filters, reading
                        # the cache here would redeploy them cluster wide. The rest
                        # can never be filtered, so they come from the cache.
                        if daemon_type not in SUPPORTED_UPGRADE_DAEMON_TYPE_FILTER_TYPES:
                            need_upgrade_names = [d[0].name() for d in need_upgrade] + \
                                [d[0].name() for d in need_upgrade_deployer]
                            dds = [d for d in self.mgr.cache.get_daemons_by_daemon_type(
                                daemon_type) if d.name() not in need_upgrade_names]
                            _, ___, n2, ____ = self._detect_need_upgrade(dds, target_digests, target_image)
                            need_upgrade_deployer += n2
                    else:
                        # don't upgrade if ceph image daemons are not yet fully upgraded.
                        need_upgrade_deployer = []

            if any(d in target_digests for d in self.mgr.get_active_mgr_digests()):
                # only after the mgr itself is upgraded can we expect daemons to have
                # deployed_by == target_digests
                need_upgrade += need_upgrade_deployer

            # prepare filesystems for daemon upgrades?
            if (
                daemon_type == 'mds'
                and need_upgrade
                and not self._prepare_for_mds_upgrade(target_major, [d_entry[0] for d_entry in need_upgrade])
            ):
                return

            if need_upgrade:
                self.upgrade_info_str = 'Currently upgrading %s daemons' % (daemon_type)
                if (
                    daemon_type == 'osd'
                    and self._upgrade_uses_ok_to_upgrade_for_osds()
                    and self.upgrade_state.crush_bucket_name
                ):
                    self.upgrade_info_str = self._crush_bucket_upgrade_info_str(
                        self.upgrade_state.crush_bucket_name)

            _continue, to_upgrade = self._to_upgrade(need_upgrade, target_image)
            if not _continue:
                return
            self._upgrade_daemons(to_upgrade, target_image, target_digests)
            if to_upgrade:
                return

            self._handle_need_upgrade_self(need_upgrade_self, daemon_type == 'mgr')

            # following bits of _do_upgrade are for completing upgrade for given
            # types. If we haven't actually finished upgrading all the daemons
            # of this type, we should exit the loop here
            _, n1, n2, _ = self._detect_need_upgrade(
                self.mgr.cache.get_daemons_by_daemon_type(daemon_type), target_digests, target_image)
            if n1 or n2:
                continue

            # complete mon upgrade?
            if daemon_type == 'mon':
                if not self.mgr.get("have_local_config_map"):
                    logger.info('Upgrade: Restarting mgr now that mons are running pacific')
                    need_upgrade_self = True

            self._handle_need_upgrade_self(need_upgrade_self, daemon_type == 'mgr')

            # make sure 'ceph versions' agrees
            ret, out_ver, err = self.mgr.check_mon_command({
                'prefix': 'versions',
            })
            j = json.loads(out_ver)
            for version, count in j.get(daemon_type, {}).items():
                short_version = version.split(' ')[2]
                if short_version != target_version:
                    logger.warning(
                        'Upgrade: %d %s daemon(s) are %s != target %s' %
                        (count, daemon_type, short_version, target_version))

            self._set_container_images(daemon_type, target_image, image_settings)

            # complete osd upgrade?
            # Bucket-scoped runs may still have other buckets pending; completion
            # is handled after the last bucket instead, further down.
            if daemon_type == 'osd' and not self._upgrade_uses_ok_to_upgrade_for_osds():
                self._complete_osd_upgrade(target_major, target_major_name)

            # complete mds upgrade?
            if daemon_type == 'mds':
                self._complete_mds_upgrade()

            # Make sure all metadata is up to date before saying we are done upgrading this daemon type
            if self.mgr.use_agent and not self.mgr.cache.all_host_metadata_up_to_date():
                self.mgr.agent_helpers._request_ack_all_not_up_to_date()
                return

            logger.debug('Upgrade: Upgraded %s daemon(s).' % daemon_type)

        # --limit hit: no more OSDs will be redeployed this round, so stop
        # here instead of polling osd ok-to-upgrade.
        if (
            self._upgrade_uses_ok_to_upgrade_for_osds()
            and self.upgrade_state.remaining_count is not None
            and self.upgrade_state.remaining_count <= 0
        ):
            self._mark_upgrade_complete(target_digests, target_image)
            return

        # CRUSH bucket scope only block:
        # Each tick checks if the current bucket is done.
        #   if yes, it advances to the next bucket, returns, and waits for the next tick.
        #   if no, it updates the upgrade info string, returns, and waits for the next tick.
        #
        # If there's no next bucket, checks whether every OSD cluster-wide now matches
        # the target and only then does the real "upgrade complete" cleanup.
        if self._upgrade_uses_ok_to_upgrade_for_osds():
            assert self.upgrade_state is not None
            if not self._is_current_crush_bucket_upgrade_done(
                    target_digests, self.upgrade_state._target_name):
                assert self.upgrade_state.crush_bucket_name is not None
                self.upgrade_info_str = self._crush_bucket_upgrade_info_str(
                    self.upgrade_state.crush_bucket_name)
                return
            if self._advance_to_next_crush_bucket():
                return

            # Last/only bucket done. Check every OSD cluster-wide, independently
            # of the bucket filter, before completing the osd upgrade.
            if self._filtered_scope_up_to_date(
                    target_digests, self.upgrade_state._target_name,
                    daemons=self.mgr.cache.get_daemons_by_type('osd')):
                logger.info('Upgrade: Finalizing container_image settings')
                self.mgr.set_container_image('global', target_image)
                for daemon_type in CEPH_UPGRADE_ORDER:
                    ret, image, err = self.mgr.check_mon_command({
                        'prefix': 'config rm',
                        'name': 'container_image',
                        'who': name_to_config_section(daemon_type),
                    })
                self._complete_osd_upgrade(target_major, target_major_name)
            else:
                logger.info(
                    'Upgrade: Crush bucket-scoped run complete; other OSDs remain '
                    'off-target, skipping osd upgrade completion')
            self._mark_upgrade_complete(target_digests, target_image)
            return

        # clean up
        logger.info('Upgrade: Finalizing container_image settings')
        self.mgr.set_container_image('global', target_image)

        for daemon_type in CEPH_UPGRADE_ORDER:
            ret, image, err = self.mgr.check_mon_command({
                'prefix': 'config rm',
                'name': 'container_image',
                'who': name_to_config_section(daemon_type),
            })

        # Limited (--limit) upgrades end when the batch quota is exhausted,
        # even if other daemons in the filter still need the target image.
        if (
            self.upgrade_state.remaining_count is not None
            and self.upgrade_state.remaining_count <= 0
        ):
            self._mark_upgrade_complete(target_digests, target_image)
            return

        if not self._filtered_scope_up_to_date(
            target_digests, self.upgrade_state._target_name,
        ):
            return
        self._mark_upgrade_complete(target_digests, target_image)
        return
