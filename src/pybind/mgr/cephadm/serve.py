import asyncio
import datetime
import ipaddress
import hashlib
import json
import logging
import uuid
import os
import time
from collections import defaultdict
from typing import TYPE_CHECKING, Optional, List, cast, Dict, Any, Union, Tuple, Set, \
    DefaultDict, Callable

from ceph.deployment import inventory
from ceph.deployment.drive_group import DriveGroupSpec
from ceph.deployment.service_spec import (
    ArgumentList,
    ArgumentSpec,
    CustomContainerSpec,
    PlacementSpec,
    RGWSpec,
    ServiceSpec,
    IngressSpec,
)
from ceph.utils import datetime_now

import orchestrator
from orchestrator import OrchestratorError, set_exception_subject, OrchestratorEvent, \
    DaemonDescriptionStatus, daemon_type_to_service
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec, DaemonDeployContext
from cephadm.schedule import HostAssignment, HostSelector
from cephadm.autotune import MemoryAutotuner
from cephadm.inventory import spec_snapshot
from cephadm.utils import forall_hosts, cephadmNoImage, is_repo_digest, \
    CephadmNoImage, CEPH_TYPES, ContainerInspectInfo, SpecialHostLabels, \
    build_ceph_volume_cmd
from mgr_module import MonCommandFailed
from mgr_util import format_bytes
from cephadm.services.service_registry import service_registry
from cephadm.services.nfs import NFSService
from cephadm.services.ingress import IngressService
from cephadm.services.nvmeof import NvmeofService

from . import utils
from . import exchange
from . import ssh

if TYPE_CHECKING:
    from cephadm.module import CephadmOrchestrator

logger = logging.getLogger(__name__)

REQUIRES_POST_ACTIONS = ['grafana', 'iscsi', 'prometheus', 'alertmanager', 'rgw', 'nvmeof', 'mgmt-gateway', 'jaeger']
# Daemons not systemd-enabled on deploy, mgr start them when not user stopped
DISABLED_SERVICES = ['nfs', 'keepalived']

CEPHADM_EXE = ssh.RemoteExecutable('/usr/bin/cephadm')
DAEMON_RETRY_INTERVAL_SECONDS = 10


class _PhaseTimer:
    """Wall-clock time of the steps of a remote cephadm call (SSH
    connection, command, cephadm binary check and copy), for the log."""

    def __init__(self) -> None:
        self._start = self._last = time.monotonic()
        self.phases: List[Tuple[str, float]] = []

    def mark(self, phase: str) -> None:
        now = time.monotonic()
        self.phases.append((phase, now - self._last))
        self._last = now

    def summary(self) -> str:
        total = time.monotonic() - self._start
        steps = ', '.join(f'{phase} {secs:.2f}s' for phase, secs in self.phases)
        return f'{total:.2f}s ({steps})'


class CephadmServe:
    """
    This module contains functions that are executed in the
    serve() thread. Thus they don't block the CLI.

    Please see the `Note regarding network calls from CLI handlers`
    chapter in the cephadm developer guide.

    On the other hand, These function should *not* be called form
    CLI handlers, to avoid blocking the CLI
    """

    def __init__(self, mgr: "CephadmOrchestrator"):
        self.mgr: "CephadmOrchestrator" = mgr
        self.log = logger
        self.last_certificates_check: Optional[datetime.datetime] = None
        self._daemon_retry_requested = False
        # Per serve-loop-pass bookkeeping used to record the last spec that was
        # fully applied (``ceph orch spec last-success get``).
        # service_name -> snapshot of the spec revision that was applied
        self._applied_spec_snapshots: dict[str, dict[str, Any]] = {}
        # services whose apply was skipped or failed in this pass
        self._incomplete_specs: set[str] = set()

    def serve(self) -> None:
        """
        The main loop of cephadm.

        A command handler will typically change the declarative state
        of cephadm. This loop will then attempt to apply this new state.
        """
        self.log.debug("serve starting")

        while self.mgr.run:
            self.log.debug("serve loop start")
            self._daemon_retry_requested = False

            try:

                self.convert_tags_to_repo_digest()

                # refresh daemons
                self.log.debug('refreshing hosts and daemons')
                self._refresh_hosts_and_daemons()

                self._check_for_strays()

                self._update_paused_health()
                self.mgr.update_maintenance_healthcheck()

                if self.mgr.need_connect_dashboard_rgw and self.mgr.config_dashboard:
                    self.mgr.need_connect_dashboard_rgw = False
                    if 'dashboard' in self.mgr.get('mgr_map')['modules']:
                        self.log.info('Checking dashboard <-> RGW credentials')
                        self.mgr.remote('dashboard', 'set_rgw_credentials')

                if not self.mgr.paused:
                    self._run_async_actions()

                    removal_queue_result = self.mgr.to_remove_osds.process_removal_queue()
                    self.log.debug(f'process_removal_queue() returned = {removal_queue_result}')
                    if removal_queue_result:
                        continue

                    self.mgr.migration.migrate()
                    if self.mgr.migration.is_migration_ongoing():
                        continue

                    # Must run before _apply_all_services(): only an active
                    # agent spec is applied, and use_agent owns that spec.
                    if self.mgr.agent_helpers._handle_use_agent_setting():
                        continue

                    if self._apply_all_services():
                        continue  # did something, refresh

                    self._check_daemons()

                    try:
                        self._record_last_working_specs()
                    except Exception as e:
                        # a reporting feature must not stop the serve loop
                        self.log.exception(f'Failed to record last working specs: {e}')

                    self._check_certificates()

                    self._purge_deleted_services()

                    self._check_for_moved_osds()

                    self._retry_failed_operations()

                    if self.mgr.node_proxy_service.handle_hw_monitoring_setting():
                        continue

                    if self.mgr.upgrade.continue_upgrade():
                        continue

                    # refresh node-proxy cache
                    self.mgr.node_proxy_cache.load()

            except OrchestratorError as e:
                if e.event_subject:
                    self.mgr.events.from_orch_error(e)

            self.log.debug("serve loop sleep")
            self._serve_sleep()
            self.log.debug("serve loop wake")
        self.log.debug("serve exit")

    def _check_certificates(self) -> None:

        if self.mgr.certificate_check_period == 0:
            # certificate check has been disabled by the user
            return

        # Check certificates if:
        # - This is the first time (startup, last_certificates_check is None)
        # - We are running in certificates check debug mode (for testing only)
        # - Or the elapsed time is greater than or equal to the configured check period
        check_certificates = (
            self.last_certificates_check is None
            or self.mgr.certificate_check_debug_mode
            or (datetime_now() - self.last_certificates_check).days >= self.mgr.certificate_check_period
        )

        if check_certificates:
            self.log.debug('_check_certificates')
            self.last_certificates_check = datetime_now()
            services_to_reconfig, _ = self.mgr.cert_mgr.check_services_certificates(fix_issues=True)
            for svc in services_to_reconfig:
                self.log.info(f'certmgr: certificate has changed, reconfiguring service {svc}')
                self.mgr.service_action('reconfig', svc)

    def _serve_sleep(self) -> None:
        candidates = [
            self.mgr.host_check_interval,
            self.mgr.facts_cache_timeout,
            self.mgr.daemon_cache_timeout,
            self.mgr.device_cache_timeout,
            self.mgr.stray_daemon_check_interval,
        ]
        if self.mgr.use_agent:
            # _agent_down() only runs once per serve loop, so cap the sleep at
            # down_mult refresh periods. A future larger refactor is to run
            # agent-down detection on its own thread.
            # Use the effective refresh period: agent_refresh_rate is -1 in
            # auto mode, which would always give the 30 s floor.
            down_mult = max(self.mgr.agent_down_multiplier, 1.5)
            refresh_rate = self.mgr.http_server.agent.compute_agents_refrsh_rate()
            candidates.append(int(down_mult * refresh_rate))
        if self._daemon_retry_requested:
            sleep_interval = DAEMON_RETRY_INTERVAL_SECONDS
        else:
            sleep_interval = max(30, min(candidates))

        self.log.debug('Sleeping for %d seconds', sleep_interval)
        self.mgr.event.wait(sleep_interval)
        self.mgr.event.clear()

    def _update_paused_health(self) -> None:
        self.log.debug('_update_paused_health')
        if self.mgr.paused:
            self.mgr.set_health_warning('CEPHADM_PAUSED', 'cephadm background work is paused', 1, [
                                        "'ceph orch resume' to resume"])
        else:
            self.mgr.remove_health_warning('CEPHADM_PAUSED')

    def _autotune_host_memory(self, host: str) -> None:
        total_mem = self.mgr.cache.get_facts(host).get('memory_total_kb', 0)
        if not total_mem:
            val = None
        else:
            total_mem *= 1024   # kb -> bytes
            self.log.debug(f'Autotuning memory for host {host} with '
                           f'{total_mem} total bytes of memory and '
                           f'{self.mgr.autotune_memory_target_ratio} target ratio')
            total_mem *= self.mgr.autotune_memory_target_ratio
            a = MemoryAutotuner(
                daemons=self.mgr.cache.get_daemons_by_host(host),
                config_get=self.mgr.get_foreign_ceph_option,
                total_mem=total_mem,
            )
            val, osds = a.tune()
            any_changed = False
            for o in osds:
                if self.mgr.get_foreign_ceph_option(o, 'osd_memory_target') != val:
                    self.mgr.check_mon_command({
                        'prefix': 'config rm',
                        'who': o,
                        'name': 'osd_memory_target',
                    })
                    any_changed = True
        if val is not None:
            if any_changed:
                self.mgr.log.info(
                    f'Adjusting osd_memory_target on {host} to {format_bytes(val, 6)}'
                )
                ret, out, err = self.mgr.mon_command({
                    'prefix': 'config set',
                    'who': f'osd/host:{host.split(".")[0]}',
                    'name': 'osd_memory_target',
                    'value': str(val),
                })
                if ret:
                    self.log.warning(
                        f'Unable to set osd_memory_target on {host} to {val}: {err}'
                    )
        else:
            # if osd memory autotuning is off, we don't want to remove these config
            # options as users may be using them. Since there is no way to set autotuning
            # on/off at a host level, best we can do is check if it is globally on.
            if self.mgr.get_foreign_ceph_option('osd', 'osd_memory_target_autotune'):
                self.mgr.log.debug(f'Removing osd_memory_target for OSDs on {host}'
                                   ' as either there were no OSDs to tune or the '
                                   ' per OSD memory calculation result was <= 0')
                self.mgr.check_mon_command({
                    'prefix': 'config rm',
                    'who': f'osd/host:{host.split(".")[0]}',
                    'name': 'osd_memory_target',
                })
        self.mgr.cache.update_autotune(host)

    def _refresh_hosts_and_daemons(self) -> None:
        self.log.debug('_refresh_hosts_and_daemons')
        bad_hosts = []
        failures = []
        agents_down: List[str] = []

        @forall_hosts
        def refresh(host: str) -> None:

            # skip hosts that were removed or are in maintenance - they could be powered off
            host_info = self.mgr.inventory._inventory.get(host)
            if host_info is None:
                return
            if host_info.get("status", "").lower() == "maintenance":
                return

            if self.mgr.use_agent:
                if self.mgr.agent_helpers._check_agent(host):
                    agents_down.append(host)

            if self.mgr.cache.host_needs_check(host):
                r = self._check_host(host)
                if r is not None:
                    bad_hosts.append(r)

            if (
                not self.mgr.use_agent
                or self.mgr.cache.is_host_draining(host)
                or host in agents_down
            ):
                if self.mgr.cache.host_needs_daemon_refresh(host):
                    self.log.debug('refreshing %s daemons' % host)
                    r = self._refresh_host_daemons(host)
                    if r:
                        failures.append(r)

                if self.mgr.cache.host_needs_facts_refresh(host):
                    self.log.debug(('Refreshing %s facts' % host))
                    r = self._refresh_facts(host)
                    if r:
                        failures.append(r)

                if self.mgr.cache.host_needs_network_refresh(host):
                    self.log.debug(('Refreshing %s networks' % host))
                    r = self._refresh_host_networks(host)
                    if r:
                        failures.append(r)

                if self.mgr.cache.host_needs_device_refresh(host):
                    self.log.debug('refreshing %s devices' % host)
                    r = self._refresh_host_devices(host)
                    if r:
                        failures.append(r)
                self.mgr.cache.metadata_up_to_date[host] = True
            elif not self.mgr.cache.get_daemons_by_type('agent', host=host):
                if self.mgr.cache.host_needs_daemon_refresh(host):
                    self.log.debug('refreshing %s daemons' % host)
                    r = self._refresh_host_daemons(host)
                    if r:
                        failures.append(r)
                self.mgr.cache.metadata_up_to_date[host] = True

            if self.mgr.cache.host_needs_registry_login(host) and self.mgr.get_store('registry_credentials'):
                self.log.debug(f"Logging `{host}` into custom registry")
                with self.mgr.async_timeout_handler(host, 'cephadm registry-login'):
                    r = self.mgr.wait_async(self._registry_login(
                        host, json.loads(str(self.mgr.get_store('registry_credentials')))))
                if r:
                    bad_hosts.append(r)

            if self.mgr.cache.host_needs_osdspec_preview_refresh(host):
                self.log.debug(f"refreshing OSDSpec previews for {host}")
                r = self._refresh_host_osdspec_previews(host)
                if r:
                    failures.append(r)

            if (
                    self.mgr.cache.host_needs_autotune_memory(host)
                    and not self.mgr.inventory.has_label(host, SpecialHostLabels.NO_MEMORY_AUTOTUNE)
            ):
                self.log.debug(f"autotuning memory for {host}")
                self._autotune_host_memory(host)

        refresh(self.mgr.cache.get_hosts())

        self._write_all_client_files()

        self.mgr.agent_helpers._update_agent_down_healthcheck(agents_down)
        self.mgr.http_server.config_update()

        if self.mgr.config_checks_enabled:
            self.mgr.config_checker.load_network_config()
            self.mgr.config_checker.run_checks()

        for k in [
                'CEPHADM_HOST_CHECK_FAILED',
                'CEPHADM_REFRESH_FAILED',
        ]:
            self.mgr.remove_health_warning(k)
        if bad_hosts:
            self.mgr.set_health_warning(
                'CEPHADM_HOST_CHECK_FAILED', f'{len(bad_hosts)} hosts fail cephadm check', len(bad_hosts), bad_hosts)
        if failures:
            self.mgr.set_health_warning(
                'CEPHADM_REFRESH_FAILED', 'failed to probe daemons or devices', len(failures), failures)
        self.mgr.update_failed_daemon_health_check()

    def _check_host(self, host: str) -> Optional[str]:
        if host not in self.mgr.inventory:
            return None
        self.log.debug(' checking %s' % host)
        try:
            addr = self.mgr.inventory.get_addr(host) if host in self.mgr.inventory else host
            with self.mgr.async_timeout_handler(host, 'cephadm check-host'):
                out, err, code = self.mgr.wait_async(self._run_cephadm(
                    host, cephadmNoImage, 'check-host', [],
                    error_ok=True, no_fsid=True, log_output=self.mgr.log_refresh_metadata))
            self.mgr.cache.update_last_host_check(host)
            self.mgr.cache.save_host(host)
            if code:
                self.log.debug(' host %s (%s) failed check' % (host, addr))
                if self.mgr.warn_on_failed_host_check:
                    return 'host %s (%s) failed check: %s' % (host, addr, err)
            else:
                self.log.debug(' host %s (%s) ok' % (host, addr))
        except Exception as e:
            self.log.debug(' host %s (%s) failed check' % (host, addr))
            return 'host %s (%s) failed check: %s' % (host, addr, e)
        return None

    def _refresh_host_daemons(self, host: str) -> Optional[str]:
        try:
            with self.mgr.async_timeout_handler(host, 'cephadm ls'):
                ls = self.mgr.wait_async(self._run_cephadm_json(
                    host, 'mon', 'ls', [], no_fsid=True, log_output=self.mgr.log_refresh_metadata))
        except OrchestratorError as e:
            return str(e)
        self.mgr._process_ls_output(host, ls)
        return None

    def _refresh_facts(self, host: str) -> Optional[str]:
        try:
            with self.mgr.async_timeout_handler(host, 'cephadm gather-facts'):
                val = self.mgr.wait_async(self._run_cephadm_json(
                    host, cephadmNoImage, 'gather-facts', [],
                    no_fsid=True, log_output=self.mgr.log_refresh_metadata))
        except OrchestratorError as e:
            return str(e)

        self.mgr.cache.update_host_facts(host, val)

        return None

    def _refresh_host_devices(self, host: str) -> Optional[str]:
        with_lsm = self.mgr.device_enhanced_scan
        list_all = self.mgr.inventory_list_all
        inventory_args = build_ceph_volume_cmd(
            self.mgr.ceph_volume_log_level,
            ['inventory', '--format=json-pretty', '--filter-for-batch'])
        if with_lsm:
            inventory_args.insert(-1, "--with-lsm")
        if list_all:
            inventory_args.insert(-1, "--list-all")
        try:
            try:
                with self.mgr.async_timeout_handler(
                        host, f'cephadm ceph-volume {" ".join(inventory_args)}'):
                    devices = self.mgr.wait_async(self._run_cephadm_json(
                        host, 'osd', 'ceph-volume', inventory_args, log_output=self.mgr.log_refresh_metadata))
            except OrchestratorError as e:
                if 'unrecognized arguments: --filter-for-batch' in str(e):
                    rerun_args = inventory_args.copy()
                    rerun_args.remove('--filter-for-batch')
                    with self.mgr.async_timeout_handler(
                            host, f'cephadm ceph-volume {" ".join(rerun_args)}'):
                        devices = self.mgr.wait_async(self._run_cephadm_json(
                            host, 'osd', 'ceph-volume', rerun_args, log_output=self.mgr.log_refresh_metadata))
                else:
                    raise

        except OrchestratorError as e:
            return str(e)

        self.log.debug('Refreshed host %s devices (%d)' % (
            host, len(devices)))
        ret = inventory.Devices.from_json(devices)
        self.mgr.cache.update_host_devices(host, ret.devices)
        self.update_osdspec_previews(host)
        self.mgr.cache.save_host(host)
        return None

    def _refresh_host_networks(self, host: str) -> Optional[str]:
        try:
            list_net_args: List[str] = []
            if self.mgr.allow_lo_routes:
                list_net_args.append('--allow-lo-routes')
            if self.mgr.allow_bgp_routes:
                list_net_args.append('--allow-bgp-routes')
            with self.mgr.async_timeout_handler(host, 'cephadm list-networks'):
                networks = self.mgr.wait_async(self._run_cephadm_json(
                    host,
                    'mon',
                    'list-networks',
                    list_net_args,
                    no_fsid=True,
                    log_output=self.mgr.log_refresh_metadata,
                ))
        except OrchestratorError as e:
            return str(e)

        self.log.debug('Refreshed host %s networks (%s)' % (
            host, len(networks)))
        self.mgr.cache.update_host_networks(host, networks)
        self.mgr.cache.save_host(host)
        return None

    async def get_rdma_devices(self, host: str) -> List[Dict[str, Any]]:
        """Return list of RDMA devices on host from cephadm list-rdma, or [] on error."""
        try:
            out = await self._run_cephadm_json(
                host, 'mon', 'list-rdma', [], no_fsid=True,
                log_output=self.mgr.log_refresh_metadata)
            return out if isinstance(out, list) else []
        except OrchestratorError as e:
            self.log.error('Failed to get RDMA devices for host %s: %s', host, e)
            return []

    def _refresh_host_osdspec_previews(self, host: str) -> Optional[str]:
        self.update_osdspec_previews(host)
        self.mgr.cache.save_host(host)
        self.log.debug(f'Refreshed OSDSpec previews for host <{host}>')
        return None

    def update_osdspec_previews(self, search_host: str = '') -> None:
        # Set global 'pending' flag for host
        self.mgr.cache.loading_osdspec_preview.add(search_host)
        previews = []
        # query OSDSpecs for host <search host> and generate/get the preview
        # There can be multiple previews for one host due to multiple OSDSpecs.
        previews.extend(self.mgr.osd_service.get_previews(search_host))
        self.log.debug(f'Loading OSDSpec previews to HostCache for host <{search_host}>')
        self.mgr.cache.osdspec_previews[search_host] = previews
        # Unset global 'pending' flag for host
        self.mgr.cache.loading_osdspec_preview.remove(search_host)

    def _run_async_actions(self) -> None:
        while self.mgr.scheduled_async_actions:
            (self.mgr.scheduled_async_actions.pop(0))()

    def _check_for_strays(self) -> None:
        cutoff = datetime_now() - datetime.timedelta(seconds=self.mgr.stray_daemon_check_interval)
        if self.mgr.last_stray_daemon_check is not None and self.mgr.last_stray_daemon_check >= cutoff:
            return
        self.log.debug('_check_for_strays')
        for k in ['CEPHADM_STRAY_HOST',
                  'CEPHADM_STRAY_DAEMON']:
            self.mgr.remove_health_warning(k)
        # clear recently altered daemons that were created/removed more than 60 seconds ago
        self.mgr.recently_altered_daemons = {
            d: t for (d, t) in list(self.mgr.recently_altered_daemons.items())
            if ((datetime_now() - t).total_seconds() < 60)
        }
        if self.mgr.warn_on_stray_hosts or self.mgr.warn_on_stray_daemons:
            ls = self.mgr.list_servers()
            self.log.debug(ls)
            managed_daemons = self.mgr.cache.get_daemons()
            stray_filter = self._build_stray_filter(managed_daemons)
            managed = [d.name() for d in managed_daemons]
            host_detail = []     # type: List[str]
            host_num_daemons = 0
            daemon_detail = []  # type: List[str]
            for item in ls:
                host = item.get('hostname')
                assert isinstance(host, str)
                daemons = item.get('services')  # misnomer!
                assert isinstance(daemons, list)
                missing_names = []
                for s in daemons:
                    daemon_id = s.get('id')
                    assert daemon_id
                    name = self._service_reference_name(s.get('type'), daemon_id)
                    managed.extend(stray_filter(s.get('type'), daemon_id, name))
                    # Don't mark daemons we just created/removed in the last minute as stray.
                    # It may take some time for the mgr to become aware the daemon
                    # had been created/removed.
                    if name in self.mgr.recently_altered_daemons:
                        continue
                    if host not in self.mgr.inventory:
                        missing_names.append(name)
                        host_num_daemons += 1
                    if name not in managed:
                        daemon_detail.append(
                            'stray daemon %s on host %s not managed by cephadm' % (name, host))
                if missing_names:
                    host_detail.append(
                        'stray host %s has %d stray daemons: %s' % (
                            host, len(missing_names), missing_names))
            if self.mgr.warn_on_stray_hosts and host_detail:
                self.mgr.set_health_warning(
                    'CEPHADM_STRAY_HOST', f'{len(host_detail)} stray host(s) with {host_num_daemons} daemon(s) not managed by cephadm', len(host_detail), host_detail)
            if self.mgr.warn_on_stray_daemons and daemon_detail:
                self.mgr.set_health_warning(
                    'CEPHADM_STRAY_DAEMON', f'{len(daemon_detail)} stray daemon(s) not managed by cephadm', len(daemon_detail), daemon_detail)
            self.mgr.last_stray_daemon_check = datetime_now()

    def _resolve_rgw_smb_daemon_name(self, daemon_id: str) -> str:
        """
        Resolve rgw-smb daemon to its corresponding smb service name.
        """
        # Metadata ID format: "smb.rgw.cluster.<cluster_name>"
        # Prefix constant from _cephx_rgw_entity in smb/handler.py
        smb_metadata_prefix = 'smb.rgw.cluster.'

        metadata = self.mgr.get_metadata('rgw-smb', daemon_id, {})
        assert metadata is not None

        metadata_id = metadata.get('id', '')
        if not metadata_id.startswith(smb_metadata_prefix):
            return f'rgw-smb.{daemon_id}'
        # Extract cluster name from metadata ID
        cluster_name = metadata_id[len(smb_metadata_prefix):]
        # Find matching SMB daemon in cache by cluster name
        for smb_daemon in self.mgr.cache.get_daemons_by_type('smb'):
            service_name = smb_daemon.service_name()
            # Match service name pattern: "smb.<cluster_name>"
            if service_name == f'smb.{cluster_name}':
                return f'smb.{smb_daemon.daemon_id}'

        # Fallback if no match found
        self.log.debug("Failed to extract cluster name from rgw-smb metadata: %s", metadata_id)
        return f'rgw-smb.{daemon_id}'

    def _service_reference_name(self, service_type: str, daemon_id: str) -> str:
        if service_type == 'nfs-ganesha':
            # NFS-Ganesha registers itself in the service map (CEPH block
            # with register_service = true and nodeid = <cephadm daemon id>
            # in ganesha.conf) as type 'nfs-ganesha' with id 'nfs.<nodeid>',
            # which is already the cephadm daemon name.
            return daemon_id

        if service_type not in ['rbd-mirror', 'cephfs-mirror', 'rgw', 'rgw-nfs', 'rgw-smb']:
            name = f'{service_type}.{daemon_id}'
            return name

        # Handle rgw-smb: RGW frontend daemons for SMB protocol
        if service_type == 'rgw-smb':
            return self._resolve_rgw_smb_daemon_name(daemon_id)

        metadata = self.mgr.get_metadata(service_type, daemon_id, {})
        assert metadata is not None
        try:
            if service_type == 'rgw-nfs':
                # https://tracker.ceph.com/issues/49573
                name = metadata['id'][:-4]
            else:
                name = '%s.%s' % (service_type, metadata['id'])
        except (KeyError, TypeError):
            self.log.debug(
                "Failed to find daemon id for %s service %s" % (
                    service_type, daemon_id
                )
            )
        return name

    def _build_stray_filter(
        self, managed: List[orchestrator.DaemonDescription]
    ) -> Callable[[str, str, str], List[str]]:
        svcs = {
            daemon_type_to_service(cast(str, dd.daemon_type))
            for dd in managed
        }
        _services = [service_registry.get_service(dt) for dt in svcs]

        def _filter(
            service_type: str, daemon_id: str, name: str
        ) -> List[str]:
            if service_type == 'tcmu-runner':
                # because we don't track tcmu-runner daemons in the host cache
                # and don't have a way to check if the daemon is part of iscsi service
                # we assume that all tcmu-runner daemons are managed by cephadm
                return [name]
            out = []
            for svc in _services:
                if svc.ignore_possible_stray(service_type, daemon_id, name):
                    out.append(name)
            return out

        return _filter

    def _check_for_moved_osds(self) -> None:
        self.log.debug('_check_for_moved_osds')
        all_osds: DefaultDict[int, List[orchestrator.DaemonDescription]] = defaultdict(list)
        for dd in self.mgr.cache.get_daemons_by_type('osd'):
            assert dd.daemon_id
            all_osds[int(dd.daemon_id)].append(dd)
        for osd_id, dds in all_osds.items():
            if len(dds) <= 1:
                continue
            running = [dd for dd in dds if dd.status == DaemonDescriptionStatus.running]
            error = [dd for dd in dds if dd.status == DaemonDescriptionStatus.error]
            msg = f'Found duplicate OSDs: {", ".join(str(dd) for dd in dds)}'
            logger.info(msg)
            if len(running) != 1:
                continue
            osd = self.mgr.get_osd_by_id(osd_id)
            if not osd or not osd['up']:
                continue
            for e in error:
                assert e.hostname
                try:
                    self._remove_daemon(e.name(), e.hostname, no_post_remove=True)
                    self.mgr.events.for_daemon(
                        e.name(), 'INFO', f"Removed duplicated daemon on host '{e.hostname}'")
                except OrchestratorError as ex:
                    self.mgr.events.from_orch_error(ex)
                    logger.exception(f'failed to remove duplicated daemon {e}')

    def _apply_all_services(self) -> bool:
        self.log.debug('_apply_all_services')
        r = False
        specs = []  # type: List[ServiceSpec]
        # if metadata is not up to date, we still need to apply spec for agent
        # since the agent is the one who gather the metadata. If we don't we
        # end up stuck between wanting metadata to be up to date to apply specs
        # and needing to apply the agent spec to get up to date metadata
        if self.mgr.use_agent and not self.mgr.cache.all_host_metadata_up_to_date():
            self.mgr.agent_helpers.report_use_agent_waiting()
            agent_spec = self.mgr.spec_store.active_specs.get('agent')
            if agent_spec is None:
                # A missing or deleted agent spec is (re)created by
                # _handle_use_agent_setting(); a deleted one is never applied.
                self.log.debug('No active agent spec')
                self.mgr.agent_helpers._handle_use_agent_setting()
                return r
            specs.append(agent_spec)
        else:
            self.mgr.agent_helpers.report_use_agent_waiting()
            _specs: List[ServiceSpec] = []
            for sn, spec in self.mgr.spec_store.active_specs.items():
                _specs.append(spec)
            # apply specs that don't use count first sice their placement is deterministic
            # and not dependant on other daemon's placements in any way
            specs = [s for s in _specs if not s.placement.count] + [s for s in _specs if s.placement.count]

        for name in ['CEPHADM_APPLY_SPEC_FAIL', 'CEPHADM_DAEMON_PLACE_FAIL']:
            self.mgr.remove_health_warning(name)
        self.mgr.apply_spec_fails = []
        self._applied_spec_snapshots = {}
        self._incomplete_specs = set()
        for spec in specs:
            # snapshot the exact revision being applied *before* applying it,
            # so a spec replaced or mutated in the meantime is not recorded.
            snapshot = spec_snapshot(spec)
            self.mgr.spec_store.applying = {spec.service_name(): snapshot}
            try:
                if self._apply_service(spec):
                    r = True
                if spec.service_name() not in self._incomplete_specs:
                    self._applied_spec_snapshots[spec.service_name()] = snapshot
            except Exception as e:
                self._mark_spec_incomplete(spec.service_name())
                msg = f'Failed to apply {spec.service_name()} spec {spec}: {str(e)}'
                self.log.exception(msg)
                self.mgr.events.for_service(spec, 'ERROR', 'Failed to apply: ' + str(e))
                self.mgr.apply_spec_fails.append((spec.service_name(), str(e)))
                warnings = []
                for x in self.mgr.apply_spec_fails:
                    warnings.append(f'{x[0]}: {x[1]}')
                self.mgr.set_health_warning('CEPHADM_APPLY_SPEC_FAIL',
                                            f"Failed to apply {len(self.mgr.apply_spec_fails)} service(s): {','.join(x[0] for x in self.mgr.apply_spec_fails)}",
                                            len(self.mgr.apply_spec_fails),
                                            warnings)
        self.mgr.spec_store.applying = {}
        self.mgr.update_watched_hosts()
        self.mgr.tuned_profile_utils._write_all_tuned_profiles()
        return r

    def _mark_spec_incomplete(self, service_name: str) -> None:
        """The current serve loop pass did not fully apply *service_name*."""
        self._incomplete_specs.add(service_name)

    def _record_last_working_specs(self) -> None:
        """Record the specs whose apply did not fail in this serve loop pass.

        Runs after _check_daemons(), on a pass where _apply_all_services()
        made no changes. A spec is recorded unless its apply failed (or was
        skipped) in this pass, or it was replaced or modified while it was
        being applied.
        """
        for name, snapshot in self._applied_spec_snapshots.items():
            if name in self._incomplete_specs:
                continue
            for daemon, failed_at in self.mgr.spec_store.start_failed_daemons(name).items():
                # a daemon that failed to start is running again, or is gone from
                # every host, as seen by host refreshes after the failure (not a
                # stale cache entry)
                dd = self.mgr.cache.get_daemon(daemon) if self.mgr.cache.has_daemon(daemon) else None
                if dd and dd.status != DaemonDescriptionStatus.running:
                    continue
                hosts = [dd.hostname or ''] if dd else self.mgr.cache.get_hosts()
                refreshed = [self.mgr.cache.last_daemon_update.get(h) for h in hosts]
                if all(t and t > failed_at for t in refreshed):
                    self.mgr.spec_store.clear_start_failed(name, daemon)
            current = self.mgr.spec_store.active_specs.get(name)
            if current is None or spec_snapshot(current) != snapshot:
                continue
            self.mgr.spec_store.mark_last_working_spec(name, snapshot)
        self._applied_spec_snapshots = {}

    def _apply_service_config(self, spec: ServiceSpec) -> None:
        if spec.config:
            section = utils.name_to_config_section(spec.service_name())
            for name in ['CEPHADM_INVALID_CONFIG_OPTION', 'CEPHADM_FAILED_SET_OPTION']:
                self.mgr.remove_health_warning(name)
            invalid_config_options = []
            options_failed_to_set = []
            for k, v in spec.config.items():
                try:
                    current = self.mgr.get_foreign_ceph_option(section, k)
                except KeyError:
                    msg = f'Ignoring invalid {spec.service_name()} config option {k}'
                    self.log.warning(msg)
                    self.mgr.events.for_service(
                        spec, OrchestratorEvent.ERROR, f'Invalid config option {k}'
                    )
                    invalid_config_options.append(msg)
                    continue
                if current != v:
                    self.log.debug(f'setting [{section}] {k} = {v}')
                    try:
                        self.mgr.check_mon_command({
                            'prefix': 'config set',
                            'name': k,
                            'value': str(v),
                            'who': section,
                        })
                    except MonCommandFailed as e:
                        msg = f'Failed to set {spec.service_name()} option {k}: {e}'
                        self.log.warning(msg)
                        options_failed_to_set.append(msg)

            if invalid_config_options or options_failed_to_set:
                # the spec's config was not (fully) applied
                self._mark_spec_incomplete(spec.service_name())
            if invalid_config_options:
                self.mgr.set_health_warning('CEPHADM_INVALID_CONFIG_OPTION', f'Ignoring {len(invalid_config_options)} invalid config option(s)', len(
                    invalid_config_options), invalid_config_options)
            if options_failed_to_set:
                self.mgr.set_health_warning('CEPHADM_FAILED_SET_OPTION', f'Failed to set {len(options_failed_to_set)} option(s)', len(
                    options_failed_to_set), options_failed_to_set)

    def _remove_service_config(self, spec: ServiceSpec) -> None:
        if not spec.config:
            return
        section = utils.name_to_config_section(spec.service_name())
        for k in spec.config.keys():
            try:
                self.mgr.get_foreign_ceph_option(section, k)
            except KeyError:
                self.log.debug(
                    'Ignoring invalid %s config option %s on removal', spec.service_name(), k
                )
                continue
            self.log.debug(
                'Removing config keys for %s, section: %s, key: %s', spec.service_name(), section, k
            )
            try:
                self.mgr.check_mon_command({
                    'prefix': 'config rm',
                    'name': k,
                    'who': section,
                })
            except MonCommandFailed as e:
                self.log.warning('Failed to remove %s option %s: %s', spec.service_name(), k, e)

    def _update_rgw_endpoints(self, rgw_spec: RGWSpec) -> None:

        if not rgw_spec.update_endpoints or rgw_spec.rgw_realm_token is None:
            return

        ep = []
        protocol = 'https' if rgw_spec.ssl else 'http'
        daemons = self.mgr.cache.get_daemons_by_service(rgw_spec.service_name())
        if not daemons:
            self.log.debug(f'No rgw daemons found yet for \
                service {rgw_spec.service_name()}, will retry')
            return

        for s in daemons:
            if s.ports:
                for p in s.ports:
                    if s.hostname is not None:
                        host_addr = self.mgr.inventory.get_addr(s.hostname)
                        ep.append(f'{protocol}://{host_addr}:{p}')
                    else:
                        logger.error("Hostname is None for service: %s", s)

        if not ep:
            self.log.warning(
                "Computed endpoints are empty for service %s; deferring zone update",
                rgw_spec.service_name()
            )
            return

        zone_update_cmd = {
            'prefix': 'rgw zone modify',
            'realm_name': rgw_spec.rgw_realm,
            'zonegroup_name': rgw_spec.rgw_zonegroup,
            'zone_name': rgw_spec.rgw_zone,
            'realm_token': rgw_spec.rgw_realm_token,
            'zone_endpoints': ep,
        }
        self.log.debug(f'rgw cmd: {zone_update_cmd}')
        rc, out, err = self.mgr.mon_command(zone_update_cmd)
        rgw_spec.update_endpoints = (rc != 0)  # keep trying on failure
        if rc != 0:
            # zone endpoints not updated: don't record this spec as last-success
            self._mark_spec_incomplete(rgw_spec.service_name())
            self.log.error(f'Error when trying to update rgw zone: {err}')
            self.mgr.set_health_warning('CEPHADM_RGW', 'Cannot update rgw endpoints, error: {err}', 1,
                                        [f'Cannot update rgw endpoints for daemon {rgw_spec.service_name()}, error: {err}'])
        else:
            self.log.debug(f'Successfully updated rgw zone endpoints: {out}')
            self.mgr.remove_health_warning('CEPHADM_RGW')

    def _apply_service(self, spec: ServiceSpec) -> bool:
        """
        Schedule a service.  Deploy new daemons or remove old ones, depending
        on the target label and count specified in the placement.
        """
        self.mgr.migration.verify_no_migration()

        service_type = spec.service_type
        service_name = spec.service_name()
        if spec.unmanaged:
            self.log.debug('Skipping unmanaged service %s' % service_name)
            self._mark_spec_incomplete(service_name)
            return False
        if spec.preview_only:
            self.log.debug('Skipping preview_only service %s' % service_name)
            self._mark_spec_incomplete(service_name)
            return False
        self.log.debug('Applying service %s spec' % service_name)

        if service_type == 'agent':
            try:
                assert self.mgr.http_server.agent
                assert self.mgr.cert_mgr.get_root_ca()
            except Exception:
                self.log.info(
                    'Delaying applying agent spec until cephadm endpoint root cert created')
                self._mark_spec_incomplete(service_name)
                return False

        self._apply_service_config(spec)

        if service_type == 'osd':
            self.mgr.osd_service.create_from_spec(cast(DriveGroupSpec, spec))
            # TODO: return True would result in a busy loop
            # can't know if daemon count changed; create_from_spec doesn't
            # return a solid indication
            return False

        svc = service_registry.get_service(service_type)
        daemons = self.mgr.cache.get_daemons_by_service(service_name)

        blocking_daemon_hosts = svc.get_blocking_daemon_hosts(service_name)
        related_service_daemons = self.mgr.cache.get_related_service_daemons(spec)

        public_networks: List[str] = []
        if service_type == 'mon':
            out = str(self.mgr.get_foreign_ceph_option('mon', 'public_network'))
            if '/' in out:
                public_networks = [x.strip() for x in out.split(',')]
                self.log.debug('mon public_network(s) is %s' % public_networks)

        def matches_public_network(host: str, sspec: ServiceSpec) -> bool:
            # make sure the host has at least one network that belongs to some configured public network(s)
            for pn in public_networks:
                public_network = ipaddress.ip_network(pn)
                for hn in self.mgr.cache.networks[host]:
                    host_network = ipaddress.ip_network(hn)
                    if host_network.overlaps(public_network):
                        return True

            host_networks = ','.join(self.mgr.cache.networks[host])
            pub_networks = ','.join(public_networks)
            self.log.info(
                f"Filtered out host {host}: does not belong to mon public_network(s): "
                f" {pub_networks}, host network(s): {host_networks}"
            )
            return False

        def has_interface_for_vip(host: str, sspec: ServiceSpec) -> bool:
            # make sure the host has an interface that can
            # actually accomodate the VIP
            if not sspec or sspec.service_type != 'ingress':
                return True
            ingress_spec = cast(IngressSpec, sspec)
            virtual_ips = []
            if ingress_spec.virtual_ip:
                virtual_ips.append(ingress_spec.virtual_ip)
            elif ingress_spec.virtual_ips_list:
                virtual_ips = ingress_spec.virtual_ips_list
            for vip in virtual_ips:
                found = False
                bare_ip = str(vip).split('/')[0]
                for subnet, ifaces in self.mgr.cache.networks.get(host, {}).items():
                    if ifaces and ipaddress.ip_address(bare_ip) in ipaddress.ip_network(subnet):
                        # found matching interface for this IP, move on
                        self.log.debug(
                            f'{bare_ip} is in {subnet} on {host} interface {list(ifaces.keys())[0]}'
                        )
                        found = True
                        break
                if not found and ingress_spec.virtual_interface_networks:
                    for subnet, ifaces in self.mgr.cache.networks.get(host, {}).items():
                        if subnet in ingress_spec.virtual_interface_networks:
                            logger.debug(
                                f'{subnet} found in virtual_interface_networks list {list(ingress_spec.virtual_interface_networks)}'
                            )
                            found = True
                            break
                if not found:
                    self.log.info(
                        f"Filtered out host {host}: Host has no interface available for VIP: {vip}"
                    )
                    return False
            return True

        host_filters: Dict[str, Callable[[str, ServiceSpec], bool]] = {
            'mon': matches_public_network,
            'ingress': has_interface_for_vip
        }

        rank_map = None
        if svc.ranked(spec):
            rank_map = self.mgr.spec_store[spec.service_name()].rank_map or {}
        related_service_required_count = None
        if service_type == 'ingress':
            ingress_spec = cast(IngressSpec, spec)
            assert ingress_spec.backend_service
            backend_spec = self.mgr.spec_store.active_specs.get(
                ingress_spec.backend_service
            )
            if backend_spec and backend_spec.placement:
                related_service_required_count = backend_spec.placement.get_target_count(
                    self.mgr.cache.get_schedulable_hosts()
                )
        host_selector = _host_selector(svc)
        ha = HostAssignment(
            spec=spec,
            hosts=self.mgr.cache.get_non_draining_hosts() if spec.service_name(
            ) == 'agent' else self.mgr.cache.get_schedulable_hosts(),
            unreachable_hosts=self.mgr.cache.get_unreachable_hosts(),
            draining_hosts=self.mgr.cache.get_draining_hosts(),
            blocking_daemon_hosts=blocking_daemon_hosts,
            daemons=daemons,
            related_service_daemons=related_service_daemons,
            related_service_required_count=related_service_required_count,
            networks=self.mgr.cache.networks,
            filter_new_host=host_filters.get(service_type, None),
            allow_colo=svc.allow_colo(),
            primary_daemon_type=svc.primary_daemon_type(spec),
            per_host_daemon_type=svc.per_host_daemon_type(spec),
            rank_map=rank_map,
            upgrade_in_progress=(self.mgr.upgrade.upgrade_state is not None),
            host_selector=host_selector,
        )

        try:
            all_slots, slots_to_add, daemons_to_remove = ha.place()
            daemons_to_remove = [
                d for d in daemons_to_remove if (
                    d.hostname
                    and d.hostname in self.mgr.inventory._inventory
                    and self.mgr.inventory._inventory.get(d.hostname, {}).get(
                        'status', '').lower() not in ['maintenance', 'offline']
                    and d.hostname not in self.mgr.offline_hosts)]
            self.log.debug('Add %s, remove %s' % (slots_to_add, daemons_to_remove))
        except OrchestratorError as e:
            msg = f'Failed to apply {spec.service_name()} spec {spec}: {str(e)}'
            self.log.error(msg)
            self.mgr.events.for_service(spec, 'ERROR', 'Failed to apply: ' + str(e))
            self.mgr.apply_spec_fails.append((spec.service_name(), str(e)))
            warnings = []
            for x in self.mgr.apply_spec_fails:
                warnings.append(f'{x[0]}: {x[1]}')
            self.mgr.set_health_warning('CEPHADM_APPLY_SPEC_FAIL',
                                        f"Failed to apply {len(self.mgr.apply_spec_fails)} service(s): {','.join(x[0] for x in self.mgr.apply_spec_fails)}",
                                        len(self.mgr.apply_spec_fails),
                                        warnings)
            self._mark_spec_incomplete(service_name)
            return False

        r = None

        # sanity check
        final_count = len(daemons) + len(slots_to_add) - len(daemons_to_remove)
        if service_type in ['mon', 'mgr'] and final_count < 1:
            self.log.debug('cannot scale mon|mgr below 1)')
            self._mark_spec_incomplete(service_name)
            return False

        # progress
        progress_id = str(uuid.uuid4())
        delta: List[str] = []
        if slots_to_add:
            delta += [f'+{len(slots_to_add)}']
        if daemons_to_remove:
            delta += [f'-{len(daemons_to_remove)}']
        progress_title = f'Updating {spec.service_name()} deployment ({" ".join(delta)} -> {len(all_slots)})'
        progress_total = len(slots_to_add) + len(daemons_to_remove)
        progress_done = 0

        def update_progress() -> None:
            self.mgr.remote(
                'progress', 'update', progress_id,
                ev_msg=progress_title,
                ev_progress=(progress_done / progress_total) if progress_total else 1.0,
                add_to_ceph_s=True,
            )

        op_id: Optional[str] = None
        if progress_total:
            update_progress()
            try:
                op_id = self.mgr.ops.begin_operation(
                    kind='placement:update',
                    title=f'Updating {spec.service_name()} according to the new mapping',
                    service_type=spec.service_type or 'unknown',
                    service_name=spec.service_name(),
                    progress_total=progress_total,
                    details={
                        'delta': {
                            'add': len(slots_to_add),
                            'remove': len(daemons_to_remove),
                        }
                    },
                )
            except Exception:
                self.log.debug('Failed to register placement operation', exc_info=True)
                op_id = None

        self.log.debug('Hosts that will receive new daemons: %s' % slots_to_add)
        self.log.debug('Daemons that will be removed: %s' % daemons_to_remove)

        hosts_altered: Set[str] = set()

        if service_type == 'nfs' and self.mgr.spec_store.needs_configuration(spec.service_name()):
            svc.pre_daemon_service_config(spec)

        try:
            # assign names
            for i in range(len(slots_to_add)):
                slot = slots_to_add[i]
                slot = slot.assign_name(self.mgr.get_unique_name(
                    slot.daemon_type,
                    slot.hostname,
                    [d for d in daemons if d not in daemons_to_remove],
                    prefix=spec.service_id,
                    forcename=slot.name,
                    rank=slot.rank,
                    rank_generation=slot.rank_generation,
                ))
                slots_to_add[i] = slot
                if rank_map is not None:
                    assert slot.rank is not None
                    assert slot.rank_generation is not None
                    assert rank_map[slot.rank][slot.rank_generation] is None
                    rank_map[slot.rank][slot.rank_generation] = slot.name

            if rank_map:
                # record the rank_map before we make changes so that if we fail the
                # next mgr will clean up.
                self.mgr.spec_store.save_rank_map(spec.service_name(), rank_map)

                # remove daemons now, since we are going to fence them anyway
                for d in daemons_to_remove:
                    assert d.hostname is not None
                    self._remove_daemon(d.name(), d.hostname)

                # fence them
                if daemons_to_remove:
                    svc.fence_old_ranks(spec, rank_map, len(all_slots))
                daemons_to_remove = []

            # create daemons
            daemon_place_fails = []
            for slot in slots_to_add:
                # first remove daemon with conflicting port or name?
                if slot.ports or slot.name in [d.name() for d in daemons_to_remove]:
                    for d in daemons_to_remove:
                        if (
                            d.hostname != slot.hostname
                            or not (set(d.ports or []) & set(slot.ports))
                            or (d.ip and slot.ip and d.ip != slot.ip)
                            and d.name() != slot.name
                        ):
                            continue
                        if d.name() != slot.name:
                            self.log.info(
                                f'Removing {d.name()} before deploying to {slot} to avoid a port or conflict'
                            )
                        # NOTE: we don't check ok-to-stop here to avoid starvation if
                        # there is only 1 gateway.
                        self._remove_daemon(d.name(), d.hostname)
                        daemons_to_remove.remove(d)
                        progress_done += 1
                        update_progress()
                        if op_id is not None:
                            try:
                                self.mgr.ops.update_operation(
                                    op_id,
                                    current_step=f'Removing {d.name()} before deploying to {slot}',
                                    progress_done=progress_done,
                                )
                            except Exception:
                                self.log.debug('Failed to update placement operation', exc_info=True)
                        hosts_altered.add(d.hostname)
                        break

                # do not attempt to deploy node-proxy agent when oob details are not provided.
                if slot.daemon_type == 'node-proxy' and slot.hostname not in self.mgr.node_proxy_cache.oob.keys():
                    self.log.debug(
                        f'Not deploying node-proxy agent on {slot.hostname} as oob details are not present.'
                    )
                    continue

                # set multisite config before deploying the rgw daemon
                if service_type == 'rgw':
                    self.mgr.rgw_service.set_realm_zg_zone(cast(RGWSpec, spec))

                # deploy new daemon
                daemon_id = slot.name

                daemon_spec = svc.make_daemon_spec(
                    slot.hostname, daemon_id, slot.network, spec,
                    daemon_type=slot.daemon_type,
                    ports=slot.ports,
                    ip=slot.ip,
                    rank=slot.rank,
                    rank_generation=slot.rank_generation,
                )
                self.log.debug('Placing %s.%s on host %s' % (
                    slot.daemon_type, daemon_id, slot.hostname))

                try:
                    daemon_spec = svc.prepare_create(DaemonDeployContext(daemon_spec, spec))
                    with self.mgr.async_timeout_handler(slot.hostname, f'cephadm deploy ({daemon_spec.daemon_type} type dameon)'):
                        self.mgr.wait_async(self._create_daemon(daemon_spec))
                    r = True
                    progress_done += 1
                    update_progress()
                    if op_id is not None:
                        try:
                            self.mgr.ops.update_operation(
                                op_id,
                                current_step=(
                                    f'Deploying {slot.daemon_type}.{daemon_id} '
                                    f'on {slot.hostname}'
                                ),
                                progress_done=progress_done,
                            )
                        except Exception:
                            self.log.debug('Failed to update placement operation', exc_info=True)
                    hosts_altered.add(daemon_spec.host)
                    self.mgr.spec_store.mark_needs_configuration(spec.service_name())
                except (RuntimeError, OrchestratorError) as e:
                    msg = (f"Failed while placing {slot.daemon_type}.{daemon_id} "
                           f"on {slot.hostname}: {e}")
                    self.mgr.events.for_service(spec, 'ERROR', msg)
                    self.mgr.log.error(msg)
                    daemon_place_fails.append(msg)
                    # only return "no change" if no one else has already succeeded.
                    # later successes will also change to True
                    if r is None:
                        r = False
                    progress_done += 1
                    update_progress()
                    if op_id is not None:
                        try:
                            self.mgr.ops.update_operation(
                                op_id,
                                current_step=(
                                    f'Failed placing {slot.daemon_type}.{daemon_id} '
                                    f'on {slot.hostname}'
                                ),
                                progress_done=progress_done,
                            )
                        except Exception:
                            self.log.debug('Failed to update placement operation', exc_info=True)
                    continue

                # add to daemon list so next name(s) will also be unique
                sd = orchestrator.DaemonDescription(
                    hostname=slot.hostname,
                    daemon_type=slot.daemon_type,
                    daemon_id=daemon_id,
                    service_name=spec.service_name()
                )
                daemons.append(sd)
                self.mgr.cache.append_tmp_daemon(slot.hostname, sd)

            if daemon_place_fails:
                self._mark_spec_incomplete(service_name)
                self.mgr.set_health_warning('CEPHADM_DAEMON_PLACE_FAIL', f'Failed to place {len(daemon_place_fails)} daemon(s)', len(
                    daemon_place_fails), daemon_place_fails)

            if service_type == 'mgr':
                active_mgr = svc.get_active_daemon(self.mgr.cache.get_daemons_by_type('mgr'))
                if active_mgr.daemon_id in [d.daemon_id for d in daemons_to_remove]:
                    # We can't just remove the active mgr like any other daemon.
                    # Need to fail over later so it can be removed on next pass.
                    # This can be accomplished by scheduling a restart of the active mgr.
                    self.mgr._schedule_daemon_action(active_mgr.name(), 'restart')

            if service_type == 'rgw':
                self._update_rgw_endpoints(cast(RGWSpec, spec))

            # remove any?
            def _ok_to_stop(remove_daemons: List[orchestrator.DaemonDescription]) -> bool:
                daemon_ids = [d.daemon_id for d in remove_daemons]
                assert None not in daemon_ids
                # setting force flag retains previous behavior
                r = svc.ok_to_stop(cast(List[str], daemon_ids), force=True)
                return not r.retval

            while daemons_to_remove and not _ok_to_stop(daemons_to_remove):
                # let's find a subset that is ok-to-stop
                non_error_daemon_index = -1
                # prioritize removing daemons in error state
                for i, dmon in enumerate(daemons_to_remove):
                    if dmon.status != DaemonDescriptionStatus.error:
                        non_error_daemon_index = i
                        break
                if non_error_daemon_index != -1:
                    daemons_to_remove.pop(non_error_daemon_index)
                else:
                    # all daemons in list are in error state
                    # we should be able to remove all of them
                    break
            for d in daemons_to_remove:
                r = True
                assert d.hostname is not None
                self._remove_daemon(d.name(), d.hostname)

                progress_done += 1
                update_progress()
                if op_id is not None:
                    try:
                        self.mgr.ops.update_operation(
                            op_id,
                            current_step=f'Removing {d.name()} from {d.hostname}',
                            progress_done=progress_done,
                        )
                    except Exception:
                        self.log.debug('Failed to update placement operation', exc_info=True)
                hosts_altered.add(d.hostname)
                self.mgr.spec_store.mark_needs_configuration(spec.service_name())

            if progress_total:
                self.mgr.remote('progress', 'complete', progress_id)
                if op_id is not None:
                    try:
                        if daemon_place_fails:
                            self.mgr.ops.fail_operation(op_id, '; '.join(daemon_place_fails))
                        else:
                            self.mgr.ops.complete_operation(op_id)
                    except Exception:
                        self.log.debug('Failed to finalize placement operation', exc_info=True)
        except Exception as e:
            if progress_total:
                self.mgr.remote('progress', 'fail', progress_id, str(e))
                if op_id is not None:
                    try:
                        self.mgr.ops.fail_operation(op_id, str(e))
                    except Exception:
                        self.log.debug('Failed to mark placement operation failed', exc_info=True)
            raise
        finally:
            if self.mgr.spec_store.needs_configuration(spec.service_name()):
                svc.config(spec)
                self.mgr.spec_store.mark_configured(spec.service_name())
            if self.mgr.use_agent:
                # can only send ack to agents if we know for sure port they bound to
                hosts_altered = set([h for h in hosts_altered if (h in self.mgr.agent_cache.agent_ports and not self.mgr.cache.is_host_draining(h))])
                self.mgr.agent_helpers._request_agent_acks(hosts_altered, increment=True)

        if r is None:
            r = False
        return r

    def _check_daemons(self) -> None:
        self.log.debug('_check_daemons')
        daemons = self.mgr.cache.get_daemons()

        # Group orphans belonging to deleted services so we can track removal.
        orphan_groups: DefaultDict[str, List[orchestrator.DaemonDescription]] = defaultdict(list)
        for dd in daemons:
            assert dd.hostname is not None
            if dd.hostname in self.mgr.offline_hosts:
                continue
            service_name = dd.service_name()
            spec = self.mgr.spec_store.active_specs.get(service_name, None)
            if (
                not spec
                and service_name in self.mgr.spec_store.spec_deleted
                and dd.daemon_type not in ['mon', 'mgr', 'osd']
            ):
                orphan_groups[service_name].append(dd)

        orphan_ops: Dict[str, Dict[str, Any]] = {}
        for svc_name, dds in orphan_groups.items():
            try:
                orphan_ops[svc_name] = {
                    'op_id': self.mgr.ops.begin_operation(
                        kind='service:remove',
                        title=f'Removing service {svc_name}',
                        service_type=(dds[0].daemon_type or 'unknown'),
                        service_name=svc_name,
                        progress_total=len(dds),
                        source='orchestrator',
                        details={'daemons': [d.name() for d in dds]},
                    ),
                    'progress_done': 0,
                    'progress_total': len(dds),
                }
            except Exception:
                self.log.debug('Failed to register service-remove operation for %s',
                               svc_name, exc_info=True)

        daemons_post: Dict[str, List[orchestrator.DaemonDescription]] = defaultdict(list)
        nvmeof_redeploy_groups: Set[Tuple[str, str]] = set()
        # group the snapshot by service once, instead of scanning every daemon
        # via get_daemons_by_service() for each daemon in the loop below
        daemons_by_service: Dict[str, List[orchestrator.DaemonDescription]] = defaultdict(list)
        for d in daemons:
            daemons_by_service[d.service_name()].append(d)
        for dd in daemons:
            # orphan?
            spec = self.mgr.spec_store.active_specs.get(dd.service_name(), None)
            assert dd.hostname is not None
            assert dd.daemon_type is not None
            assert dd.daemon_id is not None

            # any action we can try will fail for a daemon on an offline host,
            # including removing the daemon
            if dd.hostname in self.mgr.offline_hosts:
                continue

            if not spec and dd.daemon_type not in ['mon', 'mgr', 'osd']:
                # (mon and mgr specs should always exist; osds aren't matched
                # to a service spec)
                force_delete_data = False
                if dd.service_name() in self.mgr.spec_store.spec_deleted:
                    _, force_delete_data = self.mgr.spec_store.spec_deleted[dd.service_name()]
                self.log.info('Removing orphan daemon %s...' % dd.name())
                self._remove_daemon(dd.name(), dd.hostname, force_delete_data=force_delete_data)
                op_info = orphan_ops.get(dd.service_name())
                if op_info:
                    op_info['progress_done'] += 1
                    try:
                        self.mgr.ops.update_operation(
                            op_info['op_id'],
                            current_step=f'Removing {dd.name()} from {dd.hostname}',
                            progress_done=op_info['progress_done'],
                        )
                    except Exception:
                        self.log.debug('Failed to update service-remove operation',
                                       exc_info=True)
                # This daemon was removed from cache; skip any additional checks
                # in this iteration to avoid looking up stale daemon entries.
                continue

            if spec and spec.unmanaged:
                continue

            if dd.daemon_type == 'agent':
                # Agent config/deps checks and HTTP/SSH reconfig run once per
                # serve cycle from _refresh_hosts_and_daemons -> _check_agent.
                # Skipping a second call here avoids duplicate SSH reconfigs
                # while an agent is down after mgr failover.
                continue

            # These daemon types require additional configs after creation
            if dd.daemon_type in REQUIRES_POST_ACTIONS:
                daemons_post[dd.daemon_type].append(dd)

            svc_type = daemon_type_to_service(dd.daemon_type)
            svc_obj = service_registry.get_service(svc_type)
            if svc_obj.get_active_daemon(
               daemons_by_service[dd.service_name()]).daemon_id == dd.daemon_id:
                dd.is_active = True
            else:
                dd.is_active = False

            deps = svc_obj.sorted_dependencies(self.mgr, spec, dd.daemon_type)
            last_deps, last_config = self.mgr.cache.get_daemon_last_config_deps(
                dd.hostname, dd.name())
            if last_deps is None:
                last_deps = []
            action = scheduled_action = (
                self.mgr.cache.get_scheduled_daemon_action(
                    dd.hostname, dd.name()
                )
            )
            scheduled_action_force = (
                self.mgr.cache.get_scheduled_daemon_action_force(
                    dd.hostname,
                    dd.name(),
                )
            )
            skip_restart_for_reconfig = False
            send_signal_to_daemon = None
            if not last_config:
                self.log.info('Reconfiguring %s (unknown last config time)...' % (
                    dd.name()))
                action = 'reconfig'
            elif spec is not None and hasattr(spec, 'extra_container_args') and dd.extra_container_args != spec.extra_container_args:
                self.log.debug(
                    f'{dd.name()} container cli args {dd.extra_container_args} -> {spec.extra_container_args}')
                self.log.info(f'Redeploying {dd.name()}, (container cli args changed) . . .')
                dd.extra_container_args = spec.extra_container_args
                action = 'redeploy'
            elif spec is not None and hasattr(spec, 'extra_entrypoint_args') and dd.extra_entrypoint_args != spec.extra_entrypoint_args:
                self.log.info(f'Redeploying {dd.name()}, (entrypoint args changed) . . .')
                self.log.debug(
                    f'{dd.name()} daemon entrypoint args {dd.extra_entrypoint_args} -> {spec.extra_entrypoint_args}')
                dd.extra_entrypoint_args = spec.extra_entrypoint_args
                action = 'redeploy'
            else:
                # method uses new action enum type
                _scheduled_action = utils.Action.create(scheduled_action)
                _step = svc_obj.choose_next_action(
                    _scheduled_action,
                    dd.daemon_type,
                    spec,
                    curr_deps=deps,
                    last_deps=last_deps,
                    daemon=dd,
                )
                if _step.action is not _scheduled_action:
                    self.log.info(
                        (
                            'Daemon %s chose new action %s (was %s)'
                            ' (deps: %r, last_deps: %r)'
                        ),
                        dd.name(),
                        _step.action,
                        _scheduled_action,
                        deps,
                        last_deps,
                    )
                    # convert back to legacy str type
                    action = str(_step.action)
                skip_restart_for_reconfig = _step.skip_restart_for_reconfig
                send_signal_to_daemon = _step.send_signal_to_daemon
            action = _ceph_service_next_action(
                action, dd.daemon_type, dd.name(), self.mgr, last_config
            )

            # If no action is specified, check whether we need to start the daemon
            if not action and dd.daemon_type in DISABLED_SERVICES:
                if dd.status == 0 and not dd.user_stopped:
                    should_start = False
                    if spec and service_registry.get_service(daemon_type_to_service(dd.daemon_type)).ranked(spec):
                        # For ranked services, check if we should start this daemon
                        same_rank_daemons = [
                            d for d in self.mgr.cache.get_daemons_by_service(dd.service_name())
                            if d.rank == dd.rank and d.daemon_type == dd.daemon_type
                        ]
                        self.log.debug(
                            f'Start hightest rank_gen daemon of same rank daemons {same_rank_daemons}'
                        )
                        if len(same_rank_daemons) == 1:
                            should_start = True
                        else:
                            # Multiple daemons exist for this rank, only start the highest generation
                            highest_gen_daemon = max(same_rank_daemons,
                                                     key=lambda d: d.rank_generation or 0)
                            should_start = (dd == highest_gen_daemon)
                    elif dd.daemon_type == 'keepalived' and spec is not None:
                        should_start = IngressService.keepalived_should_auto_start(
                            self.mgr, dd, spec
                        )
                    else:
                        should_start = True
                    if should_start:
                        self.log.debug(f'Starting daemon {dd.name()}')
                        action = 'start'

            if action:
                if scheduled_action == 'redeploy' and action == 'reconfig':
                    action = 'redeploy'
                # For OSD redeploy/reconfig that was NOT explicitly scheduled by
                # the user (i.e. scheduled_action was None), check ok-to-stop
                # before proceeding.  A redeploy/reconfig stops the OSD; running
                # it when the cluster cannot afford to lose that OSD risks data
                # unavailability.  If the OSD is not safe to stop right now,
                # defer the action to the next serve-loop iteration.
                if (
                    dd.daemon_type == 'osd'
                    and action in ('redeploy', 'reconfig')
                    and not scheduled_action
                ):
                    r = svc_obj.ok_to_stop([dd.daemon_id])
                    if r.retval:
                        self.log.info(
                            'Skipping %s of %s (not ok-to-stop: %s); '
                            'will retry next serve loop',
                            action, dd.name(), r.stderr,
                        )
                        continue
                nvmeof_redeploy_group = None
                nvmeof_gateway_disabled = False
                retry_soon = False
                nvmeof_service: Optional[NvmeofService] = None

                if (
                    dd.daemon_type == 'nvmeof'
                    and (
                        action == 'redeploy'
                        or (
                            action == 'reconfig'
                            and not skip_restart_for_reconfig
                        )
                    )
                ):
                    forced_redeploy = (
                        scheduled_action == 'redeploy'
                        and scheduled_action_force
                    )

                    nvmeof_service = cast(NvmeofService, svc_obj)

                    (
                        r,
                        nvmeof_redeploy_group,
                        nvmeof_gateway_disabled,
                        retry_soon,
                    ) = nvmeof_service.ok_to_redeploy(
                        dd,
                        nvmeof_redeploy_groups,
                        force=forced_redeploy,
                    )

                    if r.retval:
                        self.log.info(
                            'Delaying %s of %s: %s',
                            action,
                            dd.name(),
                            r.stderr,
                        )
                        if retry_soon:
                            self._daemon_retry_requested = True
                        continue

                try:
                    daemon_spec = CephadmDaemonDeploySpec.from_daemon_description(dd)
                    reconfig_extras: dict[str, Any] = {}
                    if skip_restart_for_reconfig:
                        reconfig_extras['skip_restart_for_reconfig'] = True
                    if send_signal_to_daemon:
                        reconfig_extras['send_signal_to_daemon'] = send_signal_to_daemon
                    self.mgr._daemon_action(
                        daemon_spec,
                        action=action,
                        **reconfig_extras,
                    )
                    # The daemon action itself completed successfully, so we record the
                    # NVMe-oF group as handled for this serve iteration.
                    if nvmeof_redeploy_group is not None:
                        nvmeof_redeploy_groups.add(nvmeof_redeploy_group)

                    # The requested daemon action completed successfully. Clear it before
                    # any NVMe-oF post-action handling so an enable failure does not cause
                    # the daemon to be redeployed again in the next serve iteration.
                    if self.mgr.cache.rm_scheduled_daemon_action(
                        dd.hostname, dd.name()
                    ):
                        self.mgr.cache.save_host(dd.hostname)

                    if nvmeof_gateway_disabled:
                        assert nvmeof_service is not None

                        enable_result = nvmeof_service.enable_gateway(dd)

                        if enable_result.retval:
                            spec = nvmeof_service._get_gateway_spec(dd)
                            assert spec is not None

                            gw_id = nvmeof_service._gateway_id(dd)

                            raise OrchestratorError(
                                f'Failed to re-enable NVMe-oF gateway {dd.name()} '
                                f'after {action}: {enable_result.stderr}. '
                                f'Gateway {gw_id} remains administratively disabled. '
                                f'You can enable it manually by running: '
                                f'ceph nvme-gw enable {gw_id} {spec.pool} {spec.group}'
                            )

                except OrchestratorError as e:
                    self.log.exception(e)
                    self.mgr.events.from_orch_error(e)
                    self._mark_spec_incomplete(dd.service_name())
                    if dd.daemon_type in daemons_post:
                        del daemons_post[dd.daemon_type]
                    # continue...
                except Exception as e:
                    self.log.exception(e)
                    self.mgr.events.for_daemon_from_exception(dd.name(), e)
                    self._mark_spec_incomplete(dd.service_name())
                    if dd.daemon_type in daemons_post:
                        del daemons_post[dd.daemon_type]
                    # continue...

        # do daemon post actions
        for daemon_type, daemon_descs in daemons_post.items():
            run_post = False
            for d in daemon_descs:
                if d.pending_daemon_config:
                    assert d.hostname is not None
                    cache_dd = self.mgr.cache.get_daemon(d.name(), d.hostname)
                    cache_dd.update_pending_daemon_config(False)
                    self.mgr.cache.save_host(d.hostname)
                    run_post = True
            if run_post:
                service_registry.get_service(daemon_type_to_service(
                    daemon_type)).daemon_check_post(daemon_descs)

        for svc_name, op_info in orphan_ops.items():
            if op_info['progress_done'] >= op_info['progress_total']:
                try:
                    self.mgr.ops.complete_operation(op_info['op_id'])
                except Exception:
                    self.log.debug('Failed to complete service-remove operation for %s',
                                   svc_name, exc_info=True)

    def _purge_deleted_services(self) -> None:
        self.log.debug('_purge_deleted_services')
        existing_services = self.mgr.spec_store.all_specs.items()
        for service_name, spec in list(existing_services):
            if service_name not in self.mgr.spec_store.spec_deleted:
                continue
            if self.mgr.cache.get_daemons_by_service(service_name):
                continue
            if spec.service_type in ['mon', 'mgr']:
                continue

            logger.info(f'Purge service {service_name}')

            service_registry.get_service(spec.service_type).purge(service_name)
            self.mgr.spec_store.finally_rm(service_name)

    def convert_tags_to_repo_digest(self) -> None:
        if not self.mgr.use_repo_digest:
            return
        settings = self.mgr.upgrade.get_distinct_container_image_settings()
        digests: Dict[str, ContainerInspectInfo] = {}
        for container_image_ref in set(settings.values()):
            if not is_repo_digest(container_image_ref):
                with self.mgr.async_timeout_handler(cmd=f'cephadm inspect-image (image {container_image_ref})'):
                    image_info = self.mgr.wait_async(
                        self._get_container_image_info(container_image_ref))
                if image_info.repo_digests:
                    # FIXME: we assume the first digest here is the best
                    assert is_repo_digest(image_info.repo_digests[0]), image_info
                digests[container_image_ref] = image_info

        for entity, container_image_ref in settings.items():
            if not is_repo_digest(container_image_ref):
                image_info = digests[container_image_ref]
                if image_info.repo_digests:
                    # FIXME: we assume the first digest here is the best
                    self.mgr.set_container_image(entity, image_info.repo_digests[0])

    def _calc_client_files(self) -> Dict[str, Dict[str, Tuple[int, int, int, bytes, str]]]:
        # host -> path -> (mode, uid, gid, content, digest)
        client_files: Dict[str, Dict[str, Tuple[int, int, int, bytes, str]]] = {}

        # ceph.conf
        config = self.mgr.get_minimal_ceph_conf().encode('utf-8')
        config_digest = ''.join('%02x' % c for c in hashlib.sha256(config).digest())
        cluster_cfg_dir = f'/var/lib/ceph/{self.mgr._cluster_fsid}/config'

        if self.mgr.manage_etc_ceph_ceph_conf:
            try:
                pspec = PlacementSpec.from_string(self.mgr.manage_etc_ceph_ceph_conf_hosts)
                ha = HostAssignment(
                    spec=ServiceSpec('mon', placement=pspec),
                    hosts=self.mgr.cache.get_conf_keyring_available_hosts(),
                    unreachable_hosts=self.mgr.cache.get_unreachable_hosts(),
                    draining_hosts=self.mgr.cache.get_conf_keyring_draining_hosts(),
                    daemons=[],
                    networks=self.mgr.cache.networks,
                )
                all_slots, _, _ = ha.place()
                for host in {s.hostname for s in all_slots}:
                    if host not in client_files:
                        client_files[host] = {}
                    ceph_conf = (0o644, 0, 0, bytes(config), str(config_digest))
                    client_files[host]['/etc/ceph/ceph.conf'] = ceph_conf
                    client_files[host][f'{cluster_cfg_dir}/ceph.conf'] = ceph_conf
            except Exception as e:
                self.mgr.log.warning(
                    f'unable to calc conf hosts: {self.mgr.manage_etc_ceph_ceph_conf_hosts}: {e}')

        # client keyrings
        for ks in list(self.mgr.keys.keys.values()):
            try:
                ret, keyring, err = self.mgr.mon_command({
                    'prefix': 'auth get',
                    'entity': ks.entity,
                })
                if ret:
                    self.log.warning(f'unable to fetch keyring for {ks.entity}')
                    continue
                digest = ''.join('%02x' % c for c in hashlib.sha256(
                    keyring.encode('utf-8')).digest())
                ha = HostAssignment(
                    spec=ServiceSpec('mon', placement=ks.placement),
                    hosts=self.mgr.cache.get_conf_keyring_available_hosts(),
                    unreachable_hosts=self.mgr.cache.get_unreachable_hosts(),
                    draining_hosts=self.mgr.cache.get_conf_keyring_draining_hosts(),
                    daemons=[],
                    networks=self.mgr.cache.networks,
                )
                all_slots, _, _ = ha.place()
                for host in {s.hostname for s in all_slots}:
                    if host not in client_files:
                        client_files[host] = {}
                    ceph_conf = (0o644, 0, 0, bytes(config), str(config_digest))
                    if ks.include_ceph_conf:
                        client_files[host]['/etc/ceph/ceph.conf'] = ceph_conf
                        client_files[host][f'{cluster_cfg_dir}/ceph.conf'] = ceph_conf
                    client_key = (ks.mode, ks.uid, ks.gid, keyring.encode('utf-8'), digest)
                    client_files[host][ks.path] = client_key
                    client_files[host][f'{cluster_cfg_dir}/{os.path.basename(ks.path)}'] = client_key
            except Exception as e:
                self.log.warning(
                    f'unable to calc client keyring {ks.entity} placement {ks.placement}: {e}')
        return client_files

    def _write_all_client_files(self) -> None:
        if self.mgr.manage_etc_ceph_ceph_conf or self.mgr.keys.keys:
            client_files = self._calc_client_files()
        else:
            client_files = {}

        @forall_hosts
        def _write_files(host: str) -> None:
            self._write_client_files(client_files, host)

        _write_files(self.mgr.cache.get_hosts())

    def _write_client_files(self,
                            client_files: Dict[str, Dict[str, Tuple[int, int, int, bytes, str]]],
                            host: str) -> None:
        updated_files = False
        if self.mgr.cache.is_host_unreachable(host):
            return
        old_files = self.mgr.cache.get_host_client_files(host).copy()
        for path, m in client_files.get(host, {}).items():
            mode, uid, gid, content, digest = m
            if path in old_files:
                match = old_files[path] == (digest, mode, uid, gid)
                del old_files[path]
                if match:
                    continue
            self.log.info(f'Updating {host}:{path}')
            with self.mgr.async_timeout_handler(host, f'cephadm deploy-file ({path})'):
                self.mgr.wait_async(self._deploy_file_via_cephadm(
                    host, path, content, mode, uid, gid))
            self.mgr.cache.update_client_file(host, path, digest, mode, uid, gid)
            updated_files = True
        for path in old_files.keys():
            if path == '/etc/ceph/ceph.conf':
                continue
            self.log.info(f'Removing {host}:{path}')
            with self.mgr.async_timeout_handler(host, f'cephadm remove-file ({path})'):
                self.mgr.wait_async(self._run_cephadm(
                    host, cephadmNoImage, 'remove-file', ['--path', path]))
            updated_files = True
            self.mgr.cache.removed_client_file(host, path)
        if updated_files:
            self.mgr.cache.save_host(host)

    async def _create_daemon(self,
                             daemon_spec: CephadmDaemonDeploySpec,
                             reconfig: bool = False,
                             osd_uuid_map: Optional[Dict[str, Any]] = None,
                             skip_restart_for_reconfig: bool = False,
                             send_signal_to_daemon: Optional[str] = None,
                             ) -> str:

        daemon_params: Dict[str, Any] = {}
        with set_exception_subject('service', orchestrator.DaemonDescription(
                daemon_type=daemon_spec.daemon_type,
                daemon_id=daemon_spec.daemon_id,
                hostname=daemon_spec.host,
        ).service_id(), overwrite=True):

            try:
                image = ''
                start_time = datetime_now()
                ports: List[int] = daemon_spec.ports if daemon_spec.ports else []
                port_ips: Dict[str, str] = daemon_spec.port_ips if daemon_spec.port_ips else {}

                if daemon_spec.daemon_type == 'container':
                    spec = cast(CustomContainerSpec,
                                self.mgr.spec_store[daemon_spec.service_name].spec)
                    image = spec.image

                # TCP port to open in the host firewall
                if len(ports) > 0:
                    daemon_params['tcp_ports'] = list(ports)

                if port_ips:
                    daemon_params['port_ips'] = port_ips

                # osd deployments needs an --osd-uuid arg
                if daemon_spec.daemon_type == 'osd':
                    if not osd_uuid_map:
                        osd_uuid_map = self.mgr.get_osd_uuid_map()
                    osd_uuid = osd_uuid_map.get(daemon_spec.daemon_id)
                    if not osd_uuid:
                        raise OrchestratorError('osd.%s not in osdmap' % daemon_spec.daemon_id)
                    daemon_params['osd_fsid'] = osd_uuid
                    # we may need a dm-crypt key to rotate this OSD's keyring
                    # if it is encrypted. If it is not encrypted, no such
                    # key will exist
                    rc, ckg_out, ckg_err = self.mgr.mon_command({
                        'prefix': 'config-key get',
                        'key': f'dm-crypt/osd/{osd_uuid}/luks',
                    })
                    if not rc and ckg_out:
                        daemon_params['osd_dm_crypt_key'] = ckg_out

                if reconfig:
                    daemon_params['reconfig'] = True
                if skip_restart_for_reconfig:
                    daemon_params['skip_restart_for_reconfig'] = True
                if send_signal_to_daemon:
                    daemon_params['send_signal_to_daemon'] = send_signal_to_daemon
                if self.mgr.allow_ptrace:
                    daemon_params['allow_ptrace'] = True
                if self.mgr.log_deploy_configuration:
                    daemon_params['log_deploy_configuration'] = True

                # crash daemon ids use the short hostname while the cephx key
                # is client.crash.<inventory host>: pass the auth entity
                # explicitly so the deployed unit authenticates as the key
                # even when the two names differ.
                if daemon_spec.daemon_type == 'crash':
                    daemon_params['auth_entity'] = daemon_spec.entity_name()

                daemon_spec, extra_container_args, extra_entrypoint_args = self._setup_extra_deployment_args(daemon_spec, daemon_params)
                init_containers = self._setup_init_containers(daemon_spec, daemon_params)

                if daemon_spec.service_name in self.mgr.spec_store:
                    configs = self.mgr.spec_store[daemon_spec.service_name].spec.custom_configs
                    if configs is not None:
                        daemon_spec.final_config.update(
                            {'custom_config_files': [c.to_json() for c in configs]})

                registry_credentials = self.mgr.get_store('registry_credentials')
                if self.mgr.cache.host_needs_registry_login(daemon_spec.host) and registry_credentials:
                    await self._registry_login(daemon_spec.host, json.loads(registry_credentials))

                self.log.info('%s daemon %s on %s' % (
                    'Reconfiguring' if reconfig else 'Deploying',
                    daemon_spec.name(), daemon_spec.host))

                termination_grace_period = None
                if daemon_spec.service_name in self.mgr.spec_store:
                    svc_spec = self.mgr.spec_store[daemon_spec.service_name].spec
                    termination_grace_period = getattr(svc_spec, 'termination_grace_period_seconds', None)

                if termination_grace_period is not None:
                    daemon_params['termination_grace_period_seconds'] = int(termination_grace_period)

                out, err, code = await self._run_cephadm(
                    daemon_spec.host,
                    daemon_spec.name(),
                    ['_orch', 'deploy'],
                    [],
                    stdin=exchange.Deploy(
                        fsid=self.mgr._cluster_fsid,
                        name=daemon_spec.name(),
                        image=image,
                        params=daemon_params,
                        meta=exchange.DeployMeta(
                            service_name=daemon_spec.service_name,
                            ports=daemon_spec.ports,
                            ip=daemon_spec.ip,
                            deployed_by=self.mgr.get_active_mgr_digests(),
                            rank=daemon_spec.rank,
                            rank_generation=daemon_spec.rank_generation,
                            extra_container_args=ArgumentSpec.map_json(
                                extra_container_args,
                            ),
                            extra_entrypoint_args=ArgumentSpec.map_json(
                                extra_entrypoint_args,
                            ),
                            init_containers=init_containers,
                        ),
                        config_blobs=daemon_spec.final_config,
                    ).dump_json_str(),
                    use_current_daemon_image=reconfig,
                    error_ok=True
                )

                # return number corresponding to DAEMON_FAILED_ERROR
                # in src/cephadm/cephadmlib/constants.
                # TODO: link these together so one cannot be changed without the other
                if code == 17:
                    # daemon failed on systemctl start command, meaning while
                    # deployment failed the daemon is present and we should handle
                    # this as if the deploy command "succeeded" and mark the daemon
                    # as failed later when we fetch its status
                    self.mgr.log.error(
                        f'[{daemon_spec.host}] Deployment of {daemon_spec.name()} '
                        f'failed during "systemctl start" command')
                    self.mgr.spec_store.mark_start_failed(daemon_spec.service_name, daemon_spec.name())
                elif code:
                    # some other failure earlier in the deploy process. Just raise an exception
                    # the same as we would in _run_cephadm on a nonzero rc
                    raise OrchestratorError(
                        f'cephadm exited with an error code: {code} on host '
                        f'{daemon_spec.host}, stderr: {err}')

                # refresh daemon state?  (ceph daemon reconfig does not need it)
                if not reconfig or daemon_spec.daemon_type not in CEPH_TYPES:
                    if not code and daemon_spec.host in self.mgr.cache.daemons:
                        # prime cached service state with what we (should have)
                        # just created
                        sd = daemon_spec.to_daemon_description(
                            DaemonDescriptionStatus.starting, 'starting')
                        # If daemon requires post action, then mark pending_daemon_config as true
                        if daemon_spec.daemon_type in REQUIRES_POST_ACTIONS:
                            sd.update_pending_daemon_config(True)
                        self.mgr.cache.add_daemon(daemon_spec.host, sd)
                    self.mgr.cache.invalidate_host_daemons(daemon_spec.host)
                elif reconfig and daemon_spec.daemon_type == 'mgr':
                    cache_host = daemon_spec.host
                    if not code and self.mgr.cache.has_daemon(daemon_spec.name()):
                        existing_dd = self.mgr.cache.get_daemon(daemon_spec.name())
                        existing_dd.ports = daemon_spec.ports
                        cache_host = existing_dd.hostname or daemon_spec.host
                        self.mgr.cache.add_daemon(cache_host, existing_dd)
                    self.mgr.cache.invalidate_host_daemons(cache_host)

                if daemon_spec.daemon_type != 'agent':
                    self.mgr.cache.update_daemon_config_deps(
                        daemon_spec.host, daemon_spec.name(), daemon_spec.deps, start_time)
                    self.mgr.cache.save_host(daemon_spec.host)
                elif not code:
                    # Only mark agent config current after a confirmed successful
                    # deploy/reconfig. Agent reconfig/deploy writes required_files
                    # (including agent.json) before restart, so code == 0 means the
                    # new MGR endpoint was applied. On failure, leave deps unchanged
                    # so _check_agent keeps retrying (last_deps != deps) until the
                    # new MGR endpoint is actually delivered.
                    self.mgr.agent_cache.agent_config_successfully_delivered(daemon_spec)
                    self.log.info(
                        f"Agent config deps updated on {daemon_spec.host} after successful "
                        f"{'reconfig' if reconfig else 'deploy'} (deps={daemon_spec.deps})")
                else:
                    self.log.warning(
                        f"Agent {'reconfig' if reconfig else 'deploy'} on {daemon_spec.host} "
                        f"exited with code {code}; leaving agent config deps unchanged so "
                        f"delivery of updated MGR endpoint can be retried")
                msg = "{} {} on host '{}'".format(
                    'Reconfigured' if reconfig else 'Deployed', daemon_spec.name(), daemon_spec.host)
                if not code:
                    self.mgr.events.for_daemon(daemon_spec.name(), OrchestratorEvent.INFO, msg)
                else:
                    what = 'reconfigure' if reconfig else 'deploy'
                    self.mgr.events.for_daemon(
                        daemon_spec.name(), OrchestratorEvent.ERROR, f'Failed to {what}: {err}')
                self.mgr.recently_altered_daemons[daemon_spec.name()] = datetime_now()
                return msg
            except OrchestratorError:
                redeploy = daemon_spec.name() in self.mgr.cache.get_daemon_names()
                if not reconfig and not redeploy:
                    # we have to clean up the daemon. E.g. keyrings.
                    servict_type = daemon_type_to_service(daemon_spec.daemon_type)
                    dd = daemon_spec.to_daemon_description(DaemonDescriptionStatus.error, 'failed')
                    service_registry.get_service(servict_type).post_remove(dd, is_failed_deploy=True)
                raise

    def _setup_extra_deployment_args(
        self,
        daemon_spec: CephadmDaemonDeploySpec,
        params: Dict[str, Any],
    ) -> Tuple[CephadmDaemonDeploySpec, Optional[ArgumentList], Optional[ArgumentList]]:
        # this function is for handling any potential user specified
        # (in the service spec) extra runtime or entrypoint args for a daemon
        # we are going to deploy. Effectively just adds a set of extra args to
        # pass to the cephadm binary to indicate the daemon being deployed
        # needs extra runtime/entrypoint args. Returns the modified daemon spec
        # as well as what args were added (as those are included in unit.meta file)
        def _to_args(lst: ArgumentList) -> List[str]:
            out: List[str] = []
            for argspec in lst:
                out.extend(argspec.to_args())
            return out

        try:
            eca = daemon_spec.extra_container_args
            if eca:
                params['extra_container_args'] = _to_args(eca)
        except AttributeError:
            eca = None
        try:
            eea = daemon_spec.extra_entrypoint_args
            if eea:
                params['extra_entrypoint_args'] = _to_args(eea)
        except AttributeError:
            eea = None
        return daemon_spec, eca, eea

    def _setup_init_containers(
        self,
        daemon_spec: CephadmDaemonDeploySpec,
        params: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        """Handle any init containers - containers that run before a daemon (detached)
        container that are expected to run for a short time and then exit.
        """
        # does the daemon_spec provide init_containers?
        ics = getattr(daemon_spec, 'init_containers', None)
        if not ics:
            return []
        ic_meta = []
        ic_params = params['init_containers'] = []
        for ic in ics:
            ic_meta.append(ic.to_json())
            ic_params.append(ic.to_json(flatten_args=True))
        return ic_meta

    def _remove_daemon(self, name: str, host: str, no_post_remove: bool = False, force_delete_data: bool = False) -> str:
        """
        Remove a daemon
        """
        dd = self.mgr.cache.get_daemon(name)
        daemon_type = dd.daemon_type
        daemon_id = dd.daemon_id
        assert (daemon_type is not None and daemon_id is not None)
        daemon = orchestrator.DaemonDescription(
            daemon_type=daemon_type,
            daemon_id=daemon_id,
            service_name=dd.service_name(),
            hostname=host)

        with set_exception_subject('service', daemon.service_id(), overwrite=True):

            service_registry.get_service(daemon_type_to_service(daemon_type)).pre_remove(daemon)
            # NOTE: we are passing the 'force' flag here, which means
            # we can delete a mon instances data.
            args = ['--name', name, '--force']
            if force_delete_data:
                args.append('--force-delete-data')
            if dd.ports:
                args.extend(['--tcp-ports', ' '.join(map(str, dd.ports))])

            self.log.info('Removing daemon %s from %s -- ports %s' % (name, host, dd.ports))
            with self.mgr.async_timeout_handler(host, f'cephadm rm-daemon (daemon {name})'):
                out, err, code = self.mgr.wait_async(self._run_cephadm(
                    host, name, 'rm-daemon', args))
            if not code:
                # remove item from cache
                self.mgr.cache.rm_daemon(host, name)
                self.mgr.spec_store.clear_start_failed(dd.service_name(), name)
            self.mgr.cache.invalidate_host_daemons(host)

            if not no_post_remove:
                if daemon_type not in ['iscsi']:
                    service_registry.get_service(daemon_type_to_service(
                        daemon_type)).post_remove(daemon, is_failed_deploy=False)
                else:
                    self.mgr.scheduled_async_actions.append(lambda: service_registry.get_service(daemon_type_to_service(
                                                            daemon_type)).post_remove(daemon, is_failed_deploy=False))
                    self.mgr._kick_serve_loop()

            self.mgr.recently_altered_daemons[name] = datetime_now()
            return "Removed {} from host '{}'".format(name, host)

    async def _run_cephadm_json(self,
                                host: str,
                                entity: Union[CephadmNoImage, str],
                                command: str,
                                args: List[str],
                                no_fsid: Optional[bool] = False,
                                error_ok: Optional[bool] = False,
                                image: Optional[str] = "",
                                log_output: Optional[bool] = True,
                                use_current_daemon_image: bool = False,
                                timeout: Optional[int] = None,
                                ) -> Any:
        try:
            out, err, code = await self._run_cephadm(
                host, entity, command, args, no_fsid=no_fsid, error_ok=error_ok,
                image=image, log_output=log_output,
                use_current_daemon_image=use_current_daemon_image,
                timeout=timeout)
            if code:
                raise OrchestratorError(f'host {host} `cephadm {command}` returned {code}: {err}')
        except Exception as e:
            raise OrchestratorError(f'host {host} `cephadm {command}` failed: {e}')
        try:
            return json.loads(''.join(out))
        except (ValueError, KeyError):
            msg = f'host {host} `cephadm {command}` failed: Cannot decode JSON'
            self.log.exception(f'{msg}: {"".join(out)}')
            raise OrchestratorError(msg)

    async def _run_cephadm(self,
                           host: str,
                           entity: Union[CephadmNoImage, str],
                           command: Union[str, List[str]],
                           args: List[str],
                           addr: Optional[str] = "",
                           stdin: Optional[Union[str, bytes]] = "",
                           no_fsid: Optional[bool] = False,
                           error_ok: Optional[bool] = False,
                           image: Optional[str] = "",
                           env_vars: Optional[List[str]] = None,
                           log_output: Optional[bool] = True,
                           timeout: Optional[int] = None,  # timeout in seconds
                           use_current_daemon_image: bool = False,
                           ) -> Tuple[List[str], List[str], int]:
        """
        Run cephadm on the remote host with the given command + args

        Important: You probably don't want to run _run_cephadm from CLI handlers

        :env_vars: in format -> [KEY=VALUE, ..]
        """

        # 'check-host' is logged with how long each step took, as is any
        # call that had to copy the cephadm binary: adding a host does both,
        # and adding many hosts at once is slow.
        command_name = command if isinstance(command, str) else ' '.join(command)
        log_timing = command_name == 'check-host'
        timer = _PhaseTimer()

        def _log_timing(failure: str = '') -> None:
            if log_timing:
                self.log.info(
                    f'{command_name} on {host}'
                    + (f' ({addr})' if addr else '')
                    + (f' ({failure})' if failure else '')
                    + f' took {timer.summary()}')

        try:
            await self.mgr.ssh._remote_connection(host, addr)
        except asyncio.CancelledError:
            _log_timing('cancelled')
            raise
        except Exception:
            _log_timing('failed')
            raise
        timer.mark('connect')

        self.log.debug(f"[{host}] _run_cephadm : command = {command}")
        self.log.debug(f"[{host}] _run_cephadm : args = {args}")

        bypass_image = ('agent')

        assert image or entity
        # Skip the image check for daemons deployed that are not ceph containers
        if not str(entity).startswith(bypass_image):
            if not image and entity is not cephadmNoImage:
                image = self.mgr.get_container_image(
                    entity,
                    use_current_daemon_image=use_current_daemon_image
                )

        final_args = []

        # global args
        if env_vars:
            for env_var_pair in env_vars:
                final_args.extend(['--env', env_var_pair])

        if image:
            final_args.extend(['--image', image])

        cephadm_log_level = self.mgr.cephadm_binary_logging_level or 'debug'
        final_args.extend(['--logging-level', cephadm_log_level])

        if not self.mgr.container_init:
            final_args += ['--no-container-init']

        if not self.mgr.cgroups_split:
            final_args += ['--no-cgroups-split']

        if not timeout:
            # default global timeout if no timeout was passed
            timeout = self.mgr.default_cephadm_command_timeout
            # put a lower bound of 60 seconds in case users
            # accidentally set it to something unreasonable.
            # For example if they though it was in minutes
            # rather than seconds
            if timeout < 60:
                self.log.info(f'Found default timeout set to {timeout}. Instead trying minimum of 60.')
                timeout = 60
            # subtract a small amount to give this timeout
            # in the binary a chance to actually happen over
            # the asyncio based timeout in the mgr module
            timeout -= 5
        final_args += ['--timeout', str(timeout)]

        if self.mgr.cephadm_log_destination:
            values = self.mgr.cephadm_log_destination.split(',')
            for value in values:
                final_args.append(f'--log-dest={value}')

        # subcommand
        if isinstance(command, list):
            final_args.extend([str(v) for v in command])
        else:
            final_args.append(command)

        # subcommand args
        if not no_fsid:
            final_args += ['--fsid', self.mgr._cluster_fsid]

        final_args += args

        # exec
        self.log.debug('[%s] args: %s' % (host, ' '.join(final_args)))
        if self.mgr.mode == 'root':
            # agent has cephadm binary as an extra file which is
            # therefore passed over stdin. Even for debug logs it's too much
            if stdin and 'agent' not in str(entity):
                if isinstance(stdin, bytes):
                    self.log.debug('[%s] stdin: <binary len %d>', host, len(stdin))
                else:
                    if self.mgr.log_deploy_configuration:
                        self.log.debug('[%s] stdin: %s', host, stdin)

            # If SSH hardening is enabled, call invoker directly without which python
            if self.mgr.sudo_hardening and self.mgr.invoker_path:
                # For invoker, pass all args as a single string
                cmd = ssh.RemoteCommand(
                    ssh.Executables.INVOKER,
                    ['run', self.mgr.cephadm_binary_path, '--'] + final_args
                )
            else:
                # cephadm_binary_path must be converted into a RemoteExecutable.
                cmd = ssh.RemoteCommand(
                    ssh.RemoteExecutable(self.mgr.cephadm_binary_path),
                    final_args
                )

            try:
                out, err, code = await self.mgr.ssh._execute_command(
                    host, cmd, stdin=stdin, addr=addr)
                timer.mark(command_name)
                if code == 2 or code == 127 or 'command not found' in err:
                    # Use invoker to check file existence when SSH hardening is enabled
                    if self.mgr.sudo_hardening and self.mgr.invoker_path:
                        check_cmd = ssh.RemoteCommand(
                            ssh.Executables.INVOKER,
                            ['check_binary', self.mgr.cephadm_binary_path]
                        )
                    else:
                        check_cmd = ssh.RemoteCommand(
                            ssh.Executables.LS,
                            [self.mgr.cephadm_binary_path]
                        )
                    out_ls, err_ls, code_ls = await self.mgr.ssh._execute_command(host, check_cmd, addr=addr,
                                                                                  log_command=log_output)
                    timer.mark('binary check')
                    if code_ls == 2:
                        log_timing = True
                        await self._deploy_cephadm_binary(host, addr)
                        timer.mark('binary copy')
                        out, err, code = await self.mgr.ssh._execute_command(
                            host, cmd, stdin=stdin, addr=addr)
                        timer.mark(command_name)
                        # if there is an agent on this host, make sure it is using the most recent
                        # version of cephadm binary
                        if host in self.mgr.inventory:
                            for agent in self.mgr.cache.get_daemons_by_type('agent', host):
                                self.mgr._schedule_daemon_action(agent.name(), 'redeploy')

            except asyncio.CancelledError:
                _log_timing('cancelled')
                raise
            except Exception as e:
                # No reset of the host's connection here: _execute_command()
                # closes the connection a command failed on, and
                # _remote_connection() replaces a closed one. The cached
                # connection may be in use by other commands for the host.
                _log_timing('failed')
                if error_ok:
                    return [], [str(e)], 1
                raise

        elif self.mgr.mode == 'cephadm-package':
            try:
                # Wrap with invoker if SSH hardening is enabled
                if self.mgr.sudo_hardening and self.mgr.invoker_path:
                    cmd = ssh.RemoteCommand(
                        ssh.Executables.INVOKER,
                        ['run', str(CEPHADM_EXE), '--'] + final_args
                    )
                else:
                    cmd = ssh.RemoteCommand(CEPHADM_EXE, final_args)
                out, err, code = await self.mgr.ssh._execute_command(
                    host, cmd, stdin=stdin, addr=addr)
                timer.mark(command_name)
            except asyncio.CancelledError:
                _log_timing('cancelled')
                raise
            except Exception as e:
                # see the 'root' mode case above
                _log_timing('failed')
                if error_ok:
                    return [], [str(e)], 1
                raise
        else:
            assert False, 'unsupported mode'
        _log_timing(f'exit code {code}' if code else '')

        if log_output:
            self.log.debug(f'[{host}] code: {code}')
            if out:
                self.log.debug(f'[{host}] out: {out}')
            if err:
                self.log.debug(f'[{host}] err: {err}')
        if code and not error_ok:
            raise OrchestratorError(
                f'cephadm exited with an error code: {code} on host {host}, '
                f'stderr: {err}')
        return [out], [err], code

    async def _get_container_image_info(
            self, image_name: str,
            host: Optional[str] = None,
            timeout: Optional[int] = None) -> ContainerInspectInfo:
        if host is None:
            host = self.mgr._any_inventory_host()
        if not host:
            raise OrchestratorError('no hosts defined')
        registry_credentials = self.mgr.get_store('registry_credentials')
        if self.mgr.cache.host_needs_registry_login(host) and registry_credentials:
            await self._registry_login(host, json.loads(registry_credentials))

        j = None
        if not self.mgr.use_repo_digest:
            try:
                j = await self._run_cephadm_json(host, '', 'inspect-image', [],
                                                 image=image_name, no_fsid=True,
                                                 error_ok=True, timeout=timeout)
            except OrchestratorError:
                pass

        if not j:
            pullargs: List[str] = []
            if self.mgr.registry_insecure:
                pullargs.append("--insecure")

            j = await self._run_cephadm_json(host, '', 'pull', pullargs,
                                             image=image_name, no_fsid=True,
                                             timeout=timeout)
        r = ContainerInspectInfo(
            j['image_id'],
            j.get('ceph_version'),
            j.get('repo_digests')
        )
        self.log.debug(f'image {image_name} -> {r}')
        return r

    # function responsible for logging single host into custom registry
    async def _registry_login(self, host: str, registry_json: Dict[str, list[Dict[str, str]]]) -> Optional[str]:
        self.log.debug(
            f"Attempting to log host {host} into custom registries")
        # want to pass info over stdin rather than through normal list of args
        out, err, code = await self._run_cephadm(
            host, 'mon', 'registry-login',
            ['--registry-json', '-'], stdin=json.dumps(registry_json), error_ok=True)
        if code:
            return f"Host {host} failed to login to all registries"
        return None

    async def _deploy_file_via_cephadm(
        self,
        host: str,
        path: str,
        content: bytes,
        mode: Optional[int] = None,
        uid: Optional[int] = None,
        gid: Optional[int] = None,
        addr: Optional[str] = None,
    ) -> None:
        """Write a host file using ``cephadm deploy-file`` (stdin = raw file bytes)."""
        args: List[str] = ['--path', path]
        if mode is not None:
            args.extend(['--mode', oct(mode)[2:]])
        if uid is not None and gid is not None:
            args.extend(['--uid', str(uid), '--gid', str(gid)])
        await self._run_cephadm(
            host,
            cephadmNoImage,
            'deploy-file',
            args,
            stdin=content,
            addr=addr or '',
        )

    async def _deploy_cephadm_binary(self, host: str, addr: Optional[str] = None) -> None:
        # Use tee (from coreutils) to create a copy of cephadm on the target machine
        self.log.info(f"Deploying cephadm binary to {host}")
        if self.mgr.sudo_hardening and self.mgr.invoker_path:
            # Use invoker for secure deployment when SSH hardening is enabled
            await self.mgr.ssh._deploy_cephadm_binary_via_invoker(
                host, self.mgr.cephadm_binary_path, self.mgr._cephadm, addr=addr)
        else:
            await self.mgr.ssh._write_remote_file(host, self.mgr.cephadm_binary_path,
                                                  self.mgr._cephadm, addr=addr, mode=0o744)

    def _retry_failed_operations(self) -> None:
        self.log.debug('_retry_failed_operations')
        # retry nfs fencing for failed specs
        failed_services = self.mgr.get_store('nfs_fencing_failed_services')
        services = failed_services.split(',') if failed_services else []
        to_remove = []
        for service_name in services:
            if service_name not in self.mgr.spec_store:
                to_remove.append(service_name)
                continue
            spec = self.mgr.spec_store[service_name].spec
            rank_map = self.mgr.spec_store[spec.service_name()].rank_map or {}
            daemons = self.mgr.cache.get_daemons_by_service(service_name)
            svc = service_registry.get_service('nfs')
            self.log.debug('Retry NFS fence old rank for %s service', service_name)
            svc.fence_old_ranks(spec, rank_map, len(daemons))
        if to_remove:
            self.log.debug('Remove NFS service from retry fence old ranks as services %s are removed', to_remove)
            svc = cast(NFSService, service_registry.get_service('nfs'))
            svc.update_failed_fencing_services_remove_missing(to_remove)


def _host_selector(svc: Any) -> Optional[HostSelector]:
    if hasattr(svc, 'filter_host_candidates'):
        return cast(HostSelector, svc)
    return None


def _ceph_service_next_action(
    action: Optional[str],
    daemon_type: str,
    name: str,
    mgr: 'CephadmOrchestrator',
    last_config: Optional[datetime.datetime],
) -> Optional[str]:
    if daemon_type not in CEPH_TYPES:
        return action
    if last_config is None:
        return action
    if action in ['reconfig', 'redeploy']:
        return action

    if mgr.last_monmap and mgr.last_monmap > last_config:
        if mgr.upgrade.upgrade_state is not None and not mgr.upgrade.upgrade_state.paused:
            logger.debug('Skipping reconfig of %s for monmap change (upgrade in progress)' % name)
        else:
            logger.info('Reconfiguring %s (monmap changed)...' % name)
            return 'reconfig'

    if mgr.extra_ceph_conf_is_newer(last_config):
        logger.info('Reconfiguring %s (extra config changed)...', name)
        return 'reconfig'
    return action
