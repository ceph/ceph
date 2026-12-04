import logging

from typing import List, Dict, Tuple, TYPE_CHECKING

from dataclasses import dataclass
from orchestrator import (
    OrchestratorError,
    DaemonDescription,
)
from cephadm import utils
from ceph.cephadm.d3n_types import d3n_parse_dev_from_path
if TYPE_CHECKING:
    from cephadm.module import CephadmOrchestrator


logger = logging.getLogger(__name__)


@dataclass
class D3NDevicePlanner:
    mgr: "CephadmOrchestrator"

    def _d3n_fail_if_devs_used_by_other_rgw_service(self, host: str, devs: List[str], service_name: str) -> None:
        wanted = set(devs)

        # check rgw daemons on this host
        rgw_daemons = self.mgr.cache.get_daemons_by_type('rgw', host=host)

        for dd in rgw_daemons:
            # skip daemons that belong to the same service
            other_service = dd.service_name()

            if other_service == service_name:
                continue

            who = utils.name_to_config_section(dd.name())
            ret, out, err = self.mgr.check_mon_command({
                'prefix': 'config get',
                'who': who,
                'name': 'rgw_d3n_l1_datacache_persistent_path',
            })
            if ret != 0:
                continue

            p = out or ''
            p = p.strip()
            if not p:
                continue

            used_dev = d3n_parse_dev_from_path(p)
            if used_dev and used_dev in wanted:
                raise OrchestratorError(
                    f'D3N device conflict on host "{host}": device "{used_dev}" is already used by RGW service "{other_service}" '
                    f'(daemon {dd.name()}). Refuse to reuse across services.'
                )

    def _d3n_gc_and_prune_alloc(
            self,
            alloc: Dict[str, str],
            devs: list[str],
            daemon_details: list[DaemonDescription],
            current_daemon_id: str,
            key: tuple[str, str],
    ) -> None:
        """
        Prune invalid and stale entries from the per-(service, host) D3N allocation map.

        Keep in-flight allocations during fresh deployment to avoid losing initial
        daemon-to-device assignments before daemons appear in the mgr cache.
        """
        invalid = [did for did, dev in alloc.items() if dev not in devs]
        for did in invalid:
            del alloc[did]

        logger.debug(
            f"[D3N][alloc] prune-invalid: key={key} removed={invalid} "
            f"devs={devs} alloc_now={alloc}"
        )

        if not daemon_details:
            logger.debug(
                f"[D3N][alloc] gc: key={key} no daemon_details yet; "
                f"preserving in-flight alloc={alloc}"
            )
            return

        live_daemon_ids: set[str] = set()
        for dd in daemon_details:
            if dd.daemon_id:
                live_daemon_ids.add(dd.daemon_id)

        if current_daemon_id:
            live_daemon_ids.add(current_daemon_id)

        stale = [did for did in list(alloc.keys()) if did not in live_daemon_ids]
        for did in stale:
            del alloc[did]

        logger.debug(
            f"[D3N][alloc] gc: key={key} live={sorted(live_daemon_ids)} "
            f"removed={stale} alloc_now={alloc}"
        )

    def _d3n_get_allocator(self) -> Dict[Tuple[str, str], Dict[str, str]]:
        """
        Return the in-memory D3N device allocation map.

        This is intentionally stored on the mgr module instance (self.mgr) as
        ephemeral state to keep per-(service, host) device selections stable across
        repeated scheduling cycles within the lifetime of the mgr process.

        It is not persisted to disk/mon-store; it will be rebuilt after mgr restart
        and also pruned via _d3n_gc_and_prune_alloc() based on currently running
        daemons.

        The map is created in CephadmOrchestrator.__init__(), not lazily here:
        d3n_alloc_locks is keyed by host and so cannot serialize the creation
        of the map itself.
        """
        return self.mgr._d3n_device_alloc

    def _d3n_choose_device_for_daemon(
            self,
            service_name: str,
            host: str,
            devs: list[str],
            daemon_id: str,
            daemon_details: list[DaemonDescription],
    ) -> str:
        alloc_all = self._d3n_get_allocator()
        key = (service_name, host)
        alloc = alloc_all.setdefault(key, {})
        assert isinstance(alloc, dict)
        reason = "unknown"

        self._d3n_gc_and_prune_alloc(alloc, devs, daemon_details, daemon_id, key)

        logger.info(
            f"[D3N][alloc] pre-choose key={key} daemon={daemon_id} "
            f"daemon_details={len(daemon_details)} devs={devs} alloc={alloc}"
        )

        if daemon_id in alloc:
            logger.info(f"[D3N][alloc] reuse existing mapping daemon={daemon_id} dev={alloc[daemon_id]}")
            return alloc[daemon_id]

        used = set(alloc.values())
        free = [d for d in devs if d not in used]
        if free:
            chosen = free[0]  # 1:1 mapping whenever possible
        else:
            chosen = devs[len(alloc) % len(devs)]  # share the device when unavoidable
            reason = "round-robin/share"
        alloc[daemon_id] = chosen
        logger.info(f"[D3N][alloc] chosen={chosen} reason={reason} alloc_now={alloc}")
        return chosen

    def warn_if_sharing_unavoidable(
        self,
        service_name: str,
        host: str,
        devs: list[str],
    ) -> None:
        # snapshot for a log message only; the count may be stale by the time
        # it is formatted
        with self.mgr.d3n_alloc_locks.hold(host):
            alloc_count = len(self._d3n_get_allocator().get((service_name, host), {}))
        if alloc_count > len(devs):
            logger.warning(
                f'D3N cache sub-optimal on host "{host}" for service "{service_name}": '
                f'{alloc_count} RGW daemons but only {len(devs)} devices; devices will be shared.'
            )

    def plan_device_for_daemon(
        self,
        service_name: str,
        host: str,
        devs: list[str],
        daemon_id: str,
        daemon_details: list[DaemonDescription],
    ) -> str:
        # The planner is created per call but works on one allocation map held
        # by the mgr, so the locks live there too. Check and choose under the
        # same lock, otherwise two daemons prepared concurrently can both pass
        # the conflict check and then both allocate.
        #
        # The lock is per host, which is all the invariant needs: the check
        # only looks at RGW daemons on this host and the allocations are keyed
        # by (service, host). The check does a mon 'config get' per peer
        # daemon on the host, so the section is not cheap - keeping it per
        # host means daemons elsewhere are prepared in parallel and a slow mon
        # holds up one host instead of the whole upgrade.
        #
        # This serializes only the allocations made by this mgr; it is not a
        # cluster-wide reservation of the device.
        with self.mgr.d3n_alloc_locks.hold(host):
            self._d3n_fail_if_devs_used_by_other_rgw_service(host, devs, service_name)
            return self._d3n_choose_device_for_daemon(service_name, host, devs, daemon_id, daemon_details)
