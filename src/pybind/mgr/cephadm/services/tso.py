import errno
import ipaddress
import json
import logging
from typing import Any, Dict, List, Optional, Set, TYPE_CHECKING, cast

from mgr_module import HandleCommandResult
from ceph.deployment.service_spec import ServiceSpec, TSOSpec
from orchestrator import DaemonDescription, OrchestratorError

from .service_registry import register_cephadm_service
from .cephadmservice import CephService, CephadmDaemonDeploySpec, DaemonDeployContext
from cephadm import utils

if TYPE_CHECKING:
    from cephadm.module import CephadmOrchestrator

logger = logging.getLogger(__name__)


@register_cephadm_service
class TSOService(CephService):
    """ceph-tso daemons. One service is one TSO domain; the monitors pick the
    active daemon of the domain, the others are standbys."""
    TYPE = 'tso'
    # mon 'profile tso' = mon r + tso rw: register, renew and yield with
    # `tso beacon` and read `tso status`. Not `tso fail/config/rm` (rwx).
    CAPS = ['mon', 'profile tso']

    def _tso_spec(self, service_name: str) -> TSOSpec:
        spec = self.mgr.spec_store[service_name].spec
        return cast(TSOSpec, spec)

    def _addr_for(self, daemon_spec: CephadmDaemonDeploySpec) -> str:
        """The address clients and the monitors should use for this daemon."""
        addr = daemon_spec.ip or self.mgr.inventory.get_addr(daemon_spec.host)
        try:
            ipaddress.ip_address(addr)
        except ValueError:
            addr = utils.resolve_ip(addr)
        return addr

    def prepare_create(
            self,
            deploy_ctx: DaemonDeployContext,
    ) -> CephadmDaemonDeploySpec:
        daemon_spec = deploy_ctx.daemon_spec
        assert self.TYPE == daemon_spec.daemon_type
        spec = deploy_ctx.service_spec
        if not isinstance(spec, TSOSpec):
            spec = self._tso_spec(daemon_spec.service_name)

        if not daemon_spec.ports:
            daemon_spec.ports = spec.get_port_start()
        port = daemon_spec.ports[0]
        addr = self._addr_for(daemon_spec)
        v6 = ipaddress.ip_address(addr).version == 6
        host_port = f'[{addr}]:{port}' if v6 else f'{addr}:{port}'
        if daemon_spec.ip:
            bind = host_port
            daemon_spec.port_ips = {str(port): daemon_spec.ip}
        else:
            bind = f'[::]:{port}' if v6 else f'0.0.0.0:{port}'

        daemon_spec.keyring = self.get_keyring_with_caps(
            self.get_auth_entity(daemon_spec.daemon_id), self.CAPS)
        # Per-daemon settings go into the daemon's own ceph.conf, which takes
        # precedence over the config database. The member id is the daemon id
        # so a restarted daemon takes its own place in the domain again.
        daemon_spec.ceph_conf = (
            f'[{daemon_spec.entity_name()}]\n'
            f'tso_domain = {spec.get_domain()}\n'
            f'tso_member_id = {daemon_spec.daemon_id}\n'
            f'tso_bind_addr = {bind}\n'
            f'tso_advertise_addr = {host_port}\n'
            f'tso_eligible = {str(spec.eligible).lower()}\n'
        )
        daemon_spec.final_config, daemon_spec.deps = self.generate_config(deploy_ctx)
        return daemon_spec

    @classmethod
    def _get_service_dependencies(
        cls,
        mgr: 'CephadmOrchestrator',
        spec: Optional[ServiceSpec] = None,
        daemon_type: Optional[str] = None,
    ) -> List[str]:
        if not isinstance(spec, TSOSpec):
            return []
        return [f'tso_domain:{spec.get_domain()}', f'tso_eligible:{spec.eligible}']

    def choose_next_action(
        self,
        scheduled_action: utils.Action,
        daemon_type: Optional[str],
        spec: Optional[ServiceSpec],
        curr_deps: List[str],
        last_deps: List[str],
        daemon: Optional[DaemonDescription] = None,
    ) -> utils.NextDaemonStep:
        step = super().choose_next_action(
            scheduled_action, daemon_type, spec, curr_deps, last_deps, daemon)
        if step.action == utils.Action.RECONFIG and curr_deps != last_deps:
            # ceph-tso reads its domain and eligibility only at startup
            return utils.NextDaemonStep(utils.Action.REDEPLOY)
        return step

    def _domain_of(self, daemon_id: str) -> Optional[str]:
        for dd in self.mgr.cache.get_daemons_by_type(self.TYPE):
            if dd.daemon_id == daemon_id:
                sd = self.mgr.spec_store.all_specs.get(dd.service_name())
                if isinstance(sd, TSOSpec):
                    return sd.get_domain()
                return None
        return None

    def _deployed_in_domain(self, domain: str) -> Set[str]:
        ids: Set[str] = set()
        for dd in self.mgr.cache.get_daemons_by_type(self.TYPE):
            sd = self.mgr.spec_store.all_specs.get(dd.service_name())
            if isinstance(sd, TSOSpec) and sd.get_domain() == domain and dd.daemon_id:
                ids.add(dd.daemon_id)
        return ids

    def _tso_status(self) -> Dict[str, Any]:
        ret, out, err = self.mgr.mon_command({'prefix': 'tso status', 'format': 'json'})
        if ret:
            raise OrchestratorError(f'tso status failed: {err}')
        return json.loads(out).get('domains', {})

    def ok_to_stop(
            self,
            daemon_ids: List[str],
            force: bool = False,
            known: Optional[List[str]] = None  # output argument
    ) -> HandleCommandResult:
        """A domain keeps serving as long as one other live, eligible member
        is registered: stopping the active then hands over to it. Stopping
        the last one ends timestamp allocation in the domain until a member
        is back; that is refused unless forced (an upgrade forces it; a
        single-daemon domain cannot be restarted any other way). If the domain
        has other daemons that are not (yet) registered, e.g. a standby that
        was just restarted, stopping is refused even when forced, so that the
        caller waits for the standby."""
        names = [f'{self.TYPE}.{d}' for d in daemon_ids]
        by_domain: Dict[str, List[str]] = {}
        for d in daemon_ids:
            domain = self._domain_of(d)
            if domain is None:
                continue  # unknown or unmanaged daemon: nothing to protect
            by_domain.setdefault(domain, []).append(d)
        if not by_domain:
            return HandleCommandResult(0, f'It is presumed safe to stop {names}', '')
        try:
            status = self._tso_status()
        except (OrchestratorError, ValueError) as e:
            msg = f'Cannot check TSO domain membership: {e}'
            if force:
                return HandleCommandResult(0, f'WARNING: {msg}', '')
            return HandleCommandResult(-errno.EBUSY, '', msg)

        notes: List[str] = []
        for domain, ids in sorted(by_domain.items()):
            stopping = set(ids)
            dstate = status.get(domain, {})
            others_live = sorted(
                m.get('member_id', '') for m in dstate.get('members', [])
                if m.get('member_id') not in stopping and m.get('eligible', True))
            if others_live:
                if dstate.get('active_id') in stopping:
                    notes.append(f'TSO domain {domain}: the active daemon '
                                 f'{dstate["active_id"]} hands over to a standby '
                                 f'({", ".join(others_live)})')
                continue
            others_deployed = self._deployed_in_domain(domain) - stopping
            if others_deployed:
                return HandleCommandResult(
                    -errno.EBUSY, '',
                    f'It is NOT safe to stop {names}: TSO domain {domain} has no '
                    f'other live eligible member; its other daemons '
                    f'({", ".join(sorted("tso." + d for d in others_deployed))}) '
                    f'are not registered with the monitors (yet)')
            alert = (f'ALERT: stopping {names} leaves TSO domain {domain} without '
                     f'any daemon; timestamp and sequence allocation in {domain} '
                     f'stops until one is back. Deploy at least 2 daemons per '
                     f'domain to avoid this.')
            if not force:
                return HandleCommandResult(-errno.EBUSY, '', alert)
            notes.append(alert)
        if notes:
            return HandleCommandResult(0, '\n'.join(notes), '')
        return HandleCommandResult(0, f'It is presumed safe to stop {names}', '')
