import json
import re
import logging
from typing import TYPE_CHECKING, Iterator, Optional, Dict, Any, List, Set, cast

from ceph.deployment.service_spec import PlacementSpec, ServiceSpec, HostPlacementSpec, RGWSpec, CertificateSource, NFSServiceSpec, TracingSpec
from cephadm.schedule import HostAssignment
from cephadm.utils import SpecialHostLabels
from cephadm.services.nfs import NFSService
from cephadm.services.service_registry import service_registry
import rados
from mgr_util import get_cert_issuer_info

from mgr_module import NFS_POOL_NAME
from orchestrator import OrchestratorError, DaemonDescription

if TYPE_CHECKING:
    from .module import CephadmOrchestrator

LAST_MIGRATION = 13

logger = logging.getLogger(__name__)


class Migrations:
    def __init__(self, mgr: "CephadmOrchestrator"):
        self.mgr = mgr

        # Why having a global counter, instead of spec versions?
        #
        # for the first migration:
        # The specs don't change in (this) migration. but the scheduler here.
        # Adding the version to the specs at this time just felt wrong to me.
        #
        # And the specs are only another part of cephadm which needs potential upgrades.
        # We have the cache, the inventory, the config store, the upgrade (imagine changing the
        # upgrade code, while an old upgrade is still in progress), naming of daemons,
        # fs-layout of the daemons, etc.
        self.set_sane_migration_current()

        v = mgr.get_store('nfs_migration_queue')
        self.nfs_migration_queue = json.loads(v) if v else []

        r = mgr.get_store('rgw_migration_queue')
        self.rgw_migration_queue = json.loads(r) if r else []

        # for some migrations, we don't need to do anything except for
        # incrementing migration_current.
        # let's try to shortcut things here.
        self.migrate(True)

    def set(self, val: int) -> None:
        self.mgr.set_module_option('migration_current', val)
        self.mgr.migration_current = val

    def set_sane_migration_current(self) -> None:
        # migration current should always be an integer
        # between 0 and LAST_MIGRATION (inclusive) in order to
        # actually carry out migration. If we find
        # it is None or too high of a value here we should
        # set it to some sane value
        mc: Optional[int] = self.mgr.migration_current
        if mc is None:
            logger.info('Found migration_current of "None". Setting to last migration.')
            self.set(LAST_MIGRATION)
            return

        if mc > LAST_MIGRATION:
            logger.error(f'Found migration_current of {mc} when max should be {LAST_MIGRATION}. Setting back to 0.')
            # something has gone wrong and caused migration_current
            # to be higher than it should be able to be. Best option
            # we have here is to just set it back to 0
            self.set(0)

    def is_migration_ongoing(self) -> bool:
        self.set_sane_migration_current()
        mc: Optional[int] = self.mgr.migration_current
        return mc is None or mc < LAST_MIGRATION

    def verify_no_migration(self) -> None:
        if self.is_migration_ongoing():
            # this is raised in module.serve()
            raise OrchestratorError(
                "cephadm migration still ongoing. Please wait, until the migration is complete.")

    def migrate(self, startup: bool = False) -> None:
        if self.mgr.migration_current == 0:
            logger.info('Running migration 0 -> 1')
            if self.migrate_0_1():
                self.set(1)

        if self.mgr.migration_current == 1:
            logger.info('Running migration 1 -> 2')
            if self.migrate_1_2():
                self.set(2)

        if self.mgr.migration_current == 2 and not startup:
            logger.info('Running migration 2 -> 3')
            if self.migrate_2_3():
                self.set(3)

        if self.mgr.migration_current == 3:
            logger.info('Running migration 3 -> 4')
            if self.migrate_3_4():
                self.set(4)

        if self.mgr.migration_current == 4:
            logger.info('Running migration 4 -> 5')
            if self.migrate_4_5():
                self.set(5)

        if self.mgr.migration_current == 5:
            logger.info('Running migration 5 -> 6')
            if self.migrate_5_6():
                self.set(6)

        if self.mgr.migration_current == 6:
            logger.info('Running migration 6 -> 7')
            if self.migrate_6_7():
                self.set(7)

        if self.mgr.migration_current == 7:
            logger.info('Running migration 7 -> 8')
            if self.migrate_7_8():
                self.set(8)

        if self.mgr.migration_current == 8 and not startup:
            logger.info('Running migration 8 -> 9')
            if self.migrate_8_9():
                self.set(9)

        if self.mgr.migration_current == 9:
            logger.info('Running migration 9 -> 10')
            if self.migrate_9_10():
                self.set(10)

        if self.mgr.migration_current == 10 and not startup:
            logger.info('Running migration 10 -> 11')
            if self.migrate_10_11():
                self.set(11)

        if self.mgr.migration_current == 11 and not startup:
            logger.info('Running migration 11 -> 12')
            if self.migrate_11_12():
                self.set(12)

        if self.mgr.migration_current == 12:
            logger.info('Running migration 12 -> 13')
            if self.migrate_12_13():
                self.set(13)

    def migrate_0_1(self) -> bool:
        """
        Migration 0 -> 1
        New scheduler that takes PlacementSpec as the bound and not as recommendation.
        I.e. the new scheduler won't suggest any new placements outside of the hosts
        specified by label etc.

        Which means, we have to make sure, we're not removing any daemons directly after
        upgrading to the new scheduler.

        There is a potential race here:
        1. user updates his spec to remove daemons
        2. mgr gets upgraded to new scheduler, before the old scheduler removed the daemon
        3. now, we're converting the spec to explicit placement, thus reverting (1.)
        I think this is ok.
        """

        def interesting_specs() -> Iterator[ServiceSpec]:
            for s in self.mgr.spec_store.all_specs.values():
                if s.unmanaged:
                    continue
                p = s.placement
                if p is None:
                    continue
                if p.count is None:
                    continue
                if not p.hosts and not p.host_pattern and not p.label:
                    continue
                yield s

        def convert_to_explicit(spec: ServiceSpec) -> None:
            existing_daemons = self.mgr.cache.get_daemons_by_service(spec.service_name())
            placements, to_add, to_remove = HostAssignment(
                spec=spec,
                hosts=self.mgr.inventory.all_specs(),
                unreachable_hosts=self.mgr.cache.get_unreachable_hosts(),
                draining_hosts=self.mgr.cache.get_draining_hosts(),
                daemons=existing_daemons,
            ).place()

            # We have to migrate, only if the new scheduler would remove daemons
            if len(placements) >= len(existing_daemons):
                return

            def to_hostname(d: DaemonDescription) -> HostPlacementSpec:
                if d.hostname in old_hosts:
                    return old_hosts[d.hostname]
                else:
                    assert d.hostname
                    return HostPlacementSpec(d.hostname, '', '')

            old_hosts = {h.hostname: h for h in spec.placement.hosts}
            new_hosts = [to_hostname(d) for d in existing_daemons]

            new_placement = PlacementSpec(
                hosts=new_hosts,
                count=spec.placement.count
            )

            new_spec = ServiceSpec.from_json(spec.to_json())
            new_spec.placement = new_placement

            logger.info(f"Migrating {spec.one_line_str()} to explicit placement")

            self.mgr.spec_store.save(new_spec)

        specs = list(interesting_specs())
        if not specs:
            return True  # nothing to do. shortcut

        if not self.mgr.cache.daemon_cache_filled():
            logger.info("Unable to migrate yet. Daemon Cache still incomplete.")
            return False

        for spec in specs:
            convert_to_explicit(spec)

        return True

    def migrate_1_2(self) -> bool:
        """
        After 15.2.4, we unified some service IDs: MONs, MGRs etc no longer have a service id.
        Which means, the service names changed:

        mon.foo -> mon
        mgr.foo -> mgr

        This fixes the data structure consistency
        """
        bad_specs = {}
        for name, spec in self.mgr.spec_store.all_specs.items():
            if name != spec.service_name():
                bad_specs[name] = (spec.service_name(), spec)

        for old, (new, old_spec) in bad_specs.items():
            if new not in self.mgr.spec_store.all_specs:
                spec = old_spec
            else:
                spec = self.mgr.spec_store.all_specs[new]
            spec.unmanaged = True
            self.mgr.spec_store.save(spec)
            self.mgr.spec_store.finally_rm(old)

        return True

    def migrate_2_3(self) -> bool:
        if self.nfs_migration_queue:
            from nfs.cluster import create_ganesha_pool

            create_ganesha_pool(self.mgr)
            for service_id, pool, ns in self.nfs_migration_queue:
                if pool != '.nfs':
                    self.migrate_nfs_spec(service_id, pool, ns)
            self.nfs_migration_queue = []
            self.mgr.log.info('Done migrating all NFS services')
        return True

    def migrate_nfs_spec(self, service_id: str, pool: str, ns: Optional[str]) -> None:
        renamed = False
        if service_id.startswith('ganesha-'):
            service_id = service_id[8:]
            renamed = True

        self.mgr.log.info(
            f'Migrating nfs.{service_id} from legacy pool {pool} namespace {ns}'
        )

        # read exports
        ioctx = self.mgr.rados.open_ioctx(pool)
        if ns is not None:
            ioctx.set_namespace(ns)
        object_iterator = ioctx.list_objects()
        exports = []
        while True:
            try:
                obj = object_iterator.__next__()
                if obj.key.startswith('export-'):
                    self.mgr.log.debug(f'reading {obj.key}')
                    exports.append(obj.read().decode())
            except StopIteration:
                break
        self.mgr.log.info(f'Found {len(exports)} exports for legacy nfs.{service_id}')

        # copy grace file
        if service_id != ns:
            try:
                grace = ioctx.read("grace")
                new_ioctx = self.mgr.rados.open_ioctx(NFS_POOL_NAME)
                new_ioctx.set_namespace(service_id)
                new_ioctx.write_full("grace", grace)
                self.mgr.log.info('Migrated nfs-ganesha grace file')
            except rados.ObjectNotFound:
                self.mgr.log.debug('failed to read old grace file; skipping')

        if renamed and f'nfs.ganesha-{service_id}' in self.mgr.spec_store:
            # rename from nfs.ganesha-* to nfs.*.  This will destroy old daemons and
            # deploy new ones.
            self.mgr.log.info(f'Replacing nfs.ganesha-{service_id} with nfs.{service_id}')
            spec = self.mgr.spec_store[f'nfs.ganesha-{service_id}'].spec
            self.mgr.spec_store.rm(f'nfs.ganesha-{service_id}')
            spec.service_id = service_id
            self.mgr.spec_store.save(spec, True)

            # We have to remove the old daemons here as well, otherwise we'll end up with a port conflict.
            daemons = [d.name()
                       for d in self.mgr.cache.get_daemons_by_service(f'nfs.ganesha-{service_id}')]
            self.mgr.log.info(f'Removing old nfs.ganesha-{service_id} daemons {daemons}')
            self.mgr.remove_daemons(daemons)
        else:
            # redeploy all ganesha daemons to ensures that the daemon
            # cephx are correct AND container configs are set up properly
            daemons = [d.name() for d in self.mgr.cache.get_daemons_by_service(f'nfs.{service_id}')]
            self.mgr.log.info(f'Removing old nfs.{service_id} daemons {daemons}')
            self.mgr.remove_daemons(daemons)

            # re-save service spec (without pool and namespace properties!)
            spec = self.mgr.spec_store[f'nfs.{service_id}'].spec
            self.mgr.spec_store.save(spec)

        # import exports
        for export in exports:
            ex = ''
            for line in export.splitlines():
                if (
                        line.startswith('        secret_access_key =')
                        or line.startswith('        user_id =')
                ):
                    continue
                ex += line + '\n'
            self.mgr.log.debug(f'importing export: {ex}')
            ret, out, err = self.mgr.mon_command({
                'prefix': 'nfs export apply',
                'cluster_id': service_id
            }, inbuf=ex)
            if ret:
                self.mgr.log.warning(f'Failed to migrate export ({ret}): {err}\nExport was:\n{ex}')
        self.mgr.log.info(f'Done migrating nfs.{service_id}')

    def migrate_3_4(self) -> bool:
        # We can't set any host with the _admin label, but we're
        # going to warn when calling `ceph orch host rm...`
        if 'client.admin' not in self.mgr.keys.keys:
            self.mgr._client_keyring_set(
                entity='client.admin',
                placement=f'label:{SpecialHostLabels.ADMIN}',
            )
        return True

    def migrate_4_5(self) -> bool:
        registry_url = self.mgr.get_module_option('registry_url')
        registry_username = self.mgr.get_module_option('registry_username')
        registry_password = self.mgr.get_module_option('registry_password')
        if registry_url and registry_username and registry_password:

            registry_credentials = {'url': registry_url,
                                    'username': registry_username, 'password': registry_password}
            self.mgr.set_store('registry_credentials', json.dumps(registry_credentials))

            self.mgr.set_module_option('registry_url', None)
            self.mgr.check_mon_command({
                'prefix': 'config rm',
                'who': 'mgr',
                'key': 'mgr/cephadm/registry_url',
            })
            self.mgr.set_module_option('registry_username', None)
            self.mgr.check_mon_command({
                'prefix': 'config rm',
                'who': 'mgr',
                'key': 'mgr/cephadm/registry_username',
            })
            self.mgr.set_module_option('registry_password', None)
            self.mgr.check_mon_command({
                'prefix': 'config rm',
                'who': 'mgr',
                'key': 'mgr/cephadm/registry_password',
            })

            self.mgr.log.info('Done migrating registry login info')
        return True

    def migrate_rgw_spec(self, spec: Dict[Any, Any]) -> Optional[RGWSpec]:
        """ Migrate an old rgw spec to the new format."""
        new_spec = spec.copy()
        field_content: List[str] = re.split(' +', new_spec['spec']['rgw_frontend_type'])
        valid_spec = False
        if 'beast' in field_content:
            new_spec['spec']['rgw_frontend_type'] = 'beast'
            field_content.remove('beast')
            valid_spec = True
        elif 'civetweb' in field_content:
            new_spec['spec']['rgw_frontend_type'] = 'civetweb'
            field_content.remove('civetweb')
            valid_spec = True
        else:
            # Error: Should not happen as that would be an invalid RGW spec. In that case
            # we keep the spec as it, mark it as unmanaged to avoid the daemons being deleted
            # and raise a health warning so the user can fix the issue manually later.
            self.mgr.log.error("Cannot migrate RGW spec, bad rgw_frontend_type value: {spec['spec']['rgw_frontend_type']}.")

        if valid_spec:
            new_spec['spec']['rgw_frontend_extra_args'] = []
            new_spec['spec']['rgw_frontend_extra_args'].extend(field_content)

        return RGWSpec.from_json(new_spec)

    def rgw_spec_needs_migration(self, spec: Dict[Any, Any]) -> bool:
        if 'spec' not in spec:
            # if users allowed cephadm to set up most of the
            # attributes, it's possible there is no "spec" section
            # inside the spec. In that case, no migration is needed
            return False
        return 'rgw_frontend_type' in spec['spec'] \
            and spec['spec']['rgw_frontend_type'] is not None \
            and spec['spec']['rgw_frontend_type'].strip() not in ['beast', 'civetweb']

    def migrate_5_6(self) -> bool:
        """
        Migration 5 -> 6

        Old RGW spec used to allow 'bad' values on the rgw_frontend_type field. For example
        the following value used to be valid:

          rgw_frontend_type: "beast endpoint=10.16.96.54:8043 tcp_nodelay=1"

        As of 17.2.6 release, these kind of entries are not valid anymore and a more strict check
        has been added to validate this field.

        This migration logic detects this 'bad' values and tries to transform them to the new
        valid format where rgw_frontend_type field can only be either 'beast' or 'civetweb'.
        Any extra arguments detected on rgw_frontend_type field will be parsed and passed in the
        new spec field rgw_frontend_extra_args.
        """
        logger.info(f'Starting rgw migration (queue length is {len(self.rgw_migration_queue)})')
        for s in self.rgw_migration_queue:
            spec = s['spec']
            if self.rgw_spec_needs_migration(spec):
                rgw_spec = self.migrate_rgw_spec(spec)
                if rgw_spec is not None:
                    logger.info(f"Migrating {spec} to new RGW with extra args format {rgw_spec}")
                    self.mgr.spec_store.save(rgw_spec)
            else:
                logger.info(f"No Migration is needed for rgw spec: {spec}")

        self.rgw_migration_queue = []
        return True

    def migrate_6_7(self) -> bool:
        # start by placing certs/keys from rgw, iscsi, and ingress specs into cert store
        for spec in self.mgr.spec_store.all_specs.values():
            if spec.service_type in ['rgw', 'ingress', 'iscsi']:
                logger.info(f'Migrating certs/keys for {spec.service_name()} spec to cert store')
                self.mgr.spec_store._save_certs_and_keys(spec)

        # Grafana certs are stored based on the host they are placed on
        grafana_cephadm_signed_certs = True
        for grafana_daemon in self.mgr.cache.get_daemons_by_type('grafana'):
            logger.info(f'Checking for cert/key for {grafana_daemon.name()}')
            hostname = grafana_daemon.hostname
            assert hostname is not None  # for mypy
            grafana_cert_path = f'{hostname}/grafana_crt'
            grafana_key_path = f'{hostname}/grafana_key'
            grafana_cert = self.mgr.get_store(grafana_cert_path)
            grafana_key = self.mgr.get_store(grafana_key_path)
            if grafana_cert:
                org, _ = get_cert_issuer_info(grafana_cert)
                if org != 'Ceph':
                    logger.info(f'Migrating {grafana_daemon.name()}/{hostname} cert/key to cert store (as custom-certs)')
                    grafana_cephadm_signed_certs = False
                    self.mgr.cert_mgr.save_cert('grafana_ssl_cert', grafana_cert, host=hostname, user_made=True, editable=True)
                    self.mgr.cert_mgr.save_key('grafana_ssl_key', grafana_key, host=hostname, user_made=True, editable=True)

        if not grafana_cephadm_signed_certs:
            # Update the spec to specify the right certificate source
            grafana_spec = self.mgr.spec_store['grafana'].spec
            grafana_spec.certificate_source = CertificateSource.REFERENCE.value
            self.mgr.spec_store.save(grafana_spec)

        # NOTE: prometheus, alertmanager, and node-exporter certs were not stored
        # and appeared to just be generated at daemon deploy time if secure_monitoring_stack
        # was set to true. Therefore we have nothing to migrate for those daemons
        return True

    def migrate_7_8(self) -> bool:
        """
        Replace Promtail with Alloy.

        - If mgr daemons are still being upgraded, return True WITHOUT bumping migration_current.
        - Mark Promtail service unmanaged so cephadm won't redeploy it.
        - Remove Promtail daemons to free ports.
        - Deploy Alloy with Promtail's placement.
        - Once Alloy is confirmed deployed, remove Promtail service spec.
        """
        try:
            target_digests = getattr(self.mgr.upgrade.upgrade_state, "target_digests", [])
            active_mgr_digests = self.mgr.get_active_mgr_digests()

            if target_digests:
                if not any(d in target_digests for d in active_mgr_digests):
                    logger.info(
                        "Promtail -> Alloy migration: mgr daemons still upgrading. "
                        "Marking as complete without bumping migration_current."
                    )
                    return False

            promtail_spec = self.mgr.spec_store.active_specs.get("promtail")
            if not promtail_spec:
                logger.info("Promtail -> Alloy migration: no Promtail \
                    service found, nothing to do.")
                return True

            if not promtail_spec.unmanaged:
                logger.info("Promtail -> Alloy migration: marking promtail unmanaged")
                self.mgr.spec_store.set_unmanaged("promtail", True)

            daemons = self.mgr.cache.get_daemons()
            promtail_daemons = [d for d in daemons if d.daemon_type == "promtail"]
            if promtail_daemons:
                promtail_names = [d.name() for d in promtail_daemons]
                logger.info(f"Promtail -> Alloy migration: removing daemons {promtail_names}")
                self.mgr.remove_daemons(promtail_names)

            daemons = self.mgr.cache.get_daemons()
            if any(d.daemon_type == "promtail" for d in daemons):
                logger.info(
                    "Promtail -> Alloy migration: promtail daemons still present, "
                    "skipping Alloy deployment until next run."
                )
                return False

            alloy_spec = ServiceSpec(
                service_type="alloy",
                service_id="alloy",
                placement=promtail_spec.placement
            )

            logger.info("Promtail -> Alloy migration: deploying Alloy service")
            self.mgr.apply_alloy(alloy_spec)

            logger.info("Promtail -> Alloy migration: removing promtail service spec")
            self.mgr.remove_service("promtail")

            logger.info("Promtail -> Alloy migration completed successfully.")
            return True

        except Exception as e:
            logger.error(f"Promtail -> Alloy migration failed: {e}")
            return False

    def migrate_8_9(self) -> bool:
        # For NFS, check if nfs cluster is using old types of node ids (service_name.0)
        # if yes, then store those daemons in mon store, to continue using old node ids for those daemons
        nfs_services = []
        service_specs = self.mgr.spec_store.get_specs_by_type('nfs')
        nfs_service = cast(NFSService, service_registry.get_service('nfs'))
        try:
            for service_name, spec in service_specs.items():
                # get grace tool dump
                out = nfs_service.run_grace_tool(cast(NFSServiceSpec, spec), 'dump')
                if service_name in out:
                    nfs_services.append(service_name)
                    logger.info(f'NFS service {nfs_service} needs to maintain old node ids after upgrade')
        except Exception as e:
            logger.exception(f'Got error while executing grace tool: {e}')
            self.mgr.set_health_warning('CEPHADM_MIGRATION_FAILURE',
                                        f'Cephadm migration failed: {e}',
                                        1, [str(e)])
            return False
        if nfs_services:
            self.mgr.set_store('nfs_services_with_old_nodeid', ','.join(nfs_services))
        self.mgr.remove_health_warning('CEPHADM_MIGRATION_FAILURE')
        return True

    def migrate_9_10(self) -> bool:
        """
        Migration 9 -> 10
        Normalize persisted service spec placement host patterns to lowercase.
        Specs stored by older versions may contain uppercase host_pattern values
        (e.g. 'MYHOST-[0-2]'). This patches the stored JSON directly rather
        than going through spec_store.save(), which would set _needs_configuration
        and emit a spurious 'service was created' event for every affected spec.
        The in-memory spec is already correct (HostPattern.__init__ lowercases
        fnmatch patterns on load).
        """
        from cephadm.inventory import SPEC_STORE_PREFIX
        for spec in self.mgr.spec_store.all_specs.values():
            if not spec.placement.host_pattern or not spec.placement.host_pattern.pattern:
                continue
            name = spec.service_name()
            store_key = SPEC_STORE_PREFIX + name
            raw = self.mgr.get_store(store_key)
            if not raw:
                continue
            stored_data = json.loads(raw)
            hp = stored_data.get('spec', {}).get('placement', {}).get('host_pattern')
            if isinstance(hp, str):
                stored_pattern = hp
            elif isinstance(hp, dict):
                if hp.get('pattern_type') == 'regex':
                    continue
                stored_pattern = hp.get('pattern', '')
            else:
                continue
            normalized = stored_pattern.lower()
            if stored_pattern == normalized:
                continue
            if isinstance(hp, str):
                stored_data['spec']['placement']['host_pattern'] = normalized
            else:
                stored_data['spec']['placement']['host_pattern']['pattern'] = normalized
            logger.info(
                f'Normalizing host_pattern for {name} '
                f'to lowercase: \'{stored_pattern}\' -> \'{normalized}\''
            )
            # Update only the persisted JSON; the in-memory ServiceSpec is
            # already normalized by HostPattern.__init__ during spec_store.load().
            # Using set_store() directly avoids triggering _needs_configuration
            # and a spurious 'service was created' event via SpecStore.save().
            self.mgr.set_store(store_key, json.dumps(stored_data, sort_keys=True))
        return True

    def migrate_10_11(self) -> bool:
        # For NFS, only services still using old per-daemon userid (nfs.<daemon_id>)
        # are recorded so they keep that userid after upgrade. Specs that already
        # use the shared service_name userid are skipped.
        def nfs_service_uses_old_userid(service_name: str, auth_out: str) -> bool:
            # Match the exact per-daemon auth entity for each known NFS daemon.
            # auth ls prints entities as [client.nfs.<daemon_id>].
            for dd in self.mgr.cache.get_daemons_by_service(service_name):
                if dd.daemon_id is None:
                    continue
                old_entity = f'client.nfs.{dd.daemon_id}'
                if re.search(rf'\[{re.escape(old_entity)}\]', auth_out):
                    return True
            return False

        nfs_services = []
        service_specs = self.mgr.spec_store.get_specs_by_type('nfs')
        if not service_specs:
            return True
        try:
            ret, out, err = self.mgr.mon_command({
                'prefix': 'auth ls',
            })
            if ret:
                raise OrchestratorError(f'auth ls failed: {err}')
            auth_out = out or ''
            for service_name, spec in service_specs.items():
                if nfs_service_uses_old_userid(service_name, auth_out):
                    nfs_services.append(service_name)
                    logger.info(
                        f'NFS service {service_name} needs to maintain old userid after upgrade'
                    )
        except Exception as e:
            logger.exception(f'Got error while detecting NFS old userid: {e}')
            self.mgr.set_health_warning('CEPHADM_MIGRATION_FAILURE',
                                        f'Cephadm migration failed: {e}',
                                        1, [str(e)])
            return False
        if nfs_services:
            self.mgr.set_store('nfs_services_with_old_userid', ','.join(nfs_services))
        self.mgr.remove_health_warning('CEPHADM_MIGRATION_FAILURE')
        return True

    def migrate_11_12(self) -> bool:
        """
        Migration 11 -> 12

        Jaeger tracing was refactored in update from jeager v1 to v2: the three separate
        daemon types (jaeger-agent, jaeger-collector, jaeger-query) were
        collapsed into a single 'jaeger' daemon type / service type.

        Detection uses raw KV store scans rather than active_specs /
        cache.get_daemons() because both of those filter out the old daemon
        types by the time this migration runs:

          * active_specs: ServiceSpec.from_json() throws for unknown
            service_type values, so the SpecStore.load() exception handler
            silently drops the entries and logs "unable to load spec for …".

          * cache.get_daemons(): _process_ls_output() skips daemon types that
            are not in KNOWN_DAEMON_TYPES (jaeger-agent/collector/query were
            removed from that list as part of the same refactor), so the host
            cache never contains entries for them after a host refresh.

        Reading the raw KV JSON directly avoids both filters.
        """
        from cephadm.inventory import HOST_CACHE_PREFIX, SPEC_STORE_PREFIX
        from cephadm.serve import CephadmServe
        from cephadm.ssh import RemoteExecutable, RemoteCommand

        old_daemon_types = {'jaeger-agent', 'jaeger-collector', 'jaeger-query'}

        # Scan raw spec KV store — ServiceSpec.from_json() throws for unknown
        # service_type values so active_specs never contains these entries.
        old_raw_specs: Dict[str, Any] = {}
        for k, v in self.mgr.get_store_prefix(SPEC_STORE_PREFIX).items():
            service_name = k[len(SPEC_STORE_PREFIX):]
            try:
                j = json.loads(v)
                if j.get('spec', {}).get('service_type', '') in old_daemon_types:
                    old_raw_specs[service_name] = j
            except Exception:
                pass

        if not old_raw_specs:
            # Nothing to migrate
            return True

        logger.info('Running migration 11 -> 12 (jaeger v1 -> v2)')
        logger.info(f'migrate_11_12: v1 specs in KV store: {sorted(old_raw_specs)}')

        # Carry the old settings (es_nodes, networks, config, unmanaged,
        # placement) over to the unified spec.  jaeger-tracing created all three
        # v1 specs with the same settings, so prefer the collector but accept any.
        old_spec: Dict[str, Any] = next((old_raw_specs[t]['spec']
                                         for t in ('jaeger-collector', 'jaeger-query', 'jaeger-agent')
                                         if t in old_raw_specs), {})
        # 'without_query' no longer exists; drop it so the old spec still loads.
        old_spec = {**old_spec, 'spec': {k: v for k, v in old_spec.get('spec', {}).items()
                                         if k != 'without_query'}}
        try:
            new_spec = TracingSpec.from_json({**old_spec, 'service_type': 'jaeger', 'service_name': 'jaeger'})
            # _apply validates the spec (e.g. an Elasticsearch backend is
            # available, either via es_nodes or an elasticsearch service).
            self.mgr._apply(new_spec)
        except Exception as e:
            self.mgr.set_health_warning('CEPHADM_MIGRATION_FAILURE',
                                        f'Cephadm migration failed: unable to apply migrated jaeger spec: {e}',
                                        1, [str(e)])
            return False

        # Stop old daemons on each host via systemctl.  cephadm rm-daemon
        # cannot be used because the new cephadm binary rejects the old
        # daemon-type prefixes (jaeger-agent, jaeger-collector, jaeger-query).
        serve = CephadmServe(self.mgr)
        systemctl = RemoteExecutable('systemctl')
        candidate_hosts: List[str] = sorted(set(self.mgr.inventory.keys()))
        failed_hosts: List[str] = []
        for host in candidate_hosts:
            try:
                with self.mgr.async_timeout_handler(host, 'cephadm ls'):
                    ls: List[Dict[str, Any]] = self.mgr.wait_async(
                        serve._run_cephadm_json(host, 'mon', 'ls', [], no_fsid=True)
                    )
            except Exception as e:
                logger.warning(f'migrate_11_12: cephadm ls failed on {host}: {e}')
                # A host that could not be refreshed (e.g. offline) keeps its
                # v1 daemons in the host cache; those cannot be stopped, so the
                # migration must be retried.  Any other host is skipped.
                cached = json.loads(self.mgr.get_store(HOST_CACHE_PREFIX + host) or '{}')
                if any(n.split('.')[0] in old_daemon_types for n in cached.get('daemons', {})):
                    failed_hosts.append(host)
                continue

            for d in ls:
                name = d.get('name', '')
                if name.split('.')[0] not in old_daemon_types:
                    continue
                if d.get('fsid') != self.mgr._cluster_fsid:
                    continue
                unit = d.get('systemd_unit') or f"ceph-{self.mgr._cluster_fsid}@{name}.service"
                logger.info(f'migrate_11_12: stopping {unit} on {host}')
                for action in ('stop', 'disable'):
                    cmd = RemoteCommand(systemctl, [action, unit])
                    try:
                        _, err, code = self.mgr.ssh.execute_command(host, cmd)
                        if code:
                            logger.info(f'migrate_11_12: systemctl {action} {unit} on {host} failed ({code}): {err}')
                            failed_hosts.append(host)
                    except Exception as e:
                        logger.info(f'migrate_11_12: systemctl {action} {unit} on {host} raised: {e}')
                        failed_hosts.append(host)

        if failed_hosts:
            failed = sorted(set(failed_hosts))
            msg = (f'Cephadm migration 11->12 (jaeger v1->v2): '
                   f'Failed to stop jaeger daemons on {failed}. ')
            logger.warning(f'migrate_11_12: {msg}')
            self.mgr.set_health_warning('CEPHADM_MIGRATION_FAILURE', msg, 1, failed)
            return False

        # Delete old service specs from the raw KV store.
        for service_name in old_raw_specs:
            self.mgr.set_store(SPEC_STORE_PREFIX + service_name, None)
        self.mgr.spec_store.load()

        # clear a failure reported by an earlier attempt of this migration
        self.mgr.remove_health_warning('CEPHADM_MIGRATION_FAILURE')
        return True

    def migrate_12_13(self) -> bool:
        """
        Carry user-provided Grafana certificates over from the Tentacle certmgr
        layout to the current one.

        Tentacle stored per-host Grafana certificates under 'grafana_cert' and
        'grafana_key'. They are now named 'grafana_ssl_cert' and 'grafana_ssl_key',
        and which certificate a service uses is selected by the spec's
        certificate_source. The old entries are no longer loaded by the
        TLSObjectStore, so without this migration a user-provided certificate is
        silently replaced by a cephadm-signed one after the upgrade.

        For every host with a legacy entry holding a user-provided certificate,
        the cert/key pair is copied to the new names as an editable, user-made
        pair. Certificates are migrated as long as they are valid, even when
        they are close to expiration: the user provided them, so they are kept
        and the regular certificate health checks report the remaining validity.
        Expired, unparsable or key-less certificates are not migrated. If every
        host running Grafana ends up with a user-provided pair, the Grafana spec
        is switched to certificate_source 'reference' so the daemons keep serving
        the user's certificate; otherwise a health warning explains what is left
        to do. Cephadm-generated certificates are left behind, as cephadm-signed
        ones will be generated for them.

        The legacy entries are removed from the mgr store once processed:
        nothing reads them on this release and TLSObjectStore.load() would
        otherwise discard them as unknown objects on every mgr start.
        """
        legacy_cert_name, legacy_key_name = 'grafana_cert', 'grafana_key'
        cert_name, key_name = 'grafana_ssl_cert', 'grafana_ssl_key'
        try:
            def load_legacy_entries(kind: str, name: str) -> Dict[str, Dict[str, Any]]:
                raw = self.mgr.get_store(f'cert_store.{kind}.{name}')
                if not raw:
                    return {}
                try:
                    entries = json.loads(raw)
                except json.JSONDecodeError as e:
                    logger.warning(f'Cannot parse legacy {kind} entry {name!r}: {e}')
                    return {}
                if not isinstance(entries, dict):
                    logger.warning(f'Unexpected format for legacy {kind} entry {name!r}, skipping')
                    return {}
                return {h: v for h, v in entries.items() if isinstance(v, dict)}

            def is_cephadm_generated(cert: str, user_made: bool) -> Optional[bool]:
                if user_made:
                    return False
                try:
                    org, cn = get_cert_issuer_info(cert)
                except Exception as e:
                    logger.warning(f'Cannot read the issuer of a legacy Grafana certificate: {e}')
                    return None
                # signed by the cephadm root CA (Tentacle and later)
                if cn and (cn == 'cephadm-root' or cn.startswith('cephadm-root-')):
                    return True
                # legacy cephadm self-signed certificates (Squid and earlier):
                # the monitoring stack used to issue them with
                # create_self_signed_cert('Ceph', <host fqdn>), so their issuer
                # is O=Ceph with the host FQDN as CN. Align with migrate_6_7,
                # which treats org == 'Ceph' as cephadm-generated.
                return org == 'Ceph'

            def drop_legacy_entries(kind: str, name: str, hosts: Set[str]) -> None:
                if not hosts:
                    return
                raw = self.mgr.get_store(f'cert_store.{kind}.{name}')
                if not raw:
                    return
                try:
                    entries = json.loads(raw)
                except json.JSONDecodeError:
                    return
                if not isinstance(entries, dict):
                    return
                remaining = {h: v for h, v in entries.items() if h not in hosts}
                if not remaining:
                    self.mgr.set_store(f'cert_store.{kind}.{name}', None)
                    logger.info(f'Removed legacy {kind} entry {name!r} from the mgr store')
                elif len(remaining) < len(entries):
                    self.mgr.set_store(f'cert_store.{kind}.{name}', json.dumps(remaining))
                    logger.info(f'Removed {len(entries) - len(remaining)} processed host(s) from '
                                f'legacy {kind} entry {name!r}')

            legacy_certs = load_legacy_entries('cert', legacy_cert_name)
            if not legacy_certs:
                return True
            legacy_keys = load_legacy_entries('key', legacy_key_name)

            grafana_specs = self.mgr.spec_store.get_specs_by_type('grafana')
            if not grafana_specs:
                logger.info('No Grafana service found, skipping Grafana certificates migration')
                return True

            hosts_with_user_certs = set()
            processed_hosts = set()
            for host, cert_entry in legacy_certs.items():
                cert = cert_entry.get('cert', '')
                if not cert:
                    logger.warning(f'Legacy Grafana certificate entry for host {host} is empty, not migrating it')
                    continue

                generated = is_cephadm_generated(cert, bool(cert_entry.get('user_made', False)))
                if generated is None:
                    # cannot classify it; leave the legacy entry in place
                    continue
                if generated:
                    # cephadm-signed ones will be (re)generated, nothing to carry over
                    processed_hosts.add(host)
                    continue

                key = legacy_keys.get(host, {}).get('key', '')
                if not key:
                    logger.warning(f'Legacy Grafana certificate for host {host} has no key, not migrating it')
                    continue

                if self.mgr.cert_mgr.cert_exists(cert_name, host=host):
                    # already provisioned under the new name (e.g. by the user)
                    logger.info(f'{cert_name} already present for host {host}, keeping it')
                    hosts_with_user_certs.add(host)
                    processed_hosts.add(host)
                    continue

                cert_info = self.mgr.cert_mgr.check_certificate_state(cert_name, host, cert, key)
                if not cert_info.is_valid:
                    logger.warning(f'Legacy Grafana certificate for host {host} is not valid, not migrating it: '
                                   f'{cert_info.get_status_description()}')
                    continue

                logger.info(f'Migrating user-provided Grafana certificate for host {host} to {cert_name}/{key_name}')
                self.mgr.cert_mgr.save_cert(cert_name, cert, host=host, user_made=True, editable=True)
                self.mgr.cert_mgr.save_key(key_name, key, host=host, user_made=True, editable=True)
                hosts_with_user_certs.add(host)
                processed_hosts.add(host)

            # Nothing on this release reads the legacy names anymore: drop the
            # entries that were processed so TLSObjectStore.load() stops
            # discarding them as unknown objects on every mgr start.
            drop_legacy_entries('cert', legacy_cert_name, processed_hosts)
            drop_legacy_entries('key', legacy_key_name, processed_hosts)

            if not hosts_with_user_certs:
                return True

            for service_name, spec in grafana_specs.items():
                if not spec.is_using_certificates_source(CertificateSource.CEPHADM_SIGNED):
                    continue
                grafana_hosts = {dd.hostname for dd in self.mgr.cache.get_daemons_by_service(service_name) if dd.hostname}
                if not grafana_hosts or not grafana_hosts.issubset(hosts_with_user_certs):
                    summary = (f'Not switching {service_name} to certificate_source '
                               f'{CertificateSource.REFERENCE.value!r}: user-provided certificates were '
                               f'found for {sorted(hosts_with_user_certs)} but {service_name} runs on '
                               f'{sorted(grafana_hosts)}.')
                    detail = [f'Provide a user-provided certificate for every Grafana host with '
                              f"'ceph orch certmgr cert-key set grafana --hostname <host> -i <pem-file>' "
                              f"and set certificate_source to '{CertificateSource.REFERENCE.value}' in the spec."]
                    logger.warning(summary)
                    self.mgr.set_health_warning('CEPHADM_MIGRATION_WARNING', summary, 1, detail)
                    continue
                logger.info(f'Setting certificate_source to {CertificateSource.REFERENCE.value!r} for {service_name}')
                spec.certificate_source = CertificateSource.REFERENCE.value
                self.mgr.spec_store.save(spec)

            return True
        except Exception as e:
            logger.exception(f'Grafana certificates migration 12 -> 13 failed: {e}')
            self.mgr.set_health_warning('CEPHADM_MIGRATION_FAILURE',
                                        f'Cephadm migration failed: {e}',
                                        1, [str(e)])
            return False


def queue_migrate_rgw_spec(mgr: "CephadmOrchestrator", spec_dict: Dict[Any, Any]) -> None:
    """
    As aprt of 17.2.6 a stricter RGW spec validation has been added so the field
    rgw_frontend_type cannot be used to pass rgw-frontends parameters.
    """
    service_id = spec_dict['spec']['service_id']
    queued = mgr.get_store('rgw_migration_queue') or '[]'
    ls = json.loads(queued)
    ls.append(spec_dict)
    mgr.set_store('rgw_migration_queue', json.dumps(ls))
    logger.info(f'Queued rgw.{service_id} for migration')


def queue_migrate_nfs_spec(mgr: "CephadmOrchestrator", spec_dict: Dict[Any, Any]) -> None:
    """
    After 16.2.5 we dropped the NFSServiceSpec pool and namespace properties.
    Queue up a migration to process later, once we are sure that RADOS is available
    and so on.
    """
    service_id = spec_dict['spec']['service_id']
    args = spec_dict['spec'].get('spec', {})
    pool = args.pop('pool', 'nfs-ganesha')
    ns = args.pop('namespace', service_id)
    queued = mgr.get_store('nfs_migration_queue') or '[]'
    ls = json.loads(queued)
    ls.append([service_id, pool, ns])
    mgr.set_store('nfs_migration_queue', json.dumps(ls))
    mgr.log.info(f'Queued nfs.{service_id} for migration')
