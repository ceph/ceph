import datetime
import enum
import hashlib
from copy import copy, deepcopy
import ipaddress
import itertools
import json
import logging
import math
import socket
import time
from threading import Lock
from typing import TYPE_CHECKING, Dict, List, Iterator, Optional, Any, Tuple, Set, Mapping, cast, \
    NamedTuple, Type, ValuesView, Union

import orchestrator
from ceph.deployment import inventory
from ceph.deployment.hostspec import normalize_hostname
from ceph.deployment.service_spec import (
    ServiceSpec,
    PlacementSpec,
    TunedProfileSpec,
    IngressSpec,
    RGWSpec,
    IscsiServiceSpec,
    NvmeofServiceSpec,
)
from ceph.utils import str_to_datetime, datetime_to_str, datetime_now
from orchestrator import OrchestratorError, HardwareNoReport, HostSpec, OrchestratorEvent, service_to_daemon_types, \
    NODE_PROXY_REPORT_KEYS
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec
from ceph.deployment.tls_utils import SSLConfigException, parse_tls_pem_bundle

from .utils import get_node_proxy_status_value, resolve_ip, SpecialHostLabels
from .migrations import queue_migrate_nfs_spec, queue_migrate_rgw_spec

if TYPE_CHECKING:
    from .module import CephadmOrchestrator


logger = logging.getLogger(__name__)

HOST_CACHE_PREFIX = "host."
SPEC_STORE_PREFIX = "spec."
AGENT_CACHE_PREFIX = 'agent.'
NODE_PROXY_CACHE_PREFIX = 'node_proxy'


def _timed_set_store(mgr: 'CephadmOrchestrator', key: str, value: Optional[str], category: str) -> None:
    """Persist a cache entry and attribute its latency to Phase-0 agent stats.

    Only the host/device/agent cache persistence call sites use this helper. This
    intentionally avoids wrapping mgr.set_store() globally, so unrelated cephadm
    store traffic cannot skew the agent metadata measurements.
    """
    stats = getattr(mgr, 'agent_metadata_stats', None)
    if not stats:
        mgr.set_store(key, value)
        return

    start = time.monotonic()
    error = False
    try:
        mgr.set_store(key, value)
    except Exception:
        error = True
        raise
    finally:
        stats.record_store(category, time.monotonic() - start, error=error)


def _record_store_skipped(mgr: 'CephadmOrchestrator', category: str) -> None:
    stats = getattr(mgr, 'agent_metadata_stats', None)
    if stats:
        stats.record_store_skipped(category)


class HostCacheStatus(enum.Enum):
    stray = 'stray'
    host = 'host'
    devices = 'devices'


class OrchSecretNotFound(OrchestratorError):
    def __init__(
        self,
        message: Optional[str] = '',
        consumer: Optional[str] = '',
        service_name: Optional[str] = '',
        hostname: Optional[str] = ''
    ):
        if not message:
            message = f'No secret found for consumer {consumer}'
            if service_name:
                message += f' with service name {service_name}'
            if hostname:
                message += f' with hostname {hostname}'
        super().__init__(message)
        self.consumer = consumer
        self.service_name = service_name
        self.hostname = hostname


class Inventory:
    """
    The inventory stores a HostSpec for all hosts persistently.
    """

    def __init__(self, mgr: 'CephadmOrchestrator'):
        self.mgr = mgr
        adjusted_addrs = False

        def is_valid_ip(ip: str) -> bool:
            try:
                ipaddress.ip_address(ip)
                return True
            except ValueError:
                return False

        # load inventory
        i = self.mgr.get_store('inventory')
        if i:
            raw_inventory = json.loads(i)
            # Normalize hostname keys to lowercase (RFC 952/1123:
            # hostnames are case-insensitive). This ensures upgraded
            # clusters with uppercase hostnames become consistent with
            # HostSpec normalization on first load.
            #
            # Group entries by normalized (lowercased) hostname so
            # that keys differing only by case map to the same slot.
            # Example:
            #   raw_inventory = {"HOST1": {...}, "host1": {...}, "node2": {...}}
            #   -> entries_by_host = {"host1": [("HOST1", {...}), ("host1", {...})],
            #                         "node2": [("node2", {...})]}
            #
            # Single-entry groups are stored directly; multi-entry
            # groups (case collisions) are merged deterministically.
            self._inventory: Dict[str, dict] = {}
            needs_save = False
            entries_by_host: Dict[str, List[Tuple[str, dict]]] = {}
            for k, v in raw_inventory.items():
                normalized_key = normalize_hostname(k)
                if normalized_key != k or v.get('hostname', '') != normalized_key:
                    needs_save = True
                v['hostname'] = normalized_key
                entries_by_host.setdefault(normalized_key, []).append((k, v))

            for normalized_key, entries in entries_by_host.items():
                if len(entries) == 1:
                    orig_key, host_info = entries[0]
                    self._inventory[normalized_key] = host_info
                else:
                    needs_save = True
                    original_keys = [e[0] for e in entries]
                    logger.warning(
                        f'Inventory: case-collision detected for hostname '
                        f'{normalized_key!r}: found keys {original_keys}. '
                        f'Merging labels and keeping richest record.'
                    )
                    merged = self._merge_inventory_entries(
                        normalized_key, entries)
                    self._inventory[normalized_key] = merged

            for k, v in self._inventory.items():
                # convert legacy non-IP addr?
                if is_valid_ip(str(v.get('addr'))):
                    continue
                if len(self._inventory) > 1:
                    if k == normalize_hostname(socket.gethostname()):
                        # Never try to resolve our own host!  This is
                        # fraught and can lead to either a loopback
                        # address (due to podman's futzing with
                        # /etc/hosts) or a private IP based on the CNI
                        # configuration.  Instead, wait until the mgr
                        # fails over to another host and let them resolve
                        # this host.
                        continue
                    ip = resolve_ip(cast(str, v.get('addr')))
                else:
                    # we only have 1 node in the cluster, so we can't
                    # rely on another host doing the lookup.  use the
                    # IP the mgr binds to.
                    ip = self.mgr.get_mgr_ip()
                if is_valid_ip(ip) and not ip.startswith('127.0.'):
                    self.mgr.log.info(
                        f"inventory: adjusted host {v['hostname']} addr '{v['addr']}' -> '{ip}'"
                    )
                    v['addr'] = ip
                    adjusted_addrs = True
            if adjusted_addrs or needs_save:
                self.save()
        else:
            self._inventory = dict()
        self._all_known_names: Dict[str, List[str]] = {}
        logger.debug('Loaded inventory %s' % self._inventory)

    @staticmethod
    def _merge_inventory_entries(
        normalized_key: str,
        entries: List[Tuple[str, dict]],
    ) -> dict:
        """Merge multiple inventory records that map to the same
        normalized hostname.

        Deterministic precedence (does not depend on dict iteration order):
          1. Sort entries by (most labels desc, original key asc) for a
             stable winner.
          2. Union all labels across every record.
          3. For scalar fields (addr, status), keep the winner's value
             but log a warning when a losing record has a different
             non-empty value so operators can audit the result.
          4. Fill any field present in a loser but absent in the winner.
        """
        entries = sorted(entries, key=lambda e: (-len(e[1].get('labels', [])), e[0]))
        winner_key, winner = entries[0]

        all_labels: Set[str] = set()
        for _orig_key, entry in entries:
            all_labels.update(entry.get('labels', []))

        for loser_key, loser in entries[1:]:
            for field in ('addr', 'status', 'location'):
                w_val = winner.get(field, '')
                l_val = loser.get(field, '')
                if l_val and w_val and l_val != w_val:
                    logger.warning(
                        f'Inventory merge for {normalized_key!r}: '
                        f'field {field!r} differs between '
                        f'{winner_key!r} ({w_val!r}) and '
                        f'{loser_key!r} ({l_val!r}); '
                        f'keeping value from {winner_key!r}'
                    )
                if l_val and not w_val:
                    winner[field] = l_val

        winner['labels'] = sorted(all_labels)
        winner['hostname'] = normalized_key
        return winner

    def keys(self) -> List[str]:
        return list(self._inventory.keys())

    def __contains__(self, host: str) -> bool:
        host = normalize_hostname(host)
        return host in self._inventory or host in itertools.chain.from_iterable(list(self._all_known_names.values()))

    def _get_stored_name(self, host: str) -> str:
        host = normalize_hostname(host)
        self.assert_host(host)
        if host in self._inventory:
            return host
        for stored_name, all_names in list(self._all_known_names.items()):
            if host in all_names:
                return stored_name
        return host

    def get_fqdn(self, hname: str) -> Optional[str]:
        hname = normalize_hostname(hname)
        if hname in self._inventory:
            if hname in self._all_known_names:
                all_names = self._all_known_names[hname]  # [hostname, shortname, fqdn]
                if all_names:
                    return all_names[2]
            return hname  # names info is not yet available!
        return None

    def update_known_hostnames(self, hostname: str, shortname: str, fqdn: str) -> None:
        hostname = normalize_hostname(hostname)
        shortname = normalize_hostname(shortname)
        fqdn = normalize_hostname(fqdn)
        for hname in [hostname, shortname, fqdn]:
            if hname in self._inventory:
                self._all_known_names[hname] = [hostname, shortname, fqdn]
                return
        logger.debug(f'got hostname set from gather-facts for unknown host: {[hostname, shortname, fqdn]}')

    def assert_host(self, host: str) -> None:
        if host not in self:
            raise OrchestratorError('host %s does not exist' % host)

    def add_host(self, spec: HostSpec) -> None:
        if spec.hostname in self:
            # addr
            if self.get_addr(spec.hostname) != spec.addr:
                self.set_addr(spec.hostname, spec.addr)
            # labels
            for label in spec.labels:
                self.add_label(spec.hostname, label)
        else:
            self._inventory[spec.hostname] = spec.to_json()
            self.save()

    def rm_host(self, host: str) -> None:
        host = self._get_stored_name(host)
        del self._inventory[host]
        self._all_known_names.pop(host, [])
        self.save()

    def set_addr(self, host: str, addr: str) -> None:
        host = self._get_stored_name(host)
        self._inventory[host]['addr'] = addr
        self.save()

    def add_label(self, host: str, label: str) -> None:
        host = self._get_stored_name(host)
        labels = label.split(',') if ',' in label else [label]
        if 'labels' not in self._inventory[host]:
            self._inventory[host]['labels'] = list()
        for label in labels:
            if label not in self._inventory[host]['labels']:
                self._inventory[host]['labels'].append(label)
        self.save()

    def rm_label(self, host: str, label: str) -> None:
        host = self._get_stored_name(host)

        if 'labels' not in self._inventory[host]:
            self._inventory[host]['labels'] = list()
        if label in self._inventory[host]['labels']:
            self._inventory[host]['labels'].remove(label)
        self.save()

    def has_label(self, host: str, label: str) -> bool:
        host = self._get_stored_name(host)
        return (
            host in self._inventory
            and label in self._inventory[host].get('labels', [])
        )

    def get_addr(self, host: str) -> str:
        host = self._get_stored_name(host)
        return self._inventory[host].get('addr', host)

    def spec_from_dict(self, info: dict) -> HostSpec:
        hostname = info['hostname']
        hostname = self._get_stored_name(hostname)
        return HostSpec(
            hostname,
            addr=info.get('addr', hostname),
            labels=info.get('labels', []),
            status='Offline' if hostname in self.mgr.offline_hosts else info.get('status', ''),
        )

    def all_specs(self) -> List[HostSpec]:
        return [self.spec_from_dict(v) for v in list(self._inventory.values())]

    def get_spec(self, host: str) -> Optional[HostSpec]:
        """
        Return the HostSpec of one host: the same spec all_specs() returns
        for it, without building one for every host. ``host`` must be the
        name the host is stored under; returns None for any other name.
        """
        info = self._inventory.get(host)
        if info is None:
            return None
        return self.spec_from_dict(info)

    def get_host_with_state(self, state: str = "") -> List[str]:
        """return a list of host names in a specific state"""
        return [h for h in list(self._inventory) if self._inventory[h].get("status", "").lower() == state]

    def save(self) -> None:
        self.mgr.set_store('inventory', json.dumps(self._inventory))


class SpecDescription(NamedTuple):
    spec: ServiceSpec
    rank_map: Optional[Dict[int, Dict[int, Optional[str]]]]
    created: datetime.datetime
    deleted: Optional[Tuple[datetime.datetime, bool]]


def spec_snapshot(spec: ServiceSpec) -> dict[str, Any]:
    """Return a detached, json-normalized copy of *spec*.

    Round-tripping through json makes the snapshot independent of the
    live spec object (including nested fields) and makes it directly
    comparable with a snapshot loaded back from the mon store. The copy
    of an rgw spec has update_endpoints as cephadm left it: it is reset
    to false once the endpoints were updated.
    """
    return cast(dict[str, Any], json.loads(json.dumps(spec.to_json())))


class SpecStore():
    def __init__(self, mgr):
        # type: (CephadmOrchestrator) -> None
        self.mgr = mgr
        self._specs = {}  # type: Dict[str, ServiceSpec]
        # service_name -> rank -> gen -> daemon_id
        self._rank_maps = {}    # type: Dict[str, Dict[int, Dict[int, Optional[str]]]]
        self.spec_created = {}  # type: Dict[str, datetime.datetime]
        self.spec_deleted = {}  # type: Dict[str, Tuple[datetime.datetime, bool]]
        self.spec_preview = {}  # type: Dict[str, ServiceSpec]
        self._needs_configuration: Dict[str, bool] = {}
        # service_name -> json snapshot of the last spec that was fully applied.
        # Kept as a detached json copy so later in-place mutations of the
        # live spec (e.g. set_unmanaged) can't alter the recorded state.
        self._last_working_specs: dict[str, dict[str, Any]] = {}
        # service_name -> {'spec': snapshot of a revision whose daemons failed
        # to start, 'daemons': {daemon name: time it failed to start}}
        self._start_failed_specs: dict[str, dict[str, Any]] = {}
        # service_name -> snapshot of the revision serve() is applying now, so
        # a daemon that fails to start marks that revision and not a newer one
        # applied during a long deploy
        self.applying: dict[str, dict[str, Any]] = {}

    @property
    def all_specs(self) -> Mapping[str, ServiceSpec]:
        """
        returns active and deleted specs. Returns read-only dict.
        """
        return self._specs

    def __contains__(self, name: str) -> bool:
        return name in self._specs

    def __getitem__(self, name: str) -> SpecDescription:
        if name not in self._specs:
            raise OrchestratorError(f'Service {name} not found.')
        return SpecDescription(self._specs[name],
                               self._rank_maps.get(name),
                               self.spec_created[name],
                               self.spec_deleted.get(name, None))

    def get_by_service_type(self, service_type: str) -> List[SpecDescription]:
        matching_specs: List[SpecDescription] = []
        for name, spec in list(self._specs.items()):
            if spec.service_type == service_type:
                matching_specs.append(
                    SpecDescription(
                        spec,
                        self._rank_maps.get(name),
                        self.spec_created[name],
                        self.spec_deleted.get(name, None)
                    )
                )
        return matching_specs

    @property
    def active_specs(self) -> Mapping[str, ServiceSpec]:
        return {k: v for k, v in list(self._specs.items()) if k not in self.spec_deleted}

    def load(self):
        # type: () -> None
        for k, v in self.mgr.get_store_prefix(SPEC_STORE_PREFIX).items():
            service_name = k[len(SPEC_STORE_PREFIX):]
            try:
                j = cast(Dict[str, dict], json.loads(v))
                if (
                        (self.mgr.migration_current or 0) < 3
                        and j['spec'].get('service_type') == 'nfs'
                ):
                    self.mgr.log.debug(f'found legacy nfs spec {j}')
                    queue_migrate_nfs_spec(self.mgr, j)

                if (
                        (self.mgr.migration_current or 0) < 6
                        and j['spec'].get('service_type') == 'rgw'
                ):
                    queue_migrate_rgw_spec(self.mgr, j)

                spec = ServiceSpec.from_json(j['spec'])
                created = str_to_datetime(cast(str, j['created']))
                self._specs[service_name] = spec
                self.spec_created[service_name] = created

                if 'last_working_spec' in j:
                    try:
                        # validate it, but keep the detached json snapshot.
                        # from_json() may modify nested dicts of its input
                        # in place (e.g. DriveGroupSpec), so pass a copy.
                        snapshot = j['last_working_spec']
                        ServiceSpec.from_json(deepcopy(snapshot))
                        self._last_working_specs[service_name] = snapshot
                    except Exception as e:
                        self.mgr.log.warning(
                            'unable to load last_working_spec for %s: %s' % (service_name, e)
                        )

                if 'start_failed_spec' in j:
                    try:
                        failed = j['start_failed_spec']
                        ServiceSpec.from_json(deepcopy(failed['spec']))
                        for t in failed['daemons'].values():
                            str_to_datetime(t)
                        self._start_failed_specs[service_name] = failed
                    except Exception as e:
                        self.mgr.log.warning(
                            'unable to load start_failed_spec for %s: %s' % (service_name, e)
                        )

                if 'deleted' in j:
                    deleted_ts = str_to_datetime(cast(str, j['deleted']))
                    force_delete_data = cast(
                        bool, j.get('force_delete_data', False)
                    )
                    self.spec_deleted[service_name] = (deleted_ts, force_delete_data)

                if 'needs_configuration' in j:
                    self._needs_configuration[service_name] = cast(bool, j['needs_configuration'])

                if 'rank_map' in j and isinstance(j['rank_map'], dict):
                    self._rank_maps[service_name] = {}
                    for rank_str, m in j['rank_map'].items():
                        try:
                            rank = int(rank_str)
                        except ValueError:
                            logger.exception(f"failed to parse rank in {j['rank_map']}")
                            continue
                        if isinstance(m, dict):
                            self._rank_maps[service_name][rank] = {}
                            for gen_str, name in m.items():
                                try:
                                    gen = int(gen_str)
                                except ValueError:
                                    logger.exception(f"failed to parse gen in {j['rank_map']}")
                                    continue
                                if isinstance(name, str) or m is None:
                                    self._rank_maps[service_name][rank][gen] = name

                self.mgr.log.debug('SpecStore: loaded spec for %s' % (
                    service_name))
            except Exception as e:
                self.mgr.log.warning('unable to load spec for %s: %s' % (
                    service_name, e))
                pass

    def save(
            self,
            spec: ServiceSpec,
            update_create: bool = True,
    ) -> None:
        name = spec.service_name()
        if spec.preview_only:
            self.spec_preview[name] = spec
            return None
        self._specs[name] = spec
        self._needs_configuration[name] = True

        if update_create:
            self.spec_created[name] = datetime_now()
        self._save(name)

    def save_rank_map(self,
                      name: str,
                      rank_map: Dict[int, Dict[int, Optional[str]]]) -> None:
        self._rank_maps[name] = rank_map
        self._save(name)

    def _save(self, name: str, emit_event: bool = True) -> None:
        data: Dict[str, Any] = {
            'spec': self._specs[name].to_json(),
        }
        if name in self.spec_created:
            data['created'] = datetime_to_str(self.spec_created[name])
        if name in self._rank_maps:
            data['rank_map'] = self._rank_maps[name]
        if name in self.spec_deleted:
            deleted_time, force_delete_data = self.spec_deleted[name]
            data['deleted'] = datetime_to_str(deleted_time)
            data['force_delete_data'] = force_delete_data
        if name in self._needs_configuration:
            data['needs_configuration'] = self._needs_configuration[name]
        if name in self._last_working_specs:
            data['last_working_spec'] = self._last_working_specs[name]
        if name in self._start_failed_specs:
            data['start_failed_spec'] = self._start_failed_specs[name]
        self.mgr.set_store(
            SPEC_STORE_PREFIX + name,
            json.dumps(data, sort_keys=True),
        )
        if emit_event:
            self.mgr.events.for_service(self._specs[name],
                                        OrchestratorEvent.INFO,
                                        'service was created')

    def _save_certs_and_keys(self, spec: ServiceSpec) -> None:
        if spec.service_type == 'rgw':
            rgw_spec = cast(RGWSpec, spec)
            if rgw_spec.rgw_frontend_ssl_certificate:
                rgw_cert: Union[str, List[str]] = rgw_spec.rgw_frontend_ssl_certificate
                if isinstance(rgw_cert, list):
                    cert_str = '\n'.join(rgw_cert)
                else:
                    cert_str = rgw_cert
                assert isinstance(cert_str, str)
                # parse_tls_pem_bundle is the canonical parser for any TLS PEM
                # bundle (plain cert, cert+key, or fullchain with intermediates)
                # — it preserves the full chain and validates key/cert match.
                # Explicitly typed Optional[str]: this name is reused further
                # down in this function (nvmeof branch) with Optional values,
                # and Python/mypy give a single type to a name across the
                # whole function body, not per if/elif block.
                cert: Optional[str]
                key: Optional[str]
                try:
                    cert, key = parse_tls_pem_bundle(cert_str)
                except SSLConfigException as exc:
                    cert, key = '', ''
                    # Never log cert_str — it may contain private key material.
                    logger.error(f'Cannot parse RGW certificate PEM: {exc}')
                if cert and key:
                    self.mgr.cert_mgr.save_cert(
                        'rgw_ssl_cert',
                        cert,
                        service_name=rgw_spec.service_name(),
                        user_made=True)
                    self.mgr.cert_mgr.save_key(
                        'rgw_ssl_key',
                        key,
                        service_name=rgw_spec.service_name(),
                        user_made=True)
                else:
                    # Never log cert_str — it may contain private key material.
                    logger.error('Cannot parse the rgw certificate: missing certificate or key.')
        elif spec.service_type == 'iscsi':
            iscsi_spec = cast(IscsiServiceSpec, spec)
            if iscsi_spec.ssl_cert:
                self.mgr.cert_mgr.save_cert(
                    'iscsi_ssl_cert',
                    iscsi_spec.ssl_cert,
                    service_name=iscsi_spec.service_name(),
                    user_made=True)
            if iscsi_spec.ssl_key:
                self.mgr.cert_mgr.save_key(
                    'iscsi_ssl_key',
                    iscsi_spec.ssl_key,
                    service_name=iscsi_spec.service_name(),
                    user_made=True)
        elif spec.service_type == 'ingress':
            ingress_spec = cast(IngressSpec, spec)
            if ingress_spec.ssl_cert:
                self.mgr.cert_mgr.save_cert(
                    'ingress_ssl_cert',
                    ingress_spec.ssl_cert,
                    service_name=ingress_spec.service_name(),
                    user_made=True)
            if ingress_spec.ssl_key:
                self.mgr.cert_mgr.save_key(
                    'ingress_ssl_key',
                    ingress_spec.ssl_key,
                    service_name=ingress_spec.service_name(),
                    user_made=True)
        elif spec.service_type == 'nvmeof':
            nvmeof_spec = cast(NvmeofServiceSpec, spec)
            for cert_attr in [
                'server_cert',
                'client_cert',
                'root_ca_cert'
            ]:
                cert = getattr(nvmeof_spec, cert_attr, None)
                if cert:
                    self.mgr.cert_mgr.save_cert(
                        f'nvmeof_{cert_attr}',
                        cert,
                        service_name=nvmeof_spec.service_name(),
                        user_made=True)
            for key_attr in [
                'server_key',
                'client_key',
                'encryption_key',
            ]:
                key = getattr(nvmeof_spec, key_attr, None)
                if key:
                    self.mgr.cert_mgr.save_key(
                        f'nvmeof_{key_attr}',
                        key,
                        service_name=nvmeof_spec.service_name(),
                        user_made=True)

    def rm(self, service_name: str, force_delete_data: bool = False) -> bool:
        if service_name not in self._specs:
            return False

        if self._specs[service_name].preview_only:
            self.finally_rm(service_name)
            return True

        self.spec_deleted[service_name] = (datetime_now(), force_delete_data)
        self.save(self._specs[service_name], update_create=False)
        return True

    def undelete(self, service_name: str) -> bool:
        """
        Cancel the pending removal of a service.

        After `rm()`, a spec stays in the store, marked deleted, until all its
        daemons are gone and `_purge_deleted_services()` drops it. While it is
        marked, `save()` keeps the mark: the spec is not reconciled and its
        daemons are removed as orphans. Callers that apply the service again
        must call this first.

        Returns True if a pending removal was cancelled.
        """
        if service_name not in self.spec_deleted:
            return False
        del self.spec_deleted[service_name]
        if service_name in self._specs:
            self._save(service_name)
        return True

    def finally_rm(self, service_name):
        # type: (str) -> bool
        found = service_name in self._specs
        if found:
            del self._specs[service_name]
            if service_name in self._rank_maps:
                del self._rank_maps[service_name]
            del self.spec_created[service_name]
            if service_name in self.spec_deleted:
                del self.spec_deleted[service_name]
            if service_name in self._needs_configuration:
                del self._needs_configuration[service_name]
            if service_name in self._last_working_specs:
                del self._last_working_specs[service_name]
            self._start_failed_specs.pop(service_name, None)
            self.mgr.set_store(SPEC_STORE_PREFIX + service_name, None)
        return found

    def _rm_certs_and_keys(self, spec: ServiceSpec) -> None:
        if spec.service_type == 'rgw':
            self.mgr.cert_mgr.rm_cert('rgw_frontend_ssl_cert', service_name=spec.service_name())
        if spec.service_type == 'iscsi':
            self.mgr.cert_mgr.rm_cert('iscsi_ssl_cert', service_name=spec.service_name())
            self.mgr.cert_mgr.rm_key('iscsi_ssl_key', service_name=spec.service_name())
        if spec.service_type == 'ingress':
            self.mgr.cert_mgr.rm_cert('ingress_ssl_cert', service_name=spec.service_name())
            self.mgr.cert_mgr.rm_key('ingress_ssl_key', service_name=spec.service_name())
        if spec.service_type == 'nvmeof':
            self.mgr.cert_mgr.rm_cert('nvmeof_server_cert', service_name=spec.service_name())
            self.mgr.cert_mgr.rm_cert('nvmeof_client_cert', service_name=spec.service_name())
            self.mgr.cert_mgr.rm_cert('nvmeof_root_ca_cert', service_name=spec.service_name())
            self.mgr.cert_mgr.rm_key('nvmeof_server_key', service_name=spec.service_name())
            self.mgr.cert_mgr.rm_key('nvmeof_client_key', service_name=spec.service_name())
            self.mgr.cert_mgr.rm_key('nvmeof_encryption_key', service_name=spec.service_name())

    def get_created(self, spec: ServiceSpec) -> Optional[datetime.datetime]:
        return self.spec_created.get(spec.service_name())

    def set_unmanaged(self, service_name: str, value: bool) -> str:
        if service_name not in self._specs:
            return f'No service of name {service_name} found. Check "ceph orch ls" for all known services'
        if self._specs[service_name].unmanaged == value:
            return f'Service {service_name}{" already " if value else " not "}marked unmanaged. No action taken.'
        self._specs[service_name].unmanaged = value
        self.save(self._specs[service_name])
        return f'Set unmanaged to {str(value)} for service {service_name}'

    def needs_configuration(self, name: str) -> bool:
        return self._needs_configuration.get(name, False)

    def mark_needs_configuration(self, name: str) -> None:
        if name in self._specs:
            self._needs_configuration[name] = True
            self._save(name)
        else:
            self.mgr.log.warning(f'Attempted to mark unknown service "{name}" as needing configuration')

    def get_last_working_spec(self, name: str) -> Optional[ServiceSpec]:
        """Return the last successfully applied spec for *name*, or None."""
        snapshot = self._last_working_specs.get(name)
        if snapshot is None:
            return None
        # from_json() may modify nested dicts of its input in place
        # (e.g. DriveGroupSpec replaces data_devices with DeviceSelection),
        # which would corrupt the stored snapshot. Always pass a copy.
        return ServiceSpec.from_json(deepcopy(snapshot))

    def mark_last_working_spec(self, name: str, snapshot: dict[str, Any]) -> None:
        """Record *snapshot* (see spec_snapshot()) as the last working spec of *name*.

        The caller passes the snapshot of the exact spec revision that was
        applied, so a spec submitted while that apply was in flight is never
        recorded by mistake. Only persisted when the snapshot changes, to
        avoid a mon store write per service on every serve loop pass.
        """
        if name not in self._specs or name in self.spec_deleted:
            self.mgr.log.debug(
                f'Not recording last working spec for unknown or deleted service "{name}"'
            )
            return
        failed = self._start_failed_specs.get(name)
        if snapshot == self._last_working_specs.get(name) or (failed and failed['spec'] == snapshot):
            return
        self._last_working_specs[name] = snapshot
        self._save(name, emit_event=False)
        self.mgr.log.info(f'SpecStore: recorded last working spec for {name}')

    def mark_start_failed(self, name: str, daemon_name: str) -> None:
        """*daemon_name* of the revision of *name* being applied failed to start.

        cephadm reports a failed "systemctl start" as a deployed daemon, so
        no error is raised. The revision is not recorded as the last working
        spec until each such daemon is running again or removed.
        """
        if name not in self._specs:
            return
        snapshot = self.applying.get(name) or spec_snapshot(self._specs[name])
        failed = self._start_failed_specs.get(name)
        if not failed or failed['spec'] != snapshot:
            failed = self._start_failed_specs[name] = {'spec': snapshot, 'daemons': {}}
        failed['daemons'][daemon_name] = datetime_to_str(datetime_now())
        self._save(name, emit_event=False)

    def start_failed_daemons(self, name: str) -> dict[str, datetime.datetime]:
        failed = self._start_failed_specs.get(name)
        return {d: str_to_datetime(t) for d, t in failed['daemons'].items()} if failed else {}

    def clear_start_failed(self, name: str, daemon_name: str) -> None:
        """*daemon_name* is running again or was removed."""
        failed = self._start_failed_specs.get(name)
        if not failed or daemon_name not in failed['daemons']:
            return
        del failed['daemons'][daemon_name]
        if not failed['daemons']:
            del self._start_failed_specs[name]
        if name in self._specs:
            self._save(name, emit_event=False)

    def mark_configured(self, name: str) -> None:
        if name in self._specs:
            self._needs_configuration[name] = False
            self._save(name)
        else:
            self.mgr.log.warning(f'Attempted to mark unknown service "{name}" as having been configured')

    def get_specs_by_type(self, service_type: str) -> Mapping[str, ServiceSpec]:
        return {
            service_name: spec
            for service_name, spec in list(self._specs.items())
            if service_type == spec.service_type
        }


class ClientKeyringSpec(object):
    """
    A client keyring file that we should maintain
    """

    def __init__(
            self,
            entity: str,
            placement: PlacementSpec,
            mode: Optional[int] = None,
            uid: Optional[int] = None,
            gid: Optional[int] = None,
            include_ceph_conf: bool = True,
    ) -> None:
        self.entity = entity
        self.placement = placement
        self.mode = mode or 0o600
        self.uid = uid or 0
        self.gid = gid or 0
        self.include_ceph_conf = include_ceph_conf

    def validate(self) -> None:
        pass

    def to_json(self) -> Dict[str, Any]:
        return {
            'entity': self.entity,
            'placement': self.placement.to_json(),
            'mode': self.mode,
            'uid': self.uid,
            'gid': self.gid,
            'include_ceph_conf': self.include_ceph_conf,
        }

    @property
    def path(self) -> str:
        return f'/etc/ceph/ceph.{self.entity}.keyring'

    @classmethod
    def from_json(cls: Type, data: dict) -> 'ClientKeyringSpec':
        c = data.copy()
        if 'placement' in c:
            c['placement'] = PlacementSpec.from_json(c['placement'])
        _cls = cls(**c)
        _cls.validate()
        return _cls


class ClientKeyringStore():
    """
    Track client keyring files that we are supposed to maintain
    """

    def __init__(self, mgr):
        # type: (CephadmOrchestrator) -> None
        self.mgr: CephadmOrchestrator = mgr
        self.mgr = mgr
        self.keys: Dict[str, ClientKeyringSpec] = {}

    def load(self) -> None:
        c = self.mgr.get_store('client_keyrings') or b'{}'
        j = json.loads(c)
        for e, d in j.items():
            self.keys[e] = ClientKeyringSpec.from_json(d)

    def save(self) -> None:
        data = {
            k: v.to_json() for k, v in self.keys.items()
        }
        self.mgr.set_store('client_keyrings', json.dumps(data))

    def update(self, ks: ClientKeyringSpec) -> None:
        self.keys[ks.entity] = ks
        self.save()

    def rm(self, entity: str) -> None:
        if entity in self.keys:
            del self.keys[entity]
            self.save()


class TunedProfileStore():
    """
    Store for out tuned profile information
    """

    def __init__(self, mgr: "CephadmOrchestrator") -> None:
        self.mgr: CephadmOrchestrator = mgr
        self.mgr = mgr
        self.profiles: Dict[str, TunedProfileSpec] = {}

    def __contains__(self, profile: str) -> bool:
        return profile in self.profiles

    def load(self) -> None:
        c = self.mgr.get_store('tuned_profiles') or b'{}'
        j = json.loads(c)
        for k, v in j.items():
            self.profiles[k] = TunedProfileSpec.from_json(v)
            self.profiles[k]._last_updated = datetime_to_str(datetime_now())

    def exists(self, profile_name: str) -> bool:
        return profile_name in self.profiles

    def save(self) -> None:
        profiles_json = {k: v.to_json() for k, v in self.profiles.items()}
        self.mgr.set_store('tuned_profiles', json.dumps(profiles_json))

    def add_setting(self, profile: str, setting: str, value: str) -> None:
        if profile in self.profiles:
            self.profiles[profile].settings[setting] = value
            self.profiles[profile]._last_updated = datetime_to_str(datetime_now())
            self.save()
        else:
            logger.error(
                f'Attempted to set setting "{setting}" for nonexistent os tuning profile "{profile}"')

    def add_settings(self, profile: str, settings: dict) -> None:
        self.process_settings(profile, settings, action='add')

    def rm_setting(self, profile: str, setting: str) -> None:
        if profile in self.profiles:
            if setting in self.profiles[profile].settings:
                self.profiles[profile].settings.pop(setting, '')
                self.profiles[profile]._last_updated = datetime_to_str(datetime_now())
                self.save()
            else:
                logger.error(
                    f'Attemped to remove nonexistent setting "{setting}" from os tuning profile "{profile}"')
        else:
            logger.error(
                f'Attempted to remove setting "{setting}" from nonexistent os tuning profile "{profile}"')

    def rm_settings(self, profile: str, settings: List[str]) -> None:
        self.process_settings(profile, settings, action='remove')

    def process_settings(self, profile: str, settings: Union[dict, list], action: str) -> None:
        """
        Process settings by either adding or removing them based on the action specified.
        """
        if profile not in self.profiles:
            logger.error(f'Attempted to {action} settings for nonexistent os tuning profile "{profile}"')
            return
        profile_settings = self.profiles[profile].settings
        if action == 'remove' and isinstance(settings, list):
            invalid_settings = [s for s in settings if '=' in s or s not in profile_settings]
            if invalid_settings:
                raise OrchestratorError(
                    f"Invalid settings: {', '.join(invalid_settings)}. "
                    "Ensure settings are specified without '=' and exist in the profile. Correct format: key1,key2"
                )
        if action == 'add' and isinstance(settings, dict):
            for setting, value in settings.items():
                self.profiles[profile].settings[setting] = value
        elif action == 'remove' and isinstance(settings, list):
            for setting in settings:
                self.profiles[profile].settings.pop(setting, '')
        else:
            logger.error(
                f'Invalid action "{action}" for settings modification for tuned profile '
                f'"{profile}". Valid actions are "add" and "remove"'
            )
            return
        self.profiles[profile]._last_updated = datetime_to_str(datetime_now())
        self.save()

    def add_profile(self, spec: TunedProfileSpec) -> None:
        spec._last_updated = datetime_to_str(datetime_now())
        self.profiles[spec.profile_name] = spec
        self.save()

    def rm_profile(self, profile: str) -> None:
        if profile in self.profiles:
            self.profiles.pop(profile, TunedProfileSpec(''))
        else:
            logger.error(f'Attempted to remove nonexistent os tuning profile "{profile}"')
        self.save()

    def last_updated(self, profile: str) -> Optional[datetime.datetime]:
        if profile not in self.profiles or not self.profiles[profile]._last_updated:
            return None
        return str_to_datetime(self.profiles[profile]._last_updated)

    def set_last_updated(self, profile: str, new_datetime: datetime.datetime) -> None:
        if profile in self.profiles:
            self.profiles[profile]._last_updated = datetime_to_str(new_datetime)

    def list_profiles(self) -> List[TunedProfileSpec]:
        return [p for p in self.profiles.values()]


class HostCache():
    """
    HostCache stores different things:

    1. `daemons`: Deployed daemons O(daemons)

    They're part of the configuration nowadays and need to be
    persistent. The name "daemon cache" is unfortunately a bit misleading.
    Like for example we really need to know where daemons are deployed on
    hosts that are offline.

    2. `devices`: ceph-volume inventory cache O(hosts)

    As soon as this is populated, it becomes more or less read-only.

    3. `networks`: network interfaces for each host. O(hosts)

    This is needed in order to deploy MONs. As this is mostly read-only.

    4. `last_client_files` O(hosts)

    Stores the last digest and owner/mode for files we've pushed to /etc/ceph
    (ceph.conf or client keyrings).

    5. `scheduled_daemon_actions`: O(daemons)

    Used to run daemon actions after deploying a daemon. We need to
    store it persistently, in order to stay consistent across
    MGR failovers.
    """

    def __init__(self, mgr):
        # type: (CephadmOrchestrator) -> None
        self.mgr: CephadmOrchestrator = mgr
        self.daemons = {}   # type: Dict[str, Dict[str, orchestrator.DaemonDescription]]
        self._tmp_daemons = {}  # type: Dict[str, Dict[str, orchestrator.DaemonDescription]]
        self.last_daemon_update = {}   # type: Dict[str, datetime.datetime]
        self.devices = {}              # type: Dict[str, List[inventory.Device]]
        self.facts = {}                # type: Dict[str, Dict[str, Any]]
        self.last_facts_update = {}    # type: Dict[str, datetime.datetime]
        # [hostname, shortname, fqdn] from gather-facts. Facts are not
        # persisted, so keep the names in the host record: get_fqdn() needs
        # them right after a mgr restart, before the first facts refresh.
        self.known_hostnames = {}      # type: Dict[str, List[str]]
        self.last_autotune = {}        # type: Dict[str, datetime.datetime]
        self.osdspec_previews = {}     # type: Dict[str, List[Dict[str, Any]]]
        self.osdspec_last_applied = {}  # type: Dict[str, Dict[str, datetime.datetime]]
        self.networks = {}             # type: Dict[str, Dict[str, Dict[str, List[str]]]]
        self.last_network_update = {}   # type: Dict[str, datetime.datetime]
        self.last_device_update = {}   # type: Dict[str, datetime.datetime]
        self.last_device_change = {}   # type: Dict[str, datetime.datetime]
        # host -> digest of the device list last written to the store
        self._persisted_devices_digest = {}  # type: Dict[str, str]
        self.last_tuned_profile_update = {}  # type: Dict[str, datetime.datetime]
        # names of the tuned profiles last reconciled on each host; used to
        # skip listing /etc/sysctl.d for stray profiles when nothing changed
        self.tuned_profile_names: Dict[str, List[str]] = {}
        self.daemon_refresh_queue = []  # type: List[str]
        self.device_refresh_queue = []  # type: List[str]
        self.network_refresh_queue = []  # type: List[str]
        self.osdspec_previews_refresh_queue = []  # type: List[str]

        # host -> daemon name -> dict
        self.daemon_config_deps = {}   # type: Dict[str, Dict[str, Dict[str,Any]]]
        self.last_host_check = {}      # type: Dict[str, datetime.datetime]
        self.loading_osdspec_preview = set()  # type: Set[str]
        self.last_client_files: Dict[str, Dict[str, Tuple[str, int, int, int]]] = {}
        self.registry_login_queue: Set[str] = set()

        self.scheduled_daemon_actions: Dict[str, Dict[str, str]] = {}
        self.scheduled_daemon_action_forces: Dict[str, Dict[str, bool]] = {}

        self.metadata_up_to_date = {}  # type: Dict[str, bool]

    def load(self):
        # type: () -> None
        for k, v in self.mgr.get_store_prefix(HOST_CACHE_PREFIX).items():
            host = k[len(HOST_CACHE_PREFIX):]
            if self._get_host_cache_entry_status(host) != HostCacheStatus.host:
                if self._get_host_cache_entry_status(host) == HostCacheStatus.devices:
                    continue
                self.mgr.log.warning('removing stray HostCache host record %s' % (
                    host))
                self.mgr.set_store(k, None)
            try:
                original_host = host
                host = normalize_hostname(host)
                j = json.loads(v)

                host_already_in_cache = host in self.daemons
                needs_save = False
                if original_host != host:
                    needs_save = True
                if host_already_in_cache:
                    needs_save = True
                    self.mgr.log.warning(
                        f'HostCache: case-collision detected for '
                        f'{host!r}: merging record from key '
                        f'{original_host!r} into existing entry'
                    )

                if 'last_device_update' in j:
                    self.last_device_update[host] = str_to_datetime(j['last_device_update'])
                if 'last_device_change' in j:
                    self.last_device_change[host] = str_to_datetime(j['last_device_change'])

                if not host_already_in_cache:
                    # First time seeing this host: initialize all structures.
                    if 'last_device_update' not in j:
                        self.device_refresh_queue.append(host)
                    # for services, we ignore the persisted last_*_update
                    # and always trigger a new scrape on mgr restart.
                    self.daemon_refresh_queue.append(host)
                    self.network_refresh_queue.append(host)
                    self.daemons[host] = {}
                    self.osdspec_previews[host] = j.get('osdspec_previews', {})
                    self.osdspec_last_applied[host] = {}
                    self.networks[host] = j.get('networks_and_interfaces', {})
                    self.daemon_config_deps[host] = {}
                    self.devices[host] = []
                else:
                    # Collision: merge into existing entry.
                    self.networks[host].update(
                        j.get('networks_and_interfaces', {}))

                for name, d in j.get('daemons', {}).items():
                    dd = orchestrator.DaemonDescription.from_json(d)
                    dd.hostname = host
                    self.daemons[host][name] = dd
                # still want to check old device location for upgrade scenarios
                for d in j.get('devices', []):
                    self.devices[host].append(inventory.Device.from_json(d))
                self.devices[host] += self.load_host_devices(original_host)
                self.last_client_files.setdefault(host, {}).update({
                    path: tuple(v) for path, v in j.get('last_client_files', {}).items()
                })
                for name, ts in j.get('osdspec_last_applied', {}).items():
                    self.osdspec_last_applied[host][name] = str_to_datetime(ts)

                for name, d in j.get('daemon_config_deps', {}).items():
                    # drop potential leftover daemon_config_deps entries
                    # assume if we didn't find a daemon entry, it's a leftover
                    if name not in self.daemons.get(host, {}):
                        continue
                    self.daemon_config_deps[host][name] = {
                        'deps': d.get('deps', []),
                        'last_config': str_to_datetime(d['last_config']),
                    }
                if 'last_host_check' in j:
                    self.last_host_check[host] = str_to_datetime(j['last_host_check'])
                if 'last_tuned_profile_update' in j:
                    self.last_tuned_profile_update[host] = str_to_datetime(
                        j['last_tuned_profile_update'])
                if 'tuned_profile_names' in j:
                    self.tuned_profile_names[host] = j['tuned_profile_names']
                self.registry_login_queue.add(host)
                self.scheduled_daemon_actions[host] = j.get('scheduled_daemon_actions', {})
                self.scheduled_daemon_action_forces[host] = j.get(
                    'scheduled_daemon_action_forces', {}
                )
                self.metadata_up_to_date[host] = j.get('metadata_up_to_date', False)
                hostnames = j.get('known_hostnames', [])
                if len(hostnames) == 3 and all(isinstance(n, str) for n in hostnames):
                    self.known_hostnames[host] = hostnames
                    self.mgr.inventory.update_known_hostnames(*hostnames)

                if needs_save:
                    self.save_host(host)
                    if original_host != host:
                        self.mgr.set_store(k, None)
                        for dk, _dv in self.mgr.get_store_prefix(
                                HOST_CACHE_PREFIX + original_host + '.devices.').items():
                            self.mgr.set_store(dk, None)

                self.mgr.log.debug(
                    'HostCache.load: host %s has %d daemons, '
                    '%d devices, %d networks' % (
                        host, len(self.daemons[host]), len(self.devices[host]),
                        len(self.networks[host])))
            except Exception as e:
                self.mgr.log.warning('unable to load cached state for %s: %s' % (
                    host, e))
                pass

    def _get_host_cache_entry_status(self, host: str) -> HostCacheStatus:
        # return whether a host cache entry in the config-key
        # store is for a host, a set of devices or is stray.
        # for a host, the entry name will match a hostname in our
        # inventory. For devices, it will be formatted
        # <hostname>.devices.<integer> where <hostname> is
        # in out inventory. If neither case applies, it is stray
        if host in self.mgr.inventory:
            return HostCacheStatus.host
        try:
            # try stripping off the ".devices.<integer>" and see if we get
            # a host name that matches our inventory
            actual_host = '.'.join(host.split('.')[:-2])
            return HostCacheStatus.devices if actual_host in self.mgr.inventory else HostCacheStatus.stray
        except Exception:
            return HostCacheStatus.stray

    def update_host_daemons(self, host, dm):
        # type: (str, Dict[str, orchestrator.DaemonDescription]) -> None
        host = normalize_hostname(host)
        self.daemons[host] = dm
        self._tmp_daemons.pop(host, {})
        self.last_daemon_update[host] = datetime_now()

    def append_tmp_daemon(self, host: str, dd: orchestrator.DaemonDescription) -> None:
        # for storing empty daemon descriptions representing daemons we have
        # just deployed but not yet had the chance to pick up in a daemon refresh
        # _tmp_daemons is cleared for a host upon receiving a real update of the
        # host's dameons
        host = normalize_hostname(host)
        if host not in self._tmp_daemons:
            self._tmp_daemons[host] = {}
        self._tmp_daemons[host][dd.name()] = dd

    def update_host_facts(self, host, facts):
        # type: (str, Dict[str, Dict[str, Any]]) -> bool
        """
        Returns True if the host's known names changed and the host record
        needs to be saved.
        """
        host = normalize_hostname(host)
        self.facts[host] = facts
        hostnames: List[str] = []
        for k in ['hostname', 'shortname', 'fqdn']:
            v = facts.get(k, '')
            hostnames.append(v if isinstance(v, str) else '')
        self.mgr.inventory.update_known_hostnames(hostnames[0], hostnames[1], hostnames[2])
        self.last_facts_update[host] = datetime_now()
        changed = self.known_hostnames.get(host) != hostnames
        self.known_hostnames[host] = hostnames
        return changed

    def get_host_fips_enabled(self, host: str) -> Optional[bool]:
        facts = self.get_facts(host)
        value = facts.get('fips_enabled')

        if isinstance(value, bool):
            return value

        return None

    def update_autotune(self, host: str) -> None:
        host = normalize_hostname(host)
        self.last_autotune[host] = datetime_now()

    def invalidate_autotune(self, host: str) -> None:
        host = normalize_hostname(host)
        if host in self.last_autotune:
            del self.last_autotune[host]

    def devices_changed(self, host: str, b: List[inventory.Device]) -> bool:
        host = normalize_hostname(host)
        old_devs = inventory.Devices(self.devices[host])
        new_devs = inventory.Devices(b)
        # relying on Devices class __eq__ function here
        if old_devs != new_devs:
            self.mgr.log.info("Detected new or changed devices on %s" % host)
            return True
        return False

    def update_host_devices(
            self,
            host: str,
            dls: List[inventory.Device],
    ) -> None:
        host = normalize_hostname(host)
        if (
                host not in self.devices
                or host not in self.last_device_change
                or self.devices_changed(host, dls)
        ):
            self.last_device_change[host] = datetime_now()
        self.last_device_update[host] = datetime_now()
        self.devices[host] = dls

    def update_host_networks(
            self,
            host: str,
            nets: Dict[str, Dict[str, List[str]]]
    ) -> None:
        host = normalize_hostname(host)
        self.networks[host] = nets
        self.last_network_update[host] = datetime_now()

    def get_interface_for_ip(self, host: str, ip: str) -> Optional[str]:
        """Return the network interface name that has the given IP on host, or None."""
        host = normalize_hostname(host)
        for _subnet, ifaces in self.networks.get(host, {}).items():
            for iface, ips in ifaces.items():
                if ip in ips:
                    return iface
        return None

    def update_daemon_config_deps(self, host: str, name: str, deps: List[str], stamp: datetime.datetime) -> None:
        host = normalize_hostname(host)
        self.daemon_config_deps[host][name] = {
            'deps': deps,
            'last_config': stamp,
        }

    def update_last_host_check(self, host):
        # type: (str) -> None
        host = normalize_hostname(host)
        self.last_host_check[host] = datetime_now()

    def update_osdspec_last_applied(self, host, service_name, ts):
        # type: (str, str, datetime.datetime) -> None
        host = normalize_hostname(host)
        self.osdspec_last_applied[host][service_name] = ts

    def update_client_file(self,
                           host: str,
                           path: str,
                           digest: str,
                           mode: int,
                           uid: int,
                           gid: int) -> None:
        host = normalize_hostname(host)
        if host not in self.last_client_files:
            self.last_client_files[host] = {}
        self.last_client_files[host][path] = (digest, mode, uid, gid)

    def removed_client_file(self, host: str, path: str) -> None:
        host = normalize_hostname(host)
        if (
            host in self.last_client_files
            and path in self.last_client_files[host]
        ):
            del self.last_client_files[host][path]

    def prime_empty_host(self, host):
        # type: (str) -> None
        """
        Install an empty entry for a host
        """
        host = normalize_hostname(host)
        self.daemons[host] = {}
        self.devices[host] = []
        self.networks[host] = {}
        self.osdspec_previews[host] = []
        self.osdspec_last_applied[host] = {}
        self.daemon_config_deps[host] = {}
        self.daemon_refresh_queue.append(host)
        self.device_refresh_queue.append(host)
        self.network_refresh_queue.append(host)
        self.osdspec_previews_refresh_queue.append(host)
        self.registry_login_queue.add(host)
        self.last_client_files[host] = {}

    def refresh_all_host_info(self, host):
        # type: (str) -> None
        host = normalize_hostname(host)
        self.last_host_check.pop(host, None)
        self.daemon_refresh_queue.append(host)
        self.registry_login_queue.add(host)
        self.device_refresh_queue.append(host)
        self.last_facts_update.pop(host, None)
        self.osdspec_previews_refresh_queue.append(host)
        self.last_autotune.pop(host, None)

    def invalidate_host_daemons(self, host):
        # type: (str) -> None
        host = normalize_hostname(host)
        self.daemon_refresh_queue.append(host)
        if host in self.last_daemon_update:
            del self.last_daemon_update[host]
        self.mgr.event.set()

    def invalidate_host_devices(self, host):
        # type: (str) -> None
        host = normalize_hostname(host)
        self.device_refresh_queue.append(host)
        if host in self.last_device_update:
            del self.last_device_update[host]
        self.mgr.event.set()

    def invalidate_host_networks(self, host):
        # type: (str) -> None
        host = normalize_hostname(host)
        self.network_refresh_queue.append(host)
        if host in self.last_network_update:
            del self.last_network_update[host]
        self.mgr.event.set()

    def distribute_new_registry_login_info(self) -> None:
        self.registry_login_queue = set(self.mgr.inventory.keys())

    def save_host(self, host: str) -> None:
        host = normalize_hostname(host)
        j: Dict[str, Any] = {
            'daemons': {},
            'devices': [],
            'osdspec_previews': [],
            'osdspec_last_applied': {},
            'daemon_config_deps': {},
        }
        if host in self.last_daemon_update:
            j['last_daemon_update'] = datetime_to_str(self.last_daemon_update[host])
        if host in self.last_device_update:
            j['last_device_update'] = datetime_to_str(self.last_device_update[host])
        if host in self.last_network_update:
            j['last_network_update'] = datetime_to_str(self.last_network_update[host])
        if host in self.last_device_change:
            j['last_device_change'] = datetime_to_str(self.last_device_change[host])
        if host in self.last_tuned_profile_update:
            j['last_tuned_profile_update'] = datetime_to_str(self.last_tuned_profile_update[host])
        if host in self.tuned_profile_names:
            j['tuned_profile_names'] = self.tuned_profile_names[host]
        if host in self.daemons:
            for name, dd in list(self.daemons[host].items()):
                j['daemons'][name] = dd.to_json()
        if host in self.networks:
            j['networks_and_interfaces'] = self.networks[host]
        if host in self.daemon_config_deps:
            for name, depi in list(self.daemon_config_deps[host].items()):
                j['daemon_config_deps'][name] = {
                    'deps': depi.get('deps', []),
                    'last_config': datetime_to_str(depi['last_config']),
                }
        if host in self.osdspec_previews and self.osdspec_previews[host]:
            j['osdspec_previews'] = self.osdspec_previews[host]
        if host in self.osdspec_last_applied:
            for name, ts in list(self.osdspec_last_applied[host].items()):
                j['osdspec_last_applied'][name] = datetime_to_str(ts)

        if host in self.last_host_check:
            j['last_host_check'] = datetime_to_str(self.last_host_check[host])

        if host in self.last_client_files:
            j['last_client_files'] = dict(self.last_client_files[host])
        if host in self.scheduled_daemon_actions:
            j['scheduled_daemon_actions'] = dict(self.scheduled_daemon_actions[host])
        if host in self.scheduled_daemon_action_forces:
            j['scheduled_daemon_action_forces'] = dict(
                self.scheduled_daemon_action_forces[host]
            )
        if host in self.metadata_up_to_date:
            j['metadata_up_to_date'] = self.metadata_up_to_date[host]
        if host in self.known_hostnames:
            j['known_hostnames'] = self.known_hostnames[host]
        if host in self.devices:
            self.save_host_devices(host)

        _timed_set_store(self.mgr, HOST_CACHE_PREFIX + host, json.dumps(j), 'host')

    @staticmethod
    def _devices_digest(devs: List[Dict[str, Any]], cache_size: Optional[int]) -> str:
        # 'created' is set to the time a report was parsed, so it changes on
        # every refresh even when the devices don't. Device.__eq__ ignores it
        # for the same reason. The entry size limit decides the sharding, so
        # it is part of the digest too.
        stable = [{k: v for k, v in d.items() if k != 'created'} for d in devs]
        payload = json.dumps([cache_size, stable], sort_keys=True, default=str)
        return hashlib.sha256(payload.encode('utf-8')).hexdigest()

    def save_host_devices(self, host: str) -> None:
        host = normalize_hostname(host)
        if host not in self.devices or not self.devices[host]:
            logger.debug(f'Host {host} has no devices to save')
            return

        devs: List[Dict[str, Any]] = []
        for d in self.devices[host]:
            devs.append(d.to_json())

        def byte_len(s: str) -> int:
            return len(s.encode('utf-8'))

        dev_cache_counter: int = 0
        cache_size: int = self.mgr.get_foreign_ceph_option('mon', 'mon_config_key_max_entry_size')

        # save_host() runs on every agent report and refresh, while the
        # device list rarely changes. Skip the write when the store already
        # holds the same devices.
        digest = self._devices_digest(devs, cache_size)
        if self._persisted_devices_digest.get(host) == digest:
            _record_store_skipped(self.mgr, 'devices')
            return

        if cache_size is not None and cache_size != 0 and byte_len(json.dumps(devs)) > cache_size - 1024:
            # no guarantee all device entries take up the same amount of space
            # splitting it up so there's one more entry than we need should be fairly
            # safe and save a lot of extra logic checking sizes
            cache_entries_needed = math.ceil(byte_len(json.dumps(devs)) / cache_size) + 1
            dev_sublist_size = math.ceil(len(devs) / cache_entries_needed)
            dev_lists: List[List[Dict[str, Any]]] = [devs[i:i + dev_sublist_size]
                                                     for i in range(0, len(devs), dev_sublist_size)]
            for dev_list in dev_lists:
                dev_dict: Dict[str, Any] = {'devices': dev_list}
                if dev_cache_counter == 0:
                    dev_dict.update({'entries': len(dev_lists)})
                _timed_set_store(
                    self.mgr,
                    HOST_CACHE_PREFIX + host + '.devices.' + str(dev_cache_counter),
                    json.dumps(dev_dict),
                    'devices',
                )
                dev_cache_counter += 1
        else:
            _timed_set_store(
                self.mgr,
                HOST_CACHE_PREFIX + host + '.devices.' + str(dev_cache_counter),
                json.dumps({'devices': devs, 'entries': 1}),
                'devices',
            )
        # only after every entry was written: a failed write retries next time
        self._persisted_devices_digest[host] = digest

    def load_host_devices(self, host: str) -> List[inventory.Device]:
        dev_cache_counter: int = 0
        devs: List[Dict[str, Any]] = []
        dev_entries: int = 0
        try:
            # number of entries for the host's devices should be in
            # the "entries" field of the first entry
            dev_entries = json.loads(self.mgr.get_store(
                HOST_CACHE_PREFIX + host + '.devices.0')).get('entries')
        except Exception:
            logger.debug(f'No device entries found for host {host}')
        for i in range(dev_entries):
            try:
                new_devs = json.loads(self.mgr.get_store(
                    HOST_CACHE_PREFIX + host + '.devices.' + str(i))).get('devices', [])
                if len(new_devs) > 0:
                    # verify list contains actual device objects by trying to load one from json
                    inventory.Device.from_json(new_devs[0])
                    # if we didn't throw an Exception on above line, we can add the devices
                    devs = devs + new_devs
                    dev_cache_counter += 1
            except Exception as e:
                logger.error(('Hit exception trying to load devices from '
                             + f'{HOST_CACHE_PREFIX + host + ".devices." + str(dev_cache_counter)} in key store: {e}'))
                return []
        return [inventory.Device.from_json(d) for d in devs]

    def rm_host(self, host):
        # type: (str) -> None
        host = normalize_hostname(host)
        if host in self.daemons:
            del self.daemons[host]
        if host in self.devices:
            del self.devices[host]
        if host in self.facts:
            del self.facts[host]
        if host in self.last_facts_update:
            del self.last_facts_update[host]
        if host in self.known_hostnames:
            del self.known_hostnames[host]
        if host in self.last_autotune:
            del self.last_autotune[host]
        if host in self.osdspec_previews:
            del self.osdspec_previews[host]
        if host in self.osdspec_last_applied:
            del self.osdspec_last_applied[host]
        if host in self.loading_osdspec_preview:
            self.loading_osdspec_preview.remove(host)
        if host in self.networks:
            del self.networks[host]
        if host in self.last_daemon_update:
            del self.last_daemon_update[host]
        if host in self.last_device_update:
            del self.last_device_update[host]
        if host in self.last_network_update:
            del self.last_network_update[host]
        if host in self.last_device_change:
            del self.last_device_change[host]
        self._persisted_devices_digest.pop(host, None)
        if host in self.last_tuned_profile_update:
            del self.last_tuned_profile_update[host]
        if host in self.tuned_profile_names:
            del self.tuned_profile_names[host]
        if host in self.daemon_config_deps:
            del self.daemon_config_deps[host]
        if host in self.scheduled_daemon_actions:
            del self.scheduled_daemon_actions[host]
        if host in self.scheduled_daemon_action_forces:
            del self.scheduled_daemon_action_forces[host]
        if host in self.last_client_files:
            del self.last_client_files[host]
        self.mgr.set_store(HOST_CACHE_PREFIX + host, None)

    def get_hosts(self):
        # type: () -> List[str]
        return list(self.daemons)

    def get_schedulable_hosts(self) -> List[HostSpec]:
        """
        Returns all usable hosts that went through _refresh_host_daemons().

        This mitigates a potential race, where new host was added *after*
        ``_refresh_host_daemons()`` was called, but *before*
        ``_apply_all_specs()`` was called. thus we end up with a hosts
        where daemons might be running, but we have not yet detected them.
        """
        return [h for h in self.mgr.inventory.all_specs() if self._is_schedulable(h)]

    def get_conf_keyring_available_hosts(self) -> List[HostSpec]:
        """
        Returns all hosts without the drain conf and keyrings
        label (SpecialHostLabels.DRAIN_CONF_KEYRING) that have
        had a refresh. That is equivalent to all hosts we
        consider eligible for deployment of conf and keyring files

        Any host without that label is considered fair game for
        a client keyring spec to match. However, we want to still
        wait for refresh here so that we know what keyrings we've
        already deployed here
        """
        return [
            h for h in self.mgr.inventory.all_specs()
            if (
                self.host_had_daemon_refresh(h.hostname)
                and SpecialHostLabels.DRAIN_CONF_KEYRING not in h.labels
            )
        ]

    def get_non_draining_hosts(self) -> List[HostSpec]:
        """
        Returns all hosts that do not have drain daemon label
        (SpecialHostLabels.DRAIN_DAEMONS).

        Useful for the agent who needs this specific list rather than the
        schedulable_hosts since the agent needs to be deployed on hosts with
        no daemon refresh
        """
        return [
            h for h in self.mgr.inventory.all_specs() if SpecialHostLabels.DRAIN_DAEMONS not in h.labels
        ]

    def get_draining_hosts(self) -> List[HostSpec]:
        """
        Returns all hosts that have the drain daemons label (SpecialHostLabels.DRAIN_DAEMONS)
        and therefore should have no daemons placed on them, but are potentially still reachable
        """
        return [h for h in self.mgr.inventory.all_specs() if self._is_draining(h)]

    def get_conf_keyring_draining_hosts(self) -> List[HostSpec]:
        """
        Returns all hosts that have drain conf and keyrings label (SpecialHostLabels.DRAIN_CONF_KEYRING)
        and therefore should have no config files or client keyring placed on them, but are
        potentially still reachable
        """
        return [
            h for h in self.mgr.inventory.all_specs() if SpecialHostLabels.DRAIN_CONF_KEYRING in h.labels
        ]

    def get_unreachable_hosts(self) -> List[HostSpec]:
        """
        Return all hosts that are offline or in maintenance mode.

        The idea is we should not touch the daemons on these hosts (since
        in theory the hosts are inaccessible so we CAN'T touch them) but
        we still want to count daemons that exist on these hosts toward the
        placement so daemons on these hosts aren't just moved elsewhere
        """
        return [h for h in self.mgr.inventory.all_specs() if self._is_unreachable(h)]

    def _is_schedulable(self, h: HostSpec) -> bool:
        return (
            self.host_had_daemon_refresh(h.hostname)
            and SpecialHostLabels.DRAIN_DAEMONS not in h.labels
        )

    def _is_draining(self, h: HostSpec) -> bool:
        return SpecialHostLabels.DRAIN_DAEMONS in h.labels

    def _is_unreachable(self, h: HostSpec) -> bool:
        return (
            h.status.lower() in ['maintenance', 'offline']
            or h.hostname in self.mgr.offline_hosts
        )

    def _host_spec(self, hostname: str) -> Optional[HostSpec]:
        # Look up one host instead of building the full host list: these
        # checks run once per host in the serve loop and per agent report.
        spec = self.mgr.inventory.get_spec(hostname)
        if spec is None or spec.hostname != hostname:
            return None
        return spec

    def is_host_unreachable(self, hostname: str) -> bool:
        # same result as: hostname in [h.hostname for h in self.get_unreachable_hosts()]
        spec = self._host_spec(hostname)
        return spec is not None and self._is_unreachable(spec)

    def is_host_schedulable(self, hostname: str) -> bool:
        # same result as: hostname in [h.hostname for h in self.get_schedulable_hosts()]
        spec = self._host_spec(hostname)
        return spec is not None and self._is_schedulable(spec)

    def is_host_draining(self, hostname: str) -> bool:
        # same result as: hostname in [h.hostname for h in self.get_draining_hosts()]
        spec = self._host_spec(hostname)
        return spec is not None and self._is_draining(spec)

    def get_facts(self, host: str) -> Dict[str, Any]:
        host = normalize_hostname(host)
        return self.facts.get(host, {})

    def _get_daemons(self) -> Iterator[orchestrator.DaemonDescription]:
        for dm in list(self.daemons.values()):
            yield from list(dm.values())

    def _get_tmp_daemons(self) -> Iterator[orchestrator.DaemonDescription]:
        for dm in list(self._tmp_daemons.values()):
            yield from list(dm.values())

    def get_daemons(self):
        # type: () -> List[orchestrator.DaemonDescription]
        return list(self._get_daemons())

    def get_error_daemons(self) -> List[orchestrator.DaemonDescription]:
        r = []
        for dd in self._get_daemons():
            if dd.status is not None and dd.status == orchestrator.DaemonDescriptionStatus.error:
                r.append(dd)
        return r

    def get_daemons_by_host(self, host: str) -> List[orchestrator.DaemonDescription]:
        host = normalize_hostname(host)
        return list(self.daemons.get(host, {}).values())

    def get_daemon(self, daemon_name: str, host: Optional[str] = None) -> orchestrator.DaemonDescription:
        assert not daemon_name.startswith('ha-rgw.')
        if host:
            host = normalize_hostname(host)
        dds = self.get_daemons_by_host(host) if host else self._get_daemons()
        for dd in dds:
            if dd.name() == daemon_name:
                return dd

        raise orchestrator.OrchestratorError(f'Unable to find {daemon_name} daemon(s)')

    def has_daemon(self, daemon_name: str, host: Optional[str] = None) -> bool:
        try:
            self.get_daemon(daemon_name, host)
        except orchestrator.OrchestratorError:
            return False
        return True

    def get_daemons_with_volatile_status(self) -> Iterator[Tuple[str, Dict[str, orchestrator.DaemonDescription]]]:
        def alter(host: str, dd_orig: orchestrator.DaemonDescription) -> orchestrator.DaemonDescription:
            dd = copy(dd_orig)
            if host in self.mgr.offline_hosts:
                dd.status = orchestrator.DaemonDescriptionStatus.error
                dd.status_desc = 'host is offline'
            elif self.mgr.inventory._inventory.get(host, {}).get("status", "").lower() == "maintenance":
                # We do not refresh daemons on hosts in maintenance mode, so stored daemon statuses
                # could be wrong. We must assume maintenance is working and daemons are stopped
                dd.status = orchestrator.DaemonDescriptionStatus.stopped
            dd.events = self.mgr.events.get_for_daemon(dd.name())
            return dd

        snapshot = {host: dict(dm) for host, dm in list(self.daemons.items())}
        for host, dm in snapshot.items():
            yield host, {name: alter(host, d) for name, d in dm.items()}

    def get_daemons_by_service(self, service_name):
        # type: (str) -> List[orchestrator.DaemonDescription]
        assert not service_name.startswith('keepalived.')
        assert not service_name.startswith('haproxy.')

        return list(dd for dd in self._get_daemons() if dd.service_name() == service_name)

    def get_related_service_daemons(self, service_spec: ServiceSpec) -> Optional[List[orchestrator.DaemonDescription]]:
        if service_spec.service_type == 'ingress':
            dds = list(dd for dd in self._get_daemons() if dd.service_name() == cast(IngressSpec, service_spec).backend_service)
            dds += list(dd for dd in self._get_tmp_daemons() if dd.service_name() == cast(IngressSpec, service_spec).backend_service)
            logger.debug(f'Found related daemons {dds} for service {service_spec.service_name()}')
            return dds
        else:
            for ingress_spec in [cast(IngressSpec, s) for s in self.mgr.spec_store.active_specs.values() if s.service_type == 'ingress']:
                if ingress_spec.backend_service == service_spec.service_name():
                    dds = list(dd for dd in self._get_daemons() if dd.service_name() == ingress_spec.service_name())
                    dds += list(dd for dd in self._get_tmp_daemons() if dd.service_name() == ingress_spec.service_name())
                    logger.debug(f'Found related daemons {dds} for service {service_spec.service_name()}')
                    return dds
        return None

    def get_daemons_by_type(self, service_type: str, host: str = '') -> List[orchestrator.DaemonDescription]:
        assert service_type not in ['keepalived', 'haproxy']
        if host:
            host = normalize_hostname(host)
        daemons = list(self.daemons[host].values()) if host else self._get_daemons()
        daemon_types = service_to_daemon_types(service_type)
        return [d for d in daemons if d.daemon_type in daemon_types]

    def get_daemons_by_daemon_type(self, daemon_type: str, host: str = '') -> List[orchestrator.DaemonDescription]:
        """Return all daemons whose ``daemon_type`` matches *daemon_type*.

        Unlike ``get_daemons_by_type()`` which accepts a *service* type
        and maps it through ``service_to_daemon_types()``, this method
        filters directly on ``DaemonDescription.daemon_type``.  This is
        safe for compound service daemon types like ``haproxy`` and
        ``keepalived`` which have no corresponding service-type key.
        """
        if host:
            host = normalize_hostname(host)
        daemons = list(self.daemons[host].values()) if host else self._get_daemons()
        return [d for d in daemons if d.daemon_type == daemon_type]

    def get_daemons_by_types(self, daemon_types: List[str]) -> List[str]:
        daemon_names = []
        for daemon_type in daemon_types:
            for dd in self.get_daemons_by_type(daemon_type):
                daemon_names.append(dd.name())
        return daemon_names

    def get_daemon_types(self, hostname: str) -> Set[str]:
        """Provide a list of the types of daemons on the host"""
        hostname = normalize_hostname(hostname)
        return cast(Set[str], {d.daemon_type for d in list(self.daemons[hostname].values())})

    def get_daemon_names(self):
        # type: () -> List[str]
        return [d.name() for d in self._get_daemons()]

    def get_daemon_last_config_deps(self, host: str, name: str) -> Tuple[Optional[List[str]], Optional[datetime.datetime]]:
        host = normalize_hostname(host)
        if host in self.daemon_config_deps:
            if name in self.daemon_config_deps[host]:
                return self.daemon_config_deps[host][name].get('deps', []), \
                    self.daemon_config_deps[host][name].get('last_config', None)
        return None, None

    def get_host_client_files(self, host: str) -> Dict[str, Tuple[str, int, int, int]]:
        host = normalize_hostname(host)
        return self.last_client_files.get(host, {})

    def host_needs_daemon_refresh(self, host):
        # type: (str) -> bool
        host = normalize_hostname(host)
        if host in self.mgr.offline_hosts:
            logger.debug(f'Host "{host}" marked as offline. Skipping daemon refresh')
            return False
        if host in self.daemon_refresh_queue:
            self.daemon_refresh_queue.remove(host)
            return True
        cutoff = datetime_now() - datetime.timedelta(
            seconds=self.mgr.daemon_cache_timeout)
        if host not in self.last_daemon_update or self.last_daemon_update[host] < cutoff:
            return True
        if not self.mgr.cache.host_metadata_up_to_date(host):
            return True
        return False

    def host_needs_facts_refresh(self, host):
        # type: (str) -> bool
        host = normalize_hostname(host)
        if host in self.mgr.offline_hosts:
            logger.debug(f'Host "{host}" marked as offline. Skipping gather facts refresh')
            return False
        cutoff = datetime_now() - datetime.timedelta(
            seconds=self.mgr.facts_cache_timeout)
        if host not in self.last_facts_update or self.last_facts_update[host] < cutoff:
            return True
        if not self.mgr.cache.host_metadata_up_to_date(host):
            return True
        return False

    def host_needs_autotune_memory(self, host):
        # type: (str) -> bool
        host = normalize_hostname(host)
        if host in self.mgr.offline_hosts:
            logger.debug(f'Host "{host}" marked as offline. Skipping autotune')
            return False
        cutoff = datetime_now() - datetime.timedelta(
            seconds=self.mgr.autotune_interval)
        if host not in self.last_autotune or self.last_autotune[host] < cutoff:
            return True
        return False

    def host_needs_tuned_profile_update(self, host: str, profile: str) -> bool:
        host = normalize_hostname(host)
        if host in self.mgr.offline_hosts:
            logger.debug(f'Host "{host}" marked as offline. Cannot apply tuned profile')
            return False
        if profile not in self.mgr.tuned_profiles:
            logger.debug(
                f'Cannot apply tuned profile {profile} on host {host}. Profile does not exist')
            return False
        if host not in self.last_tuned_profile_update:
            return True
        last_profile_update = self.mgr.tuned_profiles.last_updated(profile)
        if last_profile_update is None:
            self.mgr.tuned_profiles.set_last_updated(profile, datetime_now())
            return True
        if self.last_tuned_profile_update[host] < last_profile_update:
            return True
        return False

    def host_had_daemon_refresh(self, host: str) -> bool:
        """
        ... at least once.
        """
        host = normalize_hostname(host)
        if host in self.last_daemon_update:
            return True
        if host not in self.daemons:
            return False
        return bool(self.daemons[host])

    def host_needs_device_refresh(self, host):
        # type: (str) -> bool
        host = normalize_hostname(host)
        if host in self.mgr.offline_hosts:
            logger.debug(f'Host "{host}" marked as offline. Skipping device refresh')
            return False
        if host in self.device_refresh_queue:
            self.device_refresh_queue.remove(host)
            return True
        cutoff = datetime_now() - datetime.timedelta(
            seconds=self.mgr.device_cache_timeout)
        if host not in self.last_device_update or self.last_device_update[host] < cutoff:
            return True
        if not self.mgr.cache.host_metadata_up_to_date(host):
            return True
        return False

    def host_needs_network_refresh(self, host):
        # type: (str) -> bool
        host = normalize_hostname(host)
        if host in self.mgr.offline_hosts:
            logger.debug(f'Host "{host}" marked as offline. Skipping network refresh')
            return False
        if host in self.network_refresh_queue:
            self.network_refresh_queue.remove(host)
            return True
        cutoff = datetime_now() - datetime.timedelta(
            seconds=self.mgr.device_cache_timeout)
        if host not in self.last_network_update or self.last_network_update[host] < cutoff:
            return True
        if not self.mgr.cache.host_metadata_up_to_date(host):
            return True
        return False

    def host_needs_osdspec_preview_refresh(self, host: str) -> bool:
        host = normalize_hostname(host)
        if host in self.mgr.offline_hosts:
            logger.debug(f'Host "{host}" marked as offline. Skipping osdspec preview refresh')
            return False
        if host in self.osdspec_previews_refresh_queue:
            self.osdspec_previews_refresh_queue.remove(host)
            return True
        #  Since this is dependent on other factors (device and spec) this does not  need
        #  to be updated periodically.
        return False

    def host_needs_check(self, host):
        # type: (str) -> bool
        host = normalize_hostname(host)
        cutoff = datetime_now() - datetime.timedelta(
            seconds=self.mgr.host_check_interval)
        return host not in self.last_host_check or self.last_host_check[host] < cutoff

    def osdspec_needs_apply(self, host: str, spec: ServiceSpec) -> bool:
        host = normalize_hostname(host)
        if (
            host not in self.devices
            or host not in self.last_device_change
            or host not in self.last_device_update
            or host not in self.osdspec_last_applied
            or spec.service_name() not in self.osdspec_last_applied[host]
        ):
            return True
        created = self.mgr.spec_store.get_created(spec)
        if not created or created > self.osdspec_last_applied[host][spec.service_name()]:
            return True
        return self.osdspec_last_applied[host][spec.service_name()] < self.last_device_change[host]

    def host_needs_registry_login(self, host: str) -> bool:
        host = normalize_hostname(host)
        if host in self.mgr.offline_hosts:
            return False
        if host in self.registry_login_queue:
            self.registry_login_queue.remove(host)
            return True
        return False

    def host_metadata_up_to_date(self, host: str) -> bool:
        host = normalize_hostname(host)
        if host not in self.metadata_up_to_date or not self.metadata_up_to_date[host]:
            return False
        return True

    def all_host_metadata_up_to_date(self) -> bool:
        # this function is primarily for telling if it's safe to try and apply a service
        # spec. Since offline/maintenance hosts aren't considered in that process anyway
        # we don't want to return False if the host without up-to-date metadata is in one
        # of those two categories.
        # Build the set of unreachable hosts only once, and only if a host
        # is out of date: in steady state every host is up to date.
        unreachable: Optional[Set[str]] = None
        for h in self.get_hosts():
            if self.host_metadata_up_to_date(h):
                continue
            if unreachable is None:
                unreachable = {spec.hostname for spec in self.get_unreachable_hosts()}
            if h not in unreachable:
                return False
        return True

    def add_daemon(self, host, dd):
        # type: (str, orchestrator.DaemonDescription) -> None
        host = normalize_hostname(host)
        assert host in self.daemons
        self.daemons[host][dd.name()] = dd

    def rm_daemon(self, host: str, name: str) -> None:
        assert not name.startswith('ha-rgw.')
        host = normalize_hostname(host)
        if host in self.daemons:
            if name in self.daemons[host]:
                del self.daemons[host][name]
        if host in self.daemon_config_deps:
            if name in self.daemon_config_deps[host]:
                del self.daemon_config_deps[host][name]

    def daemon_cache_filled(self) -> bool:
        """
        i.e. we have checked the daemons for each hosts at least once.
        excluding offline hosts.

        We're not checking for `host_needs_daemon_refresh`, as this might never be
        False for all hosts.
        """
        return all((self.host_had_daemon_refresh(h) or h in self.mgr.offline_hosts)
                   for h in self.get_hosts())

    def schedule_daemon_action(self, host: str, daemon_name: str, action: str, force: bool = False) -> None:
        assert not daemon_name.startswith('ha-rgw.')
        host = normalize_hostname(host)
        priorities = {
            'start': 1,
            'restart': 2,
            'reconfig': 3,
            'redeploy': 4,
            'stop': 5,
            'rotate-key': 6,
        }
        existing_action = self.scheduled_daemon_actions.get(host, {}).get(daemon_name, None)
        existing_force = self.scheduled_daemon_action_forces.get(
            host, {}
        ).get(daemon_name, False)

        if existing_action and priorities[existing_action] > priorities[action]:
            logger.debug(
                f'skipping {action}ing {daemon_name}, cause {existing_action} already scheduled.')
            return

        if host not in self.scheduled_daemon_actions:
            self.scheduled_daemon_actions[host] = {}
        self.scheduled_daemon_actions[host][daemon_name] = action

        if force and action == 'redeploy':
            self.scheduled_daemon_action_forces.setdefault(host, {})[
                daemon_name
            ] = True
        elif not (
            action == 'redeploy'
            and existing_action == 'redeploy'
            and existing_force
        ):
            self.scheduled_daemon_action_forces.get(host, {}).pop(
                daemon_name, None
            )
            if (
                host in self.scheduled_daemon_action_forces
                and not self.scheduled_daemon_action_forces[host]
            ):
                del self.scheduled_daemon_action_forces[host]

    def rm_scheduled_daemon_action(self, host: str, daemon_name: str) -> bool:
        host = normalize_hostname(host)
        found = False
        if host in self.scheduled_daemon_actions:
            if daemon_name in self.scheduled_daemon_actions[host]:
                del self.scheduled_daemon_actions[host][daemon_name]
                found = True
            if not self.scheduled_daemon_actions[host]:
                del self.scheduled_daemon_actions[host]

        if host in self.scheduled_daemon_action_forces:
            self.scheduled_daemon_action_forces[host].pop(
                daemon_name, None
            )
            if not self.scheduled_daemon_action_forces[host]:
                del self.scheduled_daemon_action_forces[host]

        return found

    def get_scheduled_daemon_action(self, host: str, daemon: str) -> Optional[str]:
        assert not daemon.startswith('ha-rgw.')
        host = normalize_hostname(host)
        return self.scheduled_daemon_actions.get(host, {}).get(daemon)

    def get_scheduled_daemon_action_force(
        self,
        host: str,
        daemon: str,
    ) -> bool:
        assert not daemon.startswith('ha-rgw.')
        host = normalize_hostname(host)
        return self.scheduled_daemon_action_forces.get(
            host, {}
        ).get(daemon, False)

    def get_host_network_ips(self, host: str) -> List[str]:
        host = normalize_hostname(host)
        return [
            ip
            for net_details in self.networks.get(host, {}).values()
            for ips in net_details.values()
            for ip in ips
        ]


class NodeProxyCache:
    def __init__(self, mgr: 'CephadmOrchestrator') -> None:
        self.mgr = mgr
        self.data: Dict[str, Any] = {}
        self.oob: Dict[str, Any] = {}
        self.keyrings: Dict[str, str] = {}
        # guards oob and keyrings: both are rewritten into the mon store as a
        # whole, so a read-modify-write of either must not interleave with
        # another one or with load() rebinding them. update_keyring() runs
        # from node-proxy prepare_create(), which can run in parallel, and
        # load() runs on every serve loop iteration.
        self._lock = Lock()

    @staticmethod
    def _host_firmware(host_data: Dict[str, Any]) -> Any:
        if 'firmware' in host_data:
            return host_data['firmware']
        return host_data.get('firmwares', {})

    def load(self) -> None:
        # the whole reload is under the lock: it both reads the stored oob and
        # keyrings and rebinds the attributes holding them, so an
        # update_keyring() or update_oob() interleaved with it would either be
        # dropped on the floor (its entry written into a dict that is about to
        # be replaced) or lost from the mon store (the whole dict serialized
        # from a binding that no longer has the entry). save() is called from
        # here and must not take the lock.
        with self._lock:
            _oob = self.mgr.get_store(f'{NODE_PROXY_CACHE_PREFIX}/oob', '{}')
            raw_oob = json.loads(_oob)
            self.oob = {normalize_hostname(h): v for h, v in raw_oob.items()}

            _keyrings = self.mgr.get_store(f'{NODE_PROXY_CACHE_PREFIX}/keyrings', '{}')
            raw_keyrings = json.loads(_keyrings)
            self.keyrings = {normalize_hostname(h): v for h, v in raw_keyrings.items()}

            for k, v in self.mgr.get_store_prefix(f'{NODE_PROXY_CACHE_PREFIX}/data').items():
                original_host = k.split('/')[-1:][0]
                host = normalize_hostname(original_host)

                if host not in self.mgr.inventory:
                    self.mgr.set_store(f'{NODE_PROXY_CACHE_PREFIX}/data/{original_host}', None)
                    try:
                        self.oob.pop(host, None)
                        self.data.pop(host, None)
                        self.keyrings.pop(host, None)
                    except KeyError:
                        pass
                    continue

                self.data[host] = json.loads(v)
                if original_host != host:
                    self.save(host=host, data=self.data[host])
                    self.mgr.set_store(
                        f'{NODE_PROXY_CACHE_PREFIX}/data/{original_host}', None)

    def save(self,
             host: str = '',
             data: Optional[Dict[str, Any]] = None) -> None:
        if data is None:
            data = {}
        host = normalize_hostname(host)
        self.data[host] = data
        self.mgr.set_store(f'{NODE_PROXY_CACHE_PREFIX}/data/{host}', json.dumps(data))

    def update_oob(self, host: str, host_oob_info: Dict[str, str]) -> None:
        # the whole oob dict is rewritten into the mon store, so concurrent
        # updates and load() must not interleave
        with self._lock:
            self.oob[host] = host_oob_info
            self.mgr.set_store(f'{NODE_PROXY_CACHE_PREFIX}/oob', json.dumps(self.oob))

    def update_keyring(self, host: str, key: str) -> None:
        # the whole keyrings dict is rewritten into the mon store, so
        # concurrent updates and load() must not interleave
        with self._lock:
            self.keyrings[host] = key
            self.mgr.set_store(f'{NODE_PROXY_CACHE_PREFIX}/keyrings', json.dumps(self.keyrings))

    def _get_health_value(self, status: Any) -> str:
        return get_node_proxy_status_value(status, 'health', lower=True)

    def _has_health_value(self, statuses: ValuesView, health_value: str) -> bool:
        return any([self._get_health_value(status) == health_value for status in statuses])

    def _is_error_status(self, statuses: ValuesView) -> bool:
        return self._has_health_value(statuses, 'error')

    def _is_unknown_status(self, statuses: ValuesView) -> bool:
        return self._has_health_value(statuses, 'unknown') and not self._is_error_status(statuses)

    def _resolve_hosts(self, **kw: Any) -> List[str]:
        hostname = kw.get('hostname')
        if hostname is None:
            return list(self.data.keys())
        if hostname not in self.data:
            raise HardwareNoReport(
                f"Host '{hostname}' has no node-proxy data (unknown host or node-proxy not running)."
            )
        return [hostname]

    def list_hosts(self) -> List[str]:
        # Returns hosts with a complete node-proxy report; no blobs loaded.
        return sorted(host for host, report in self.data.items()
                      if all(key in report for key in NODE_PROXY_REPORT_KEYS))

    def fullreport(self, **kw: Any) -> Dict[str, Any]:
        """
        Retrieves the full report for the specified hostname.

        If a hostname is provided in the keyword arguments, it retrieves the full report
        data for that specific host. If no hostname is provided, it fetches the full
        report data for all hosts available.

        :param kw: Keyword arguments including 'hostname'.
        :type kw: dict

        :return: The full report data for the specified hostname(s).
        :rtype: dict
        """
        hosts = self._resolve_hosts(**kw)
        return {host: self.data[host] for host in hosts}

    def summary(self, **kw: Any) -> Dict[str, Any]:
        """
        Summarizes the health status of components for specified hosts or all hosts.

        Generates a summary of the health status of components for given hosts. If
        no hostname is provided, it generates the health status summary for all hosts.
        It inspects the status of each component and categorizes it as 'ok' or 'error'
        based on the health status of its members.

        :param kw: Keyword arguments including 'hostname'.
        :type kw: dict

        :return: A dictionary containing the health status summary for each specified
                host or all hosts and their components.
        :rtype: Dict[str, Dict[str, str]]
        """
        hosts = self._resolve_hosts(**kw)
        _result: Dict[str, Any] = {}

        for host in hosts:
            _result[host] = {}
            _result[host]['status'] = {}
            state: str = ''
            data = self.data[host]
            for component, details in data['status'].items():
                _sys_id_res: List[str] = []
                for element in details.values():
                    values = element.values()
                    if self._is_error_status(values):
                        state = 'error'
                    elif self._is_unknown_status(values) or not values:
                        state = 'unknown'
                    else:
                        state = 'ok'
                    _sys_id_res.append(state)
                if any([s == 'unknown' for s in _sys_id_res]):
                    state = 'unknown'
                elif any([s == 'error' for s in _sys_id_res]):
                    state = 'error'
                else:
                    state = 'ok'
                _result[host]['status'][component] = state
            _result[host]['sn'] = data['sn']
            _result[host]['host'] = data['host']
            _result[host]['status']['firmware'] = self._host_firmware(data)
        return _result

    def common(self, endpoint: str, **kw: Any) -> Dict[str, Any]:
        """
        Retrieves specific endpoint information for a specific hostname or all hosts.

        Retrieves information from the specified 'endpoint' for all available hosts.
        If 'hostname' is provided, retrieves the specified 'endpoint' information for that host.

        :param endpoint: The endpoint for which information is retrieved.
        :type endpoint: str
        :param kw: Keyword arguments, including 'hostname' if specified.
        :type kw: dict

        :return: Endpoint information for the specified host(s).
        :rtype: Union[Dict[str, Any], Any]
        """
        hosts = self._resolve_hosts(**kw)
        _result = {}

        for host in hosts:
            status = self.data[host].get('status', {})
            _result[host] = status.get(endpoint, {})
        return _result

    def firmware(self, **kw: Any) -> Dict[str, Any]:
        """
        Retrieves firmware information for a specific hostname or all hosts.

        If a 'hostname' is provided in the keyword arguments, retrieves firmware
        information for that specific host. Otherwise, retrieves firmware
        information for all available hosts.

        :param kw: Keyword arguments, including 'hostname' if specified.
        :type kw: dict

        :return: A dictionary containing firmware information for each host.
        :rtype: Dict[str, Any]
        """
        hosts = self._resolve_hosts(**kw)
        return {host: self._host_firmware(self.data[host]) for host in hosts}

    def get_critical_from_host(self, hostname: str) -> Dict[str, Any]:
        if hostname not in self.data:
            raise OrchestratorError(
                f"Host '{hostname}' has no node-proxy data (unknown host or node-proxy not running)."
            )
        results: Dict[str, Any] = {}

        for component, component_data in self.data[hostname]['status'].items():
            for sys_id, data_sys in component_data.items():
                if sys_id not in results.keys():
                    results[sys_id] = {}
                if component not in results[sys_id].keys():
                    results[sys_id][component] = {}
                for member_name, member_data in data_sys.items():
                    _health = self._get_health_value(member_data)
                    if _health and _health != 'ok':
                        if member_name not in results.keys():
                            results[sys_id][component][member_name] = {}
                        results[sys_id][component][member_name] = member_data
        return results

    def criticals(self, **kw: Any) -> Dict[str, Any]:
        """
        Retrieves critical information for a specific hostname or all hosts.

        If a 'hostname' is provided in the keyword arguments, retrieves critical
        information for that specific host. Otherwise, retrieves critical
        information for all available hosts.

        :param kw: Keyword arguments, including 'hostname' if specified.
        :type kw: dict

        :return: A dictionary containing critical information for each host.
        :rtype: List[Dict[str, Any]]
        """
        hosts = self._resolve_hosts(**kw)
        results: Dict[str, Any] = {}

        for host in hosts:
            results[host] = self.get_critical_from_host(host)
        return results


class AgentCache():
    """
    AgentCache is used for storing metadata about agent daemons that must be kept
    through MGR failovers
    """

    def __init__(self, mgr):
        # type: (CephadmOrchestrator) -> None
        self.mgr: CephadmOrchestrator = mgr
        self.agent_config_deps = {}   # type: Dict[str, Dict[str,Any]]
        self.agent_counter = {}  # type: Dict[str, int]
        self.agent_timestamp = {}  # type: Dict[str, datetime.datetime]
        self.agent_keys = {}  # type: Dict[str, str]
        self.agent_ports = {}  # type: Dict[str, int]
        self.sending_agent_message = {}  # type: Dict[str, bool]
        # host -> value last written to the store for that agent
        self._persisted_agent = {}  # type: Dict[str, str]

    def load(self):
        # type: () -> None
        for k, v in self.mgr.get_store_prefix(AGENT_CACHE_PREFIX).items():
            original_host = k[len(AGENT_CACHE_PREFIX):]
            host = normalize_hostname(original_host)
            if host not in self.mgr.inventory:
                self.mgr.log.warning('removing stray AgentCache record for agent on %s' % (
                    original_host))
                self.mgr.set_store(k, None)
                continue
            try:
                j = json.loads(v)
                self.agent_config_deps[host] = {}
                conf_deps = j.get('agent_config_deps', {})
                if conf_deps:
                    conf_deps['last_config'] = str_to_datetime(conf_deps['last_config'])
                self.agent_config_deps[host] = conf_deps
                self.agent_counter[host] = int(j.get('agent_counter', 1))
                # Older releases persisted 'agent_timestamp' on every report.
                # It is no longer written, so a stored value can be arbitrarily
                # old: ignore it. _agent_down() starts the clock for a host
                # with no timestamp, as it did after a failover before.
                self.agent_keys[host] = str(j.get('agent_keys', ''))
                agent_port = int(j.get('agent_ports', 0))
                if agent_port:
                    self.agent_ports[host] = agent_port

                if original_host != host:
                    self.mgr.log.info(
                        f'AgentCache: normalized key {original_host!r} '
                        f'-> {host!r}, re-persisting'
                    )
                    self.save_agent(host)
                    self.mgr.set_store(k, None)

            except Exception as e:
                self.mgr.log.warning('unable to load cached state for agent on host %s: %s' % (
                    host, e))
                pass

    def save_agent(self, host: str) -> None:
        j: Dict[str, Any] = {}
        if host in self.agent_config_deps:
            j['agent_config_deps'] = {
                'deps': self.agent_config_deps[host].get('deps', []),
                'last_config': datetime_to_str(self.agent_config_deps[host]['last_config']),
            }
        if host in self.agent_counter:
            j['agent_counter'] = self.agent_counter[host]
        if host in self.agent_keys:
            j['agent_keys'] = self.agent_keys[host]
        if host in self.agent_ports:
            j['agent_ports'] = self.agent_ports[host]

        # save_agent() runs on every agent report. The last-report time is not
        # persisted (it would make every report a mon write), so in steady
        # state nothing here changes and the write is skipped.
        value = json.dumps(j)
        if self._persisted_agent.get(host) == value:
            _record_store_skipped(self.mgr, 'agent')
            return
        _timed_set_store(self.mgr, AGENT_CACHE_PREFIX + host, value, 'agent')
        self._persisted_agent[host] = value

    def rm_agent(self, host: str) -> None:
        """
        Forget everything about the agent on `host`, in memory and in the
        store. Called when the agent daemon or the host is removed, so a
        later agent on that host starts from scratch (keyring, counter,
        listener port) instead of inheriting stale state.
        """
        host = normalize_hostname(host)
        for d in self._per_host_maps():
            d.pop(host, None)
        self.mgr.set_store(AGENT_CACHE_PREFIX + host, None)
        # The stored entry is gone: forget what was last written, so the
        # next save_agent() for this host is not skipped as unchanged.
        self._persisted_agent.pop(host, None)

    def rm_all_agents(self) -> None:
        hosts: Set[str] = set()
        for d in self._per_host_maps():
            hosts.update(d.keys())
        for host in hosts:
            self.rm_agent(host)

    def _per_host_maps(self) -> List[Dict[str, Any]]:
        return [
            self.agent_config_deps,
            self.agent_counter,
            self.agent_timestamp,
            self.agent_keys,
            self.agent_ports,
            self.sending_agent_message,
        ]

    def update_agent_config_deps(self, host: str, deps: List[str], stamp: datetime.datetime) -> None:
        self.agent_config_deps[host] = {
            'deps': deps,
            'last_config': stamp,
        }

    def get_agent_last_config_deps(self, host: str) -> Tuple[Optional[List[str]], Optional[datetime.datetime]]:
        if host in self.agent_config_deps:
            return self.agent_config_deps[host].get('deps', []), \
                self.agent_config_deps[host].get('last_config', None)
        return None, None

    def messaging_agent(self, host: str) -> bool:
        if host not in self.sending_agent_message or not self.sending_agent_message[host]:
            return False
        return True

    def agent_config_successfully_delivered(self, daemon_spec: CephadmDaemonDeploySpec) -> None:
        # Agent successfully received new config (HTTP ACK or successful SSH
        # deploy/reconfig). Only call this after confirmed delivery so
        # last_deps tracks what the agent actually has.
        # Agent_timestamp get refreshed in handle_metadata(). This HTTP/SSH
        # config delivery means the agent got new deps, not that it is reporting.
        assert daemon_spec.daemon_type == 'agent'
        self.update_agent_config_deps(
            daemon_spec.host, daemon_spec.deps, datetime_now())
        self.agent_counter[daemon_spec.host] = 1
        self.save_agent(daemon_spec.host)
        self.mgr.log.debug(
            f'Marked agent config delivered for {daemon_spec.host} '
            f'(deps={daemon_spec.deps})')


class EventStore():
    def __init__(self, mgr):
        # type: (CephadmOrchestrator) -> None
        self.mgr: CephadmOrchestrator = mgr
        self.events = {}  # type: Dict[str, List[OrchestratorEvent]]

    def add(self, event: OrchestratorEvent) -> None:

        if event.kind_subject() not in self.events:
            self.events[event.kind_subject()] = [event]

        for e in self.events[event.kind_subject()]:
            if e.message == event.message:
                # if subject and message match, just update the timestamp
                e.created = event.created
                return

        self.events[event.kind_subject()].append(event)

        # limit to five events for now.
        self.events[event.kind_subject()] = self.events[event.kind_subject()][-5:]

    def for_service(self, spec: ServiceSpec, level: str, message: str) -> None:
        e = OrchestratorEvent(datetime_now(), 'service',
                              spec.service_name(), level, message)
        self.add(e)

    def from_orch_error(self, e: OrchestratorError) -> None:
        if e.event_subject is not None:
            self.add(OrchestratorEvent(
                datetime_now(),
                e.event_subject[0],
                e.event_subject[1],
                "ERROR",
                str(e)
            ))

    def for_daemon(self, daemon_name: str, level: str, message: str) -> None:
        e = OrchestratorEvent(datetime_now(), 'daemon', daemon_name, level, message)
        self.add(e)

    def for_daemon_from_exception(self, daemon_name: str, e: Exception) -> None:
        self.for_daemon(
            daemon_name,
            "ERROR",
            str(e)
        )

    def cleanup(self) -> None:
        # Needs to be properly done, in case events are persistently stored.

        unknowns: List[str] = []
        daemons = self.mgr.cache.get_daemon_names()
        specs = self.mgr.spec_store.all_specs.keys()
        for k_s, v in self.events.items():
            kind, subject = k_s.split(':')
            if kind == 'service':
                if subject not in specs:
                    unknowns.append(k_s)
            elif kind == 'daemon':
                if subject not in daemons:
                    unknowns.append(k_s)

        for k_s in unknowns:
            del self.events[k_s]

    def get_for_service(self, name: str) -> List[OrchestratorEvent]:
        return self.events.get('service:' + name, [])

    def get_for_daemon(self, name: str) -> List[OrchestratorEvent]:
        return self.events.get('daemon:' + name, [])
