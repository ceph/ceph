import cherrypy
import yaml
from collections import defaultdict
import json
import math
import re
import threading
import time
import errno
import ssl
import enum
from collections import namedtuple
from collections import OrderedDict
from tempfile import NamedTemporaryFile
from cherrypy_mgr import CherryPyMgr
from cherrypy import _cptree

from .cli import PrometheusCLICommand

from mgr_module import MgrModule, MgrStandbyModule, PG_STATES, Option, ServiceInfoT, HandleCommandResult, _get_localized_key
from mgr_util import get_default_addr, profile_method, build_url, test_port_allocation, PortAlreadyInUse, verify_tls_files
from orchestrator import OrchestratorClientMixin, raise_if_exception, OrchestratorError
from rbd import RBD

from typing import DefaultDict, Optional, Dict, Any, Set, cast, Tuple, Union, List, Callable, IO, TypeVar, Iterator
LabelValues = Tuple[str, ...]
Number = Union[int, float]
MetricValue = Dict[LabelValues, Number]

# Defaults for the Prometheus HTTP server.  Can also set in config-key
# see https://github.com/prometheus/prometheus/wiki/Default-port-allocations
# for Prometheus exporter port registry

DEFAULT_PORT = 9283
DEFAULT_SSL_PORT = 9284

# to access things in class Module from subclass Root.  Because
# it's a dict, the writer doesn't need to declare 'global' for access

_global_instance = None  # type: Optional[Module]
# Configuration for port availability waiting
PORT_WAIT_MAX_TIME = 10.0  # Maximum time to wait for port to become available
PORT_WAIT_INTERVAL = 0.5   # Polling interval


def _wait_for_port_available(
    log: Any,
    server_addr: str,
    server_port: int,
    max_wait_time: float = PORT_WAIT_MAX_TIME
) -> bool:
    """
    Wait for a port to become available using test_port_allocation.

    Returns:
        True if port became available, False if timeout reached.
    """
    elapsed = 0.0
    while elapsed < max_wait_time:
        try:
            test_port_allocation(server_addr, server_port)
            return True  # Port is available
        except PortAlreadyInUse:
            log.debug(f'Port {server_port} still in use, waiting...')
            time.sleep(PORT_WAIT_INTERVAL)
            elapsed += PORT_WAIT_INTERVAL
        except Exception as e:
            # For other errors (e.g., invalid address), just return and let CherryPy handle it
            log.debug(f'Port check failed with: {e}')
            return True
    return False


def _build_ssl_info(mod: Any) -> Dict[str, Any]:
    """Resolve the Prometheus TLS cert/key and build an SSLContext.

    The certificate/key stored via the `prometheus set-ssl-certificate`
    commands (config-key store) take precedence over the crt_file/key_file
    options; a warning is logged when both are set. Raises if the cert/key
    are missing or invalid.
    """
    cert = mod.get_localized_store("crt")
    pkey = mod.get_localized_store("key")
    crt_file = cast(str, mod.get_localized_module_option('crt_file'))
    key_file = cast(str, mod.get_localized_module_option('key_file'))

    if (cert is not None or pkey is not None) and (crt_file or key_file):
        mod.log.warning(
            'Prometheus TLS certificate/key stored with the '
            '`prometheus set-ssl-certificate` commands take precedence '
            'over crt_file/key_file. Run `ceph prometheus '
            'clear-ssl-certificate` before using file-based TLS configuration.'
        )

    if cert is not None:
        mod.cert_tmp = NamedTemporaryFile()
        mod.cert_tmp.write(cert.encode('utf-8'))
        mod.cert_tmp.flush()
        cert_fname = mod.cert_tmp.name
    else:
        cert_fname = crt_file

    if pkey is not None:
        mod.pkey_tmp = NamedTemporaryFile()
        mod.pkey_tmp.write(pkey.encode('utf-8'))
        mod.pkey_tmp.flush()
        pkey_fname = mod.pkey_tmp.name
    else:
        pkey_fname = key_file

    verify_tls_files(cert_fname, pkey_fname)

    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    context.load_cert_chain(cert_fname, pkey_fname)
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    return {'cert': cert_fname, 'key': pkey_fname, 'context': context}


def health_status_to_number(status: str) -> int:
    if status == 'HEALTH_OK':
        return 0
    elif status == 'HEALTH_WARN':
        return 1
    elif status == 'HEALTH_ERR':
        return 2
    raise ValueError(f'unknown status "{status}"')


DF_CLUSTER = ['total_bytes', 'total_used_bytes', 'total_used_raw_bytes']

OSD_BLOCKLIST = ['osd_blocklist_count']

DF_POOL = ['max_avail', 'avail_raw', 'stored', 'stored_raw', 'objects', 'dirty',
           'quota_bytes', 'quota_objects', 'rd', 'rd_bytes', 'wr', 'wr_bytes',
           'compress_bytes_used', 'compress_under_bytes', 'bytes_used', 'percent_used']

OSD_POOL_STATS = ('recovering_objects_per_sec', 'recovering_bytes_per_sec',
                  'recovering_keys_per_sec', 'num_objects_recovered',
                  'num_bytes_recovered', 'num_bytes_recovered')

OSD_FLAGS = ('noup', 'nodown', 'noout', 'noin', 'nobackfill', 'norebalance',
             'norecover', 'noscrub', 'nodeep-scrub')

FS_METADATA = ('data_pools', 'fs_id', 'metadata_pool', 'name')

MDS_METADATA = ('ceph_daemon', 'fs_id', 'hostname', 'public_addr', 'rank',
                'ceph_version')

MON_METADATA = ('ceph_daemon', 'hostname',
                'public_addr', 'rank', 'ceph_version')

MGR_METADATA = ('ceph_daemon', 'hostname', 'ceph_version')

MGR_STATUS = ('ceph_daemon',)

MGR_MODULE_STATUS = ('name',)

MGR_MODULE_CAN_RUN = ('name',)

OSD_METADATA = ('back_iface', 'ceph_daemon', 'cluster_addr', 'device_class',
                'front_iface', 'hostname', 'objectstore', 'public_addr',
                'ceph_version')


OSD_NEARFULL_RATIO = ()

OSD_FULL_RATIO = ()

OSD_STATUS = ['weight', 'up', 'in']

OSD_STATS = ['apply_latency_ms', 'commit_latency_ms']

POOL_METADATA = ('pool_id', 'name', 'type', 'description', 'compression_mode', 'application')

RGW_METADATA = ('ceph_daemon', 'hostname', 'ceph_version', 'instance_id', 'zone_id')

RBD_MIRROR_METADATA = ('ceph_daemon', 'id', 'instance_id', 'hostname',
                       'ceph_version')

RBD_IMAGE_METADATA = ('pool_id', 'image_name')

DISK_OCCUPATION = ('ceph_daemon', 'device', 'db_device',
                   'wal_device', 'instance', 'devices', 'device_ids')

NUM_OBJECTS = ['degraded', 'misplaced', 'unfound']

SMB_METADATA = ('smb_version', 'volume',
                'subvolume_group', 'subvolume', 'netbiosname', 'share')

HW_STORAGE_LABELS = ('hostname', 'device', 'model', 'protocol', 'firmware_version', 'slot', 'serial_number')

HW_CPU_LABELS = ('hostname', 'cpu', 'manufacturer', 'model', 'total_threads')

HW_MEMORY_LABELS = ('hostname', 'dimm', 'type')
MIB_TO_BYTES = 1048576

HW_STATUS_LABELS = ('hostname', 'component', 'category', 'state')

HW_TEMP_LABELS = ('hostname', 'sensor_name')

HW_FAN_LABELS = ('hostname', 'fan_name')

HW_FIRMWARE_LABELS = ('hostname', 'component', 'version')

HEALTH_STATUS_MAP = {
    'OK': 0,
    'Warning': 1,
    'Degraded': 1,
    'Error': 2,
    'Critical': 2,
    # Health not reported by the BMC
    'unknown': -1,
}

sensor_metric = namedtuple('sensor_metric', 'metric description labels')

SENSOR_METRICS: Dict[str, sensor_metric] = {
    'fans': sensor_metric(
        'hardware_fan_rpm',
        'Hardware fan speed in RPM',
        HW_FAN_LABELS,
    ),
    'temperatures': sensor_metric(
        'hardware_temperature_celsius',
        'Hardware temperature sensor reading in Celsius',
        HW_TEMP_LABELS,
    )
}

CEPHADM_DAEMON_STATUS = ('service_type', 'daemon_name', 'hostname', 'service_name')

alert_metric = namedtuple('alert_metric', 'name description')
HEALTH_CHECKS = [
    alert_metric('SLOW_OPS', 'OSD or Monitor requests taking a long time to process'),
]

HEALTHCHECK_DETAIL = ('name', 'severity', 'message')
BLUESTORE_FREE_FRAGMENTATION = 'BLUESTORE_FREE_FRAGMENTATION'
HEALTH_CHECKS_WITH_MESSAGE = (
    'CEPHADM_CERT_ERROR',
    'CEPHADM_CERT_WARNING',
    BLUESTORE_FREE_FRAGMENTATION,
)

# ceph_osd_crush_location takes its label names from the cluster's CRUSH
# bucket types, which must not take these: ceph_daemon is the join key, and
# Prometheus (job, instance) and the cephadm scrape config (cluster) attach
# the others to every series. cephadm scrapes the Manager with honor_labels,
# so an exported label with one of these names would replace the target's.
OSD_CRUSH_LOCATION_RESERVED_LABELS = ('ceph_daemon', 'cluster', 'instance', 'job')

# CrushWrapper::is_valid_crush_name(). A bucket whose name fails it is a
# shadow item to CrushWrapper (the device-class shadow trees, named with ~).
VALID_CRUSH_NAME = re.compile(r'[-_.0-9A-Za-z]+')


def crush_location_labels(crush: Dict[str, Any]) -> List[Tuple[int, str]]:
    """
    Return a (type id, label name) pair for each CRUSH type that a bucket
    outside the device-class shadow trees uses, in type id order.

    Each character of a type name that a Prometheus label name may not
    contain becomes ``_``. A name that is then still invalid, starts with
    the reserved ``__``, is in OSD_CRUSH_LOCATION_RESERVED_LABELS, or is
    already taken by another type gets a ``crush_`` prefix, and then
    trailing ``_`` until it is unique.
    """
    in_use = {b['type_id'] for b in crush.get('buckets', [])
              if VALID_CRUSH_NAME.fullmatch(b['name'])}
    taken = set(OSD_CRUSH_LOCATION_RESERVED_LABELS)
    labels: List[Tuple[int, str]] = []
    for crush_type in sorted(crush.get('types', []), key=lambda t: t['type_id']):
        if crush_type['type_id'] not in in_use:
            continue
        label = re.sub(r'[^a-zA-Z0-9_]', '_', crush_type['name'])
        if (not re.match(r'[a-zA-Z_]', label) or label.startswith('__')
                or label in taken):
            label = 'crush_' + label
        while label in taken:
            label += '_'
        taken.add(label)
        labels.append((crush_type['type_id'], label))
    return labels


def crush_locations(crush: Dict[str, Any],
                    items: List[int]) -> Dict[int, Dict[int, str]]:
    """
    Return the CRUSH location of each item as {type id: bucket name}.

    This is the location that CrushWrapper::get_full_location(), and so
    ``ceph osd find``, reports. Buckets whose names are not valid CRUSH
    names are skipped, as shadow items are there: these are the
    device-class shadow trees, and skipping them also keeps label values
    free of anything that would need escaping. An item linked under more
    than one bucket is placed under the one with the highest bucket id,
    which is the one get_immediate_parent() finds first. If a type occurs
    twice on the path, the bucket nearest the item wins. An item in no
    bucket gets an empty location.
    """
    parents: Dict[int, Dict[str, Any]] = {}
    for bucket in sorted(crush.get('buckets', []), key=lambda b: -b['id']):
        if not VALID_CRUSH_NAME.fullmatch(bucket['name']):
            continue
        for child in bucket.get('items', []):
            parents.setdefault(child['id'], bucket)

    locations: Dict[int, Dict[int, str]] = {}
    for item in items:
        location: Dict[int, str] = {}
        seen: Set[int] = set()
        bucket = parents.get(item)
        # The monitors refuse a link that would make a loop, so seen only
        # bounds the walk.
        while bucket is not None and bucket['id'] not in seen:
            seen.add(bucket['id'])
            location.setdefault(bucket['type_id'], bucket['name'])
            bucket = parents.get(bucket['id'])
        locations[item] = location
    return locations


class Severity(enum.Enum):
    ok = "HEALTH_OK"
    warn = "HEALTH_WARN"
    error = "HEALTH_ERR"


class Format(enum.Enum):
    plain = 'plain'
    json = 'json'
    json_pretty = 'json-pretty'
    yaml = 'yaml'


class StorageType(enum.Enum):
    rbd = "Block"
    cephfs = "Filesystem"
    rgw = "Object"


class HealthCheckEvent:

    def __init__(self, name: str, severity: Severity, first_seen: float, last_seen: float, count: int, active: bool = True):
        self.name = name
        self.severity = severity
        self.first_seen = first_seen
        self.last_seen = last_seen
        self.count = count
        self.active = active

    def as_dict(self) -> Dict[str, Any]:
        """Return the instance as a dictionary."""
        return self.__dict__


K = TypeVar('K')
V = TypeVar('V')


class LRUCacheDict(OrderedDict[K, V]):

    def __init__(self, maxsize: int, *args: Any, **kwargs: Any) -> None:
        self.maxsize = maxsize
        super().__init__(*args, **kwargs)

    def __setitem__(self, key: K, value: V) -> None:
        if key in self:
            self.move_to_end(key)
        elif len(self) >= self.maxsize:
            self.popitem(last=False)  # drop oldest
        super().__setitem__(key, value)


class HealthHistory:
    kv_name = 'health_history'
    date_format = "%Y/%m/%d %H:%M:%S"

    def __init__(self, mgr: MgrModule):
        self.mgr = mgr
        self.lock = threading.RLock()
        self.max_entries = cast(int, self.mgr.get_localized_module_option('healthcheck_history_max_entries', 1000))
        self.healthcheck: ThreadSafeLRUCacheDict[str, HealthCheckEvent] = ThreadSafeLRUCacheDict(maxsize=self.max_entries)
        self._load()

    def _load(self) -> None:
        """Load the current state from the mons KV store."""
        data = self.mgr.get_store(self.kv_name)
        if data:
            try:
                healthcheck_data = json.loads(data)
            except json.JSONDecodeError:
                self.mgr.log.warn(
                    f"INVALID data read from mgr/prometheus/{self.kv_name}. Resetting")
                self.reset()
                return
            else:
                for k, v in healthcheck_data.items():
                    self.healthcheck[k] = HealthCheckEvent(
                        name=k,
                        severity=v.get('severity'),
                        first_seen=v.get('first_seen', 0),
                        last_seen=v.get('last_seen', 0),
                        count=v.get('count', 1),
                        active=v.get('active', True))
        else:
            self.reset()

    def reset(self) -> None:
        """Reset the healthcheck history."""
        with self.lock:
            self.mgr.set_store(self.kv_name, "{}")
            self.healthcheck.clear()

    def save(self) -> None:
        """Save the current in-memory healthcheck history to the KV store."""
        with self.lock:
            self.mgr.set_store(self.kv_name, self.as_json())

    def check(self, health_checks: Dict[str, Any]) -> None:
        """Look at the current health checks and compare existing the history.

        Args:
            health_checks (Dict[str, Any]): current health check data
        """

        current_checks = health_checks.get('checks', {})
        now = time.time()
        with self.lock:
            changes_made = False
            names = set(self.healthcheck) | set(current_checks)

            for name in names:
                present = name in current_checks
                check = self.healthcheck.get(name)
                if check is None:
                    if present:
                        info = current_checks[name]
                        self.healthcheck[name] = HealthCheckEvent(
                            name=name,
                            severity=info.get('severity'),
                            first_seen=now,
                            last_seen=now,
                            count=1,
                            active=True
                        )
                        changes_made = True

                    continue

                if present:
                    if not check.active:
                        check.count += 1
                        changes_made = True

                    check.last_seen = now
                    check.active = True
                else:
                    if check.active:
                        check.active = False
                        changes_made = True

            if changes_made:
                self.save()

    def __str__(self) -> str:
        """Print the healthcheck history.

        Returns:
            str: Human readable representation of the healthcheck history
        """
        out = []
        snapshot = self.healthcheck.items()
        if len(snapshot) == 0:
            out.append("No healthchecks have been recorded")
        else:
            col_width = max(len("Healthcheck Name"),
                            max(len(k) for k, _ in snapshot))
            fmt = (f"{{healthcheck_name:<{col_width}}}  {{first_seen:<20}}  "
                   f"{{last_seen:<20}}  {{count:>5}}  {{active:^6}}")
            out.append(fmt.format(
                healthcheck_name="Healthcheck Name",
                first_seen="First Seen (UTC)",
                last_seen="Last seen (UTC)",
                count="Count",
                active="Active")
            )
            for k, check in sorted(
                snapshot,
                key=lambda item: item[1].last_seen,
                reverse=True,
            ):
                out.append(fmt.format(
                    healthcheck_name=check.name,
                    first_seen=time.strftime(self.date_format, time.localtime(check.first_seen)),
                    last_seen=time.strftime(self.date_format, time.localtime(check.last_seen)),
                    count=check.count,
                    active="Yes" if check.active else "No")
                )
            out.extend([f"{len(snapshot)} health check(s) listed", ""])

        return "\n".join(out)

    def as_dict(self) -> Dict[str, Any]:
        """Return the history in a dictionary.

        Returns:
            Dict[str, Any]: dictionary indexed by the healthcheck name
        """
        return {name: self.healthcheck[name].as_dict() for name in self.healthcheck}

    def as_json(self, pretty: bool = False) -> str:
        """Return the healthcheck history object as a dict (JSON).

        Args:
            pretty (bool, optional): whether to json pretty print the history. Defaults to False.

        Returns:
            str: str representation of the healthcheck in JSON format
        """
        if pretty:
            return json.dumps(self.as_dict(), indent=2)
        else:
            return json.dumps(self.as_dict())

    def as_yaml(self) -> str:
        """Return the healthcheck history in yaml format.

        Returns:
            str: YAML representation of the healthcheck history
        """
        return yaml.safe_dump(self.as_dict(), explicit_start=True, default_flow_style=False)


class ThreadSafeLRUCacheDict(LRUCacheDict[K, V]):
    maxsize: int

    def __init__(self, maxsize: int, *args: Any, **kwargs: Any) -> None:
        self.maxsize = maxsize
        self._lock = threading.RLock()
        super().__init__(maxsize, *args, **kwargs)

    def __setitem__(self, key: K, value: V) -> None:
        with self._lock:
            super().__setitem__(key, value)

    def __getitem__(self, key: Any) -> V:
        with self._lock:
            return super().__getitem__(key)

    def __iter__(self) -> Iterator[K]:
        with self._lock:
            return iter(list(super().keys()))

    def __contains__(self, key: object) -> bool:
        with self._lock:
            return super().__contains__(key)

    def __len__(self) -> int:
        with self._lock:
            return super().__len__()

    def get(self, key: K, default: Optional[V] = None) -> Optional[V]:  # type: ignore[override]
        with self._lock:
            return super().get(key, default)

    def clear(self) -> None:
        with self._lock:
            super().clear()

    def keys(self) -> List[K]:  # type: ignore[override]
        with self._lock:
            return list(super().keys())

    def items(self) -> List[Tuple[K, V]]:  # type: ignore[override]
        with self._lock:
            return list(super().items())

    def values(self) -> List[V]:  # type: ignore[override]
        with self._lock:
            return list(super().values())


class Metric(object):
    def __init__(self, mtype: str, name: str, desc: str, labels: Optional[LabelValues] = None) -> None:
        self.mtype = mtype
        self.name = name
        self.desc = desc
        self.labelnames = labels  # tuple if present
        self.value: Dict[LabelValues, Number] = {}

    def clear(self) -> None:
        self.value = {}

    def set(self, value: Number, labelvalues: Optional[LabelValues] = None) -> None:
        # labelvalues must be a tuple
        labelvalues = labelvalues or ('',)
        self.value[labelvalues] = value

    def str_expfmt(self) -> str:

        # Must be kept in sync with promethize() in src/exporter/util.cc
        def promethize(path: str) -> str:
            ''' replace illegal metric name characters '''
            result = re.sub(r'[./\s]|::', '_', path).replace('+', '_plus')

            # Hyphens usually turn into underscores, unless they are
            # trailing
            if result.endswith("-"):
                result = result[0:-1] + "_minus"
            else:
                result = result.replace("-", "_")

            return "ceph_{0}".format(result)

        def floatstr(value: float) -> str:
            ''' represent as Go-compatible float '''
            if value == float('inf'):
                return '+Inf'
            if value == float('-inf'):
                return '-Inf'
            if math.isnan(value):
                return 'NaN'
            return repr(float(value))

        name = promethize(self.name)
        expfmt = '''
# HELP {name} {desc}
# TYPE {name} {mtype}'''.format(
            name=name,
            desc=self.desc,
            mtype=self.mtype,
        )

        for labelvalues, value in self.value.items():
            if self.labelnames:
                labels_list = zip(self.labelnames, labelvalues)
                labels = ','.join('%s="%s"' % (k, v) for k, v in labels_list)
            else:
                labels = ''
            if labels:
                fmtstr = '\n{name}{{{labels}}} {value}'
            else:
                fmtstr = '\n{name} {value}'
            expfmt += fmtstr.format(
                name=name,
                labels=labels,
                value=floatstr(value),
            )
        return expfmt

    def group_by(
        self,
        keys: List[str],
        joins: Dict[str, Callable[[List[str]], str]],
        name: Optional[str] = None,
    ) -> "Metric":
        """
        Groups data by label names.

        Label names not passed are being removed from the resulting metric but
        by providing a join function, labels of metrics can be grouped.

        The purpose of this method is to provide a version of a metric that can
        be used in matching where otherwise multiple results would be returned.

        As grouping is possible in Prometheus, the only additional value of this
        method is the possibility to join labels when grouping. For that reason,
        passing joins is required. Please use PromQL expressions in all other
        cases.

        >>> m = Metric('type', 'name', '', labels=('label1', 'id'))
        >>> m.value = {
        ...     ('foo', 'x'): 1,
        ...     ('foo', 'y'): 1,
        ... }
        >>> m.group_by(['label1'], {'id': lambda ids: ','.join(ids)}).value
        {('foo', 'x,y'): 1}

        The functionality of group by could roughly be compared with Prometheus'

            group (ceph_disk_occupation) by (device, instance)

        with the exception that not all labels which aren't used as a condition
        to group a metric are discarded, but their values can are joined and the
        label is thereby preserved.

        This function takes the value of the first entry of a found group to be
        used for the resulting value of the grouping operation.

        >>> m = Metric('type', 'name', '', labels=('label1', 'id'))
        >>> m.value = {
        ...     ('foo', 'x'): 555,
        ...     ('foo', 'y'): 10,
        ... }
        >>> m.group_by(['label1'], {'id': lambda ids: ','.join(ids)}).value
        {('foo', 'x,y'): 555}
        """
        assert self.labelnames, "cannot match keys without label names"
        for key in keys:
            assert key in self.labelnames, "unknown key: {}".format(key)
        assert joins, "joins must not be empty"
        assert all(callable(c) for c in joins.values()), "joins must be callable"

        # group
        grouped: Dict[LabelValues, List[Tuple[Dict[str, str], Number]]] = defaultdict(list)
        for label_values, metric_value in self.value.items():
            labels = dict(zip(self.labelnames, label_values))
            if not all(k in labels for k in keys):
                continue
            group_key = tuple(labels[k] for k in keys)
            grouped[group_key].append((labels, metric_value))

        # as there is nothing specified on how to join labels that are not equal
        # and Prometheus `group` aggregation functions similarly, we simply drop
        # those labels.
        labelnames = tuple(
            label for label in self.labelnames if label in keys or label in joins
        )
        superfluous_labelnames = [
            label for label in self.labelnames if label not in labelnames
        ]

        # iterate and convert groups with more than one member into a single
        # entry
        values: MetricValue = {}
        for group in grouped.values():
            labels, metric_value = group[0]

            for label in superfluous_labelnames:
                del labels[label]

            if len(group) > 1:
                for key, fn in joins.items():
                    labels[key] = fn(list(labels[key] for labels, _ in group))

            values[tuple(labels.values())] = metric_value

        new_metric = Metric(self.mtype, name if name else self.name, self.desc, labelnames)
        new_metric.value = values

        return new_metric


class MetricCounter(Metric):
    def __init__(self,
                 name: str,
                 desc: str,
                 labels: Optional[LabelValues] = None) -> None:
        super(MetricCounter, self).__init__('counter', name, desc, labels)
        self.value = defaultdict(lambda: 0)

    def clear(self) -> None:
        pass  # Skip calls to clear as we want to keep the counters here.

    def set(self,
            value: Number,
            labelvalues: Optional[LabelValues] = None) -> None:
        msg = 'This method must not be used for instances of MetricCounter class'
        raise NotImplementedError(msg)

    def add(self,
            value: Number,
            labelvalues: Optional[LabelValues] = None) -> None:
        # labelvalues must be a tuple
        labelvalues = labelvalues or ('',)
        self.value[labelvalues] += value


class MetricCollectionThread(threading.Thread):
    def __init__(self, module: 'Module') -> None:
        self.mod = module
        self.active = True
        self.event = threading.Event()
        super(MetricCollectionThread, self).__init__(target=self.collect)

    def collect(self) -> None:
        self.mod.log.info('starting metric collection thread')
        while self.active:
            self.mod.log.debug('collecting cache in thread')
            if self.mod.have_mon_connection():
                start_time = time.time()

                try:
                    data = self.mod.collect()
                except Exception:
                    # Log any issues encountered during the data collection and continue
                    self.mod.log.exception("failed to collect metrics:")
                    self.event.wait(self.mod.scrape_interval)
                    continue

                duration = time.time() - start_time
                self.mod.log.debug('collecting cache in thread done')

                sleep_time = self.mod.scrape_interval - duration
                if sleep_time < 0:
                    self.mod.log.warning(
                        'Collecting data took more time than configured scrape interval. '
                        'This possibly results in stale data. Please check the '
                        '`stale_cache_strategy` configuration option. '
                        'Collecting data took {:.2f} seconds but scrape interval is configured '
                        'to be {:.0f} seconds.'.format(
                            duration,
                            self.mod.scrape_interval,
                        )
                    )
                    sleep_time = 0

                with self.mod.collect_lock:
                    self.mod.collect_cache = data
                    self.mod.collect_time = duration

                self.event.wait(sleep_time)
            else:
                self.mod.log.error('No MON connection')
                self.event.wait(self.mod.scrape_interval)

    def stop(self) -> None:
        self.active = False
        self.event.set()


class Module(MgrModule, OrchestratorClientMixin):
    CLICommand = PrometheusCLICommand
    MODULE_OPTIONS = [
        Option(
            'server_addr',
            default=get_default_addr(),
            desc='the IPv4 or IPv6 address on which the module listens for HTTP requests',
        ),
        Option(
            'server_port',
            type='int',
            default=DEFAULT_PORT,
            desc='the port on which the module listens for HTTP requests',
            runtime=True
        ),
        Option(
            'scrape_interval',
            type='float',
            default=15.0
        ),
        Option(
            'stale_cache_strategy',
            default='log'
        ),
        Option(
            'cache',
            type='bool',
            default=True,
        ),
        Option(
            'rbd_stats_pools',
            default=''
        ),
        Option(
            name='rbd_stats_pools_refresh_interval',
            type='int',
            default=300
        ),
        Option(
            name='standby_behaviour',
            type='str',
            default='default',
            enum_allowed=['default', 'error'],
            runtime=True
        ),
        Option(
            name='standby_error_status_code',
            type='int',
            default=500,
            min=400,
            max=599,
            runtime=True
        ),
        Option(
            name='exclude_perf_counters',
            type='bool',
            default=True,
            desc='Do not include perf-counters in the metrics output',
            long_desc='Gathering perf-counters from a single Prometheus exporter can degrade ceph-mgr performance, especially in large clusters. Instead, Ceph-exporter daemons are now used by default for perf-counter gathering. This should only be disabled when no ceph-exporters are deployed.',
            runtime=True
        ),
        Option(
            name='healthcheck_history_max_entries',
            type='int',
            default=1000,
            desc='Maximum number of health check history entries to keep',
            runtime=True
        ),
        Option(
            name='ssl',
            type='bool',
            default=False,
            desc='Enable SSL/TLS for the metrics endpoint'),
        Option(
            name='ssl_server_port',
            type='int',
            default=DEFAULT_SSL_PORT,
            desc='Port for HTTPS when ssl is enabled'),
        Option(
            name='crt_file',
            type='str',
            default='',
            desc='Path to SSL certificate file'),
        Option(
            name='key_file',
            type='str',
            default='',
            desc='Path to SSL key file'),
    ]

    STALE_CACHE_FAIL = 'fail'
    STALE_CACHE_RETURN = 'return'

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super(Module, self).__init__(*args, **kwargs)
        self.key_file: IO[bytes]
        self.cert_file: IO[bytes]
        self.metrics = self._setup_static_metrics()
        self.shutdown_event = threading.Event()
        self.config_change_event = threading.Event()
        self.collect_lock = threading.Lock()
        self.collect_time = 0.0
        self.scrape_interval: float = 15.0
        self.cache = True
        self.stale_cache_strategy: str = self.STALE_CACHE_FAIL
        self.collect_cache: Optional[str] = None
        self.rbd_stats = {
            'pools': {},
            'pools_refresh_time': 0,
            'counters_info': {
                'write_ops': {'type': self.PERFCOUNTER_COUNTER,
                              'desc': 'RBD image writes count'},
                'read_ops': {'type': self.PERFCOUNTER_COUNTER,
                             'desc': 'RBD image reads count'},
                'write_bytes': {'type': self.PERFCOUNTER_COUNTER,
                                'desc': 'RBD image bytes written'},
                'read_bytes': {'type': self.PERFCOUNTER_COUNTER,
                               'desc': 'RBD image bytes read'},
                'write_latency': {'type': self.PERFCOUNTER_LONGRUNAVG,
                                  'desc': 'RBD image writes latency (nsec)'},
                'read_latency': {'type': self.PERFCOUNTER_LONGRUNAVG,
                                 'desc': 'RBD image reads latency (nsec)'},
            },
        }  # type: Dict[str, Any]
        global _global_instance
        _global_instance = self
        self.metrics_thread = MetricCollectionThread(_global_instance)
        self.health_history = HealthHistory(self)

    def _setup_static_metrics(self) -> Dict[str, Metric]:
        metrics = {}
        metrics['health_status'] = Metric(
            'untyped',
            'health_status',
            'Cluster health status'
        )
        metrics['mon_quorum_status'] = Metric(
            'gauge',
            'mon_quorum_status',
            'Monitors in quorum',
            ('ceph_daemon',)
        )
        metrics['fs_metadata'] = Metric(
            'untyped',
            'fs_metadata',
            'FS Metadata',
            FS_METADATA
        )
        metrics['mds_metadata'] = Metric(
            'untyped',
            'mds_metadata',
            'MDS Metadata',
            MDS_METADATA
        )
        metrics['mon_metadata'] = Metric(
            'untyped',
            'mon_metadata',
            'MON Metadata',
            MON_METADATA
        )
        metrics['mgr_metadata'] = Metric(
            'gauge',
            'mgr_metadata',
            'MGR metadata',
            MGR_METADATA
        )
        metrics['mgr_status'] = Metric(
            'gauge',
            'mgr_status',
            'MGR status (0=standby, 1=active)',
            MGR_STATUS
        )
        metrics['mgr_module_status'] = Metric(
            'gauge',
            'mgr_module_status',
            'MGR module status (0=disabled, 1=enabled, 2=auto-enabled)',
            MGR_MODULE_STATUS
        )
        metrics['mgr_module_can_run'] = Metric(
            'gauge',
            'mgr_module_can_run',
            'MGR module runnable state i.e. can it run (0=no, 1=yes)',
            MGR_MODULE_CAN_RUN
        )
        metrics['osd_metadata'] = Metric(
            'untyped',
            'osd_metadata',
            'OSD Metadata',
            OSD_METADATA
        )
        # The labels after ceph_daemon are the cluster's CRUSH bucket types,
        # so get_osd_crush_location() replaces this on every collection.
        metrics['osd_crush_location'] = Metric(
            'untyped',
            'osd_crush_location',
            'OSD CRUSH location, one label per CRUSH bucket type',
            ('ceph_daemon',)
        )
        metrics['osd_nearfull_ratio'] = Metric(
            'gauge',
            'osd_nearfull_ratio',
            'OSD cluster-wide nearfull ratio',
            ()
        )
        metrics['osd_full_ratio'] = Metric(  # <-- Add this block
            'gauge',
            'osd_full_ratio',
            'OSD cluster-wide full ratio',
            ()
        )

        # The reason for having this separate to OSD_METADATA is
        # so that we can stably use the same tag names that
        # the Prometheus node_exporter does
        metrics['disk_occupation'] = Metric(
            'untyped',
            'disk_occupation',
            'Associate Ceph daemon with disk used',
            DISK_OCCUPATION
        )

        metrics['disk_occupation_human'] = Metric(
            'untyped',
            'disk_occupation_human',
            'Associate Ceph daemon with disk used for displaying to humans,'
            ' not for joining tables (vector matching)',
            DISK_OCCUPATION,  # label names are automatically decimated on grouping
        )

        metrics['pool_metadata'] = Metric(
            'untyped',
            'pool_metadata',
            'POOL Metadata',
            POOL_METADATA
        )

        metrics['rgw_metadata'] = Metric(
            'untyped',
            'rgw_metadata',
            'RGW Metadata',
            RGW_METADATA
        )

        metrics['rbd_mirror_metadata'] = Metric(
            'untyped',
            'rbd_mirror_metadata',
            'RBD Mirror Metadata',
            RBD_MIRROR_METADATA
        )

        metrics['rbd_image_metadata'] = Metric(
            'untyped',
            'rbd_image_metadata',
            'RBD Image Metadata',
            RBD_IMAGE_METADATA
        )

        metrics['pg_total'] = Metric(
            'gauge',
            'pg_total',
            'PG Total Count per Pool',
            ('pool_id',)
        )

        metrics['health_detail'] = Metric(
            'gauge',
            'health_detail',
            'healthcheck status by type (0=inactive, 1=active)',
            HEALTHCHECK_DETAIL
        )

        metrics['pool_objects_repaired'] = Metric(
            'counter',
            'pool_objects_repaired',
            'Number of objects repaired in a pool',
            ('pool_id',)
        )

        metrics['daemon_health_metrics'] = Metric(
            'gauge',
            'daemon_health_metrics',
            'Health metrics for Ceph daemons',
            ('type', 'ceph_daemon',)
        )

        metrics['smb_metadata'] = Metric(
            'untyped',
            'smb_metadata',
            'SMB Metadata',
            SMB_METADATA
        )
        metrics['cephadm_daemon_status'] = Metric(
            'gauge',
            'cephadm_daemon_status',
            'Status of cephadm daemons (0=stopped, 1=running, 2=errored)',
            CEPHADM_DAEMON_STATUS
        )

        for flag in OSD_FLAGS:
            path = 'osd_flag_{}'.format(flag)
            metrics[path] = Metric(
                'untyped',
                path,
                'OSD Flag {}'.format(flag)
            )
        for state in OSD_STATUS:
            path = 'osd_{}'.format(state)
            metrics[path] = Metric(
                'untyped',
                path,
                'OSD status {}'.format(state),
                ('ceph_daemon',)
            )
        for stat in OSD_STATS:
            path = 'osd_{}'.format(stat)
            metrics[path] = Metric(
                'gauge',
                path,
                'OSD stat {}'.format(stat),
                ('ceph_daemon',)
            )
        for stat in OSD_POOL_STATS:
            path = 'pool_{}'.format(stat)
            metrics[path] = Metric(
                'gauge',
                path,
                "OSD pool stats: {}".format(stat),
                ('pool_id',)
            )
        for state in PG_STATES:
            path = 'pg_{}'.format(state)
            metrics[path] = Metric(
                'gauge',
                path,
                'PG {} per pool'.format(state),
                ('pool_id',)
            )
        for state in DF_CLUSTER:
            path = 'cluster_{}'.format(state)
            metrics[path] = Metric(
                'gauge',
                path,
                'DF {}'.format(state),
            )
            path = 'cluster_by_class_{}'.format(state)
            metrics[path] = Metric(
                'gauge',
                path,
                'DF {}'.format(state),
                ('device_class',)
            )
        for state in DF_POOL:
            path = 'pool_{}'.format(state)
            metrics[path] = Metric(
                'counter' if state in ('rd', 'rd_bytes', 'wr', 'wr_bytes') else 'gauge',
                path,
                'DF pool {}'.format(state),
                ('pool_id',)
            )
        for state in OSD_BLOCKLIST:
            path = 'cluster_{}'.format(state)
            metrics[path] = Metric(
                'gauge',
                path,
                'OSD Blocklist Count {}'.format(state),
            )
        for state in NUM_OBJECTS:
            path = 'num_objects_{}'.format(state)
            metrics[path] = Metric(
                'gauge',
                path,
                'Number of {} objects'.format(state),
            )

        for check in HEALTH_CHECKS:
            path = 'healthcheck_{}'.format(check.name.lower())
            metrics[path] = Metric(
                'gauge',
                path,
                check.description,
            )

        metrics['hardware_storage_capacity_bytes'] = Metric(
            'gauge',
            'hardware_storage_capacity_bytes',
            'Storage device capacity in bytes',
            HW_STORAGE_LABELS
        )

        metrics['hardware_cpu_cores'] = Metric(
            'gauge',
            'hardware_cpu_cores',
            'Total CPU cores',
            HW_CPU_LABELS
        )

        metrics['hardware_memory_capacity_bytes'] = Metric(
            'gauge',
            'hardware_memory_capacity_bytes',
            'Memory capacity in bytes',
            HW_MEMORY_LABELS
        )

        metrics['hardware_status'] = Metric(
            'gauge',
            'hardware_status',
            'Hardware component health (-1=Unknown, 0=OK, 1=Warning, 2=Error), '
            'labelled with the Redfish state of the component',
            HW_STATUS_LABELS
        )

        for sensor in SENSOR_METRICS.values():
            metrics[sensor.metric] = Metric(
                'gauge',
                sensor.metric,
                sensor.description,
                sensor.labels
            )

        metrics['hardware_firmware_info'] = Metric(
            'gauge',
            'hardware_firmware_info',
            'Firmware version information (value is always 1, version in label)',
            HW_FIRMWARE_LABELS
        )

        return metrics

    def orch_is_available(self) -> bool:
        try:
            return self.available()[0]
        except (RuntimeError, OrchestratorError, ImportError):
            # import error could happend during startup in case
            # orchestrator has not been loaded yet by the mgr
            return False

    def get_server_addr(self) -> str:
        """
        Return the current mgr server IP.
        """
        server_addr = cast(str, self.get_localized_module_option('server_addr', get_default_addr()))
        if server_addr in ['::', '0.0.0.0']:
            return self.get_mgr_ip()
        return server_addr

    def config_notify(self) -> None:
        """
        This method is called whenever one of our config options is changed.
        Signal the serve loop to restart the engine with the new configuration.
        """
        self.log.info('Config changed, signaling serve loop to restart engine')
        self.config_change_event.set()

    def _process_health_checks_with_message(self, health_check: str, health_data: dict) -> None:
        """Process health checks that expose message details."""
        severity = health_data.get('severity', 'unknown')
        if health_check in ('CEPHADM_CERT_ERROR', 'CEPHADM_CERT_WARNING'):
            detail_messages = health_data.get('detail', [])
        else:
            summary = health_data.get('summary', {})
            if isinstance(summary, dict):
                msg = summary.get('message', '')
            elif isinstance(summary, str):
                msg = summary
            else:
                msg = ''

            if health_check == BLUESTORE_FREE_FRAGMENTATION and msg:
                osd_details = [
                    entry['message'].strip()
                    for entry in health_data.get('detail', [])
                    if entry.get('message', '').strip()
                ]
                if osd_details:
                    msg = f"{msg}. Affected OSDs: {', '.join(osd_details)}"

            detail_messages = [{'message': msg}] if msg else []

        if not detail_messages:
            return

        for detail_entry in detail_messages:
            message = detail_entry.get('message', '')
            if not message:
                continue

            try:
                self.metrics['health_detail'].set(
                    1,
                    (
                        health_check,
                        str(severity),
                        str(message)
                    )
                )
            except Exception as e:
                self.log.error(f"Failed to process {health_check} message '{message}': {e}")

    @profile_method()
    def get_health(self) -> None:

        def _get_value(message: str, delim: str = ' ', word_pos: int = 0) -> Tuple[int, int]:
            """Extract value from message (default is 1st field)"""
            v_str = message.split(delim)[word_pos]
            if v_str.isdigit():
                return int(v_str), 0
            return 0, 1

        health = json.loads(self.get('health')['json'])
        # set overall health
        self.metrics['health_status'].set(
            health_status_to_number(health['status'])
        )

        # Examine the health to see if any health checks triggered need to
        # become a specific metric with a value from the health detail
        active_healthchecks = health.get('checks', {})
        active_names = active_healthchecks.keys()

        for check in HEALTH_CHECKS:
            path = 'healthcheck_{}'.format(check.name.lower())

            if path in self.metrics:

                if check.name in active_names:
                    check_data = active_healthchecks[check.name]
                    message = check_data['summary'].get('message', '')
                    v, err = 0, 0

                    if check.name == "SLOW_OPS":
                        # 42 slow ops, oldest one blocked for 12 sec, daemons [osd.0, osd.3] have
                        # slow ops.
                        v, err = _get_value(message)

                    if err:
                        self.log.error(
                            "healthcheck %s message format is incompatible and has been dropped",
                            check.name)
                        # drop the metric, so it's no longer emitted
                        del self.metrics[path]
                        continue
                    else:
                        self.metrics[path].set(v)
                else:
                    # health check is not active, so give it a default of 0
                    self.metrics[path].set(0)

        for health_check in HEALTH_CHECKS_WITH_MESSAGE:
            if health_check in active_names:
                self._process_health_checks_with_message(health_check, active_healthchecks[health_check])

        self.health_history.check(health)

        for name, info in self.health_history.healthcheck.items():
            # These health checks are handled separately to expose message details.
            if name in HEALTH_CHECKS_WITH_MESSAGE:
                continue
            v = 1 if info.active else 0
            self.metrics['health_detail'].set(
                v, (
                    name,
                    str(info.severity),
                    '')
            )

    @profile_method()
    def get_pool_stats(self) -> None:
        # retrieve pool stats to provide per pool recovery metrics
        # (osd_pool_stats moved to mgr in Mimic)
        pstats = self.get('osd_pool_stats')
        for pool in pstats['pool_stats']:
            for stat in OSD_POOL_STATS:
                self.metrics['pool_{}'.format(stat)].set(
                    pool['recovery_rate'].get(stat, 0),
                    (pool['pool_id'],)
                )

    @profile_method()
    def set_cephadm_daemon_status_metrics(self) -> None:
        try:
            daemons = raise_if_exception(self.list_daemons())
            for daemon in daemons:
                service_type = getattr(daemon, 'daemon_type', '')
                daemon_name = getattr(daemon, 'daemon_name', '')
                hostname = str(getattr(daemon, 'hostname', ''))
                status = getattr(daemon, 'status', '')
                service_name_attr = getattr(daemon, 'service_name', '')
                service_name = service_name_attr() if callable(service_name_attr) else str(service_name_attr)

                self.metrics['cephadm_daemon_status'].set(
                    int(status),
                    (
                        service_type,
                        daemon_name,
                        hostname,
                        service_name,
                    )
                )
        except Exception as e:
            self.log.error(f"Failed to collect cephadm daemon status: {e}")

    @profile_method()
    def get_df(self) -> None:
        # maybe get the to-be-exported metrics from a config?
        df = self.get('df')
        for stat in DF_CLUSTER:
            self.metrics['cluster_{}'.format(stat)].set(df['stats'][stat])
            for device_class in df['stats_by_class']:
                self.metrics['cluster_by_class_{}'.format(stat)].set(
                    df['stats_by_class'][device_class][stat], (device_class,))

        for pool in df['pools']:
            for stat in DF_POOL:
                self.metrics['pool_{}'.format(stat)].set(
                    pool['stats'][stat],
                    (pool['id'],)
                )

    @profile_method()
    def get_osd_blocklisted_entries(self) -> None:
        ret, out, err = self.mon_command({
            'prefix': 'osd blocklist ls',
            'format': 'json'
        })

        try:
            parsed_data = json.loads(out)
            blocklist_count = len(parsed_data.get('blocklist', [])) + \
                len(parsed_data.get('range_blocklist', []))
        except json.JSONDecodeError:
            # Fallback for older Ceph monitor versions
            blocklist_entries = err.split(' ')
            blocklist_count = int(blocklist_entries[1])

        for stat in OSD_BLOCKLIST:
            self.metrics['cluster_{}'.format(stat)].set(int(blocklist_count))

    @profile_method()
    def get_fs(self) -> None:
        fs_map = self.get('fs_map')
        servers = self.get_service_list()
        self.log.debug('standbys: {}'.format(fs_map['standbys']))
        # export standby mds metadata, default standby fs_id is '-1'
        for standby in fs_map['standbys']:
            id_ = standby['name']
            host, version, _ = servers.get((id_, 'mds'), ('', '', ''))
            addr, rank = standby['addr'], standby['rank']
            self.metrics['mds_metadata'].set(1, (
                'mds.{}'.format(id_), '-1',
                cast(str, host),
                cast(str, addr),
                cast(str, rank),
                cast(str, version)
            ))
        for fs in fs_map['filesystems']:
            # collect fs metadata
            data_pools = ",".join([str(pool)
                                   for pool in fs['mdsmap']['data_pools']])
            self.metrics['fs_metadata'].set(1, (
                data_pools,
                fs['id'],
                fs['mdsmap']['metadata_pool'],
                fs['mdsmap']['fs_name']
            ))
            self.log.debug('mdsmap: {}'.format(fs['mdsmap']))
            for gid, daemon in fs['mdsmap']['info'].items():
                id_ = daemon['name']
                host, version, _ = servers.get((id_, 'mds'), ('', '', ''))
                self.metrics['mds_metadata'].set(1, (
                    'mds.{}'.format(id_), fs['id'],
                    host, daemon['addr'],
                    daemon['rank'], version
                ))

    @profile_method()
    def get_quorum_status(self) -> None:
        mon_status = json.loads(self.get('mon_status')['json'])
        servers = self.get_service_list()
        for mon in mon_status['monmap']['mons']:
            rank = mon['rank']
            id_ = mon['name']
            mon_version = servers.get((id_, 'mon'), ('', '', ''))
            self.metrics['mon_metadata'].set(1, (
                'mon.{}'.format(id_), mon_version[0],
                mon['public_addr'].rsplit(':', 1)[0], rank,
                mon_version[1]
            ))
            in_quorum = int(rank in mon_status['quorum'])
            self.metrics['mon_quorum_status'].set(in_quorum, (
                'mon.{}'.format(id_),
            ))

    @profile_method()
    def get_mgr_status(self) -> None:
        mgr_map = self.get('mgr_map')
        servers = self.get_service_list()

        active = mgr_map['active_name']
        standbys = [s.get('name') for s in mgr_map['standbys']]

        all_mgrs = list(standbys)
        all_mgrs.append(active)

        all_modules = {module.get('name'): module.get('can_run')
                       for module in mgr_map['available_modules']}

        for mgr in all_mgrs:
            host, version, _ = servers.get((mgr, 'mgr'), ('', '', ''))
            if mgr == active:
                _state = 1
            else:
                _state = 0

            self.metrics['mgr_metadata'].set(1, (
                f'mgr.{mgr}', host, version
            ))
            self.metrics['mgr_status'].set(_state, (
                f'mgr.{mgr}',))
        always_on_modules = mgr_map['always_on_modules'].get(self.release_name, [])
        active_modules = list(always_on_modules)
        active_modules.extend(mgr_map['modules'])

        for mod_name in all_modules.keys():

            if mod_name in always_on_modules:
                _state = 2
            elif mod_name in active_modules:
                _state = 1
            else:
                _state = 0

            _can_run = 1 if all_modules[mod_name] else 0
            self.metrics['mgr_module_status'].set(_state, (mod_name,))
            self.metrics['mgr_module_can_run'].set(_can_run, (mod_name,))

    @profile_method()
    def get_pg_status(self) -> None:

        pg_summary = self.get('pg_summary')

        for pool in pg_summary['by_pool']:
            num_by_state: DefaultDict[str, int] = defaultdict(int)
            for state in PG_STATES:
                num_by_state[state] = 0

            for state_name, count in pg_summary['by_pool'][pool].items():
                for state in state_name.split('+'):
                    num_by_state[state] += count
                num_by_state['total'] += count

            for state, num in num_by_state.items():
                try:
                    self.metrics["pg_{}".format(state)].set(num, (pool,))
                except KeyError:
                    self.log.warning("skipping pg in unknown state {}".format(state))

    @profile_method()
    def get_osd_stats(self) -> None:
        osd_stats = self.get('osd_stats')
        for osd in osd_stats['osd_stats']:
            id_ = osd['osd']
            for stat in OSD_STATS:
                val = osd['perf_stat'][stat]
                self.metrics['osd_{}'.format(stat)].set(val, (
                    'osd.{}'.format(id_),
                ))

    def get_rgw_zone_ids(self) -> Dict[str, str]:
        """
        Map RGW daemons to the zone id they registered in the service map.
        Keyed both by service map id (gid) and by daemon name (metadata 'id'),
        since the instance_id label is derived from either of them.
        """
        zone_ids: Dict[str, str] = {}
        service_map = self.get('service_map')
        daemons = service_map.get('services', {}).get('rgw', {}).get('daemons', {})
        for gid, daemon in daemons.items():
            if not isinstance(daemon, dict):
                continue
            metadata = daemon.get('metadata', {})
            zone_id = metadata.get('zone_id', '')
            zone_ids[str(gid)] = zone_id
            if metadata.get('id'):
                zone_ids[metadata['id']] = zone_id
        return zone_ids

    def get_service_list(self) -> Dict[Tuple[str, str], Tuple[str, str, str]]:
        ret = {}
        for server in self.list_servers():
            host = cast(str, server.get('hostname', ''))
            for service in cast(List[ServiceInfoT], server.get('services', [])):
                ret.update({(service['id'], service['type']): (host,
                                                               service.get('ceph_version', 'unknown'),
                                                               service.get('name', ''))})
        return ret

    @profile_method()
    def get_metadata_and_osd_status(self) -> None:
        osd_map = self.get('osd_map')

        cluster_nearfull_ratio = osd_map.get('nearfull_ratio', None)
        cluster_full_ratio = osd_map.get('full_ratio', None)
        if cluster_nearfull_ratio is not None:
            self.metrics['osd_nearfull_ratio'].set(cluster_nearfull_ratio, ('cluster',))
        if cluster_full_ratio is not None:
            self.metrics['osd_full_ratio'].set(cluster_full_ratio, ('cluster',))

        osd_flags = osd_map['flags'].split(',')
        for flag in OSD_FLAGS:
            self.metrics['osd_flag_{}'.format(flag)].set(
                int(flag in osd_flags)
            )

        osd_map_crush = self.get('osd_map_crush')
        self.get_osd_crush_location(osd_map, osd_map_crush)

        osd_devices = osd_map_crush['devices']
        servers = self.get_service_list()
        for osd in osd_map['osds']:
            # id can be used to link osd metrics and metadata
            id_ = osd['osd']
            # collect osd metadata
            p_addr = osd['public_addr'].rsplit(':', 1)[0]
            c_addr = osd['cluster_addr'].rsplit(':', 1)[0]
            if p_addr == "-" or c_addr == "-":
                self.log.info(
                    "Missing address metadata for osd {0}, skipping occupation"
                    " and metadata records for this osd".format(id_)
                )
                continue

            dev_class = None
            for osd_device in osd_devices:
                if osd_device['id'] == id_:
                    dev_class = osd_device.get('class', '')
                    break

            if dev_class is None:
                self.log.info("OSD {0} is missing from CRUSH map, "
                              "skipping output".format(id_))
                continue

            osd_version = servers.get((str(id_), 'osd'), ('', '', ''))

            # collect disk occupation metadata
            osd_metadata = self.get_metadata("osd", str(id_))
            if osd_metadata is None:
                continue

            obj_store = osd_metadata.get('osd_objectstore', '')
            f_iface = osd_metadata.get('front_iface', '')
            b_iface = osd_metadata.get('back_iface', '')
            bs_min_alloc = osd_metadata.get('bluestore_min_alloc_size', '')
            bs_dedicated_db = osd_metadata.get('bluestore_dedicated_db', '')
            bs_dedicated_wal = osd_metadata.get('bluestore_dedicated_wal', '')
            c_version_created = osd_metadata.get('ceph_version_when_created', '')
            c_created_at = osd_metadata.get('created_at', '')

            self.metrics['osd_metadata'].set(1, (
                b_iface,
                'osd.{}'.format(id_),
                c_addr,
                dev_class,
                f_iface,
                osd_version[0],
                obj_store,
                p_addr,
                osd_version[1],
                bs_min_alloc,
                bs_dedicated_db,
                bs_dedicated_wal,
                c_version_created,
                c_created_at
            ))

            # collect osd status
            for state in OSD_STATUS:
                status = osd[state]
                self.metrics['osd_{}'.format(state)].set(status, (
                    'osd.{}'.format(id_),
                ))

            osd_dev_node = None
            osd_wal_dev_node = ''
            osd_db_dev_node = ''
            if obj_store == "filestore":
                # collect filestore backend device
                osd_dev_node = osd_metadata.get(
                    'backend_filestore_dev_node', None)
                # collect filestore journal device
                osd_wal_dev_node = osd_metadata.get('osd_journal', '')
                osd_db_dev_node = ''
            elif obj_store == "bluestore":
                # collect bluestore backend device
                osd_dev_node = osd_metadata.get(
                    'bluestore_bdev_dev_node', None)
                # collect bluestore wal backend
                osd_wal_dev_node = osd_metadata.get('bluefs_wal_dev_node', '')
                # collect bluestore db backend
                osd_db_dev_node = osd_metadata.get('bluefs_db_dev_node', '')
            if osd_dev_node and osd_dev_node == "unknown":
                osd_dev_node = None

            # fetch the devices and ids (vendor, model, serial) from the
            # osd_metadata
            osd_devs = osd_metadata.get('devices', '') or 'N/A'
            osd_dev_ids = osd_metadata.get('device_ids', '') or 'N/A'

            osd_hostname = osd_metadata.get('hostname', None)
            if osd_dev_node and osd_hostname:
                self.log.debug("Got dev for osd {0}: {1}/{2}".format(
                    id_, osd_hostname, osd_dev_node))
                self.metrics['disk_occupation'].set(1, (
                    "osd.{0}".format(id_),
                    osd_dev_node,
                    osd_db_dev_node,
                    osd_wal_dev_node,
                    osd_hostname,
                    osd_devs,
                    osd_dev_ids,
                ))
            else:
                self.log.info("Missing dev node metadata for osd {0}, skipping "
                              "occupation record for this osd".format(id_))

        if 'disk_occupation' in self.metrics:
            try:
                self.metrics['disk_occupation_human'] = \
                    self.metrics['disk_occupation'].group_by(
                        ['device', 'instance'],
                        {'ceph_daemon': lambda daemons: ', '.join(daemons)},
                        name='disk_occupation_human',
                )
            except Exception as e:
                self.log.error(e)

        ec_profiles = osd_map.get('erasure_code_profiles', {})

        def _get_pool_info(pool: Dict[str, Any]) -> Tuple[str, str]:
            pool_type = 'unknown'
            description = 'unknown'

            if pool['type'] == 1:
                pool_type = "replicated"
                description = f"replica:{pool['size']}"
            elif pool['type'] == 3:
                pool_type = "erasure"
                name = pool.get('erasure_code_profile', '')
                profile = ec_profiles.get(name, {})
                if profile:
                    description = f"ec:{profile['k']}+{profile['m']}"
                else:
                    description = "ec:unknown"

            return pool_type, description

        for pool in osd_map['pools']:

            compression_mode = 'none'
            pool_type, pool_description = _get_pool_info(pool)

            if 'options' in pool:
                compression_mode = pool['options'].get('compression_mode', 'none')

            application_metadata = pool.get('application_metadata', {})
            application_metadata_str = ', '.join(StorageType[k].value
                                                 if k in StorageType.__members__ else str(k)
                                                 for k in application_metadata
                                                 )
            self.metrics['pool_metadata'].set(
                1, (
                    pool['pool'],
                    pool['pool_name'],
                    pool_type,
                    pool_description,
                    compression_mode,
                    application_metadata_str,
                ),
            )

        # Populate other servers metadata
        # If orchestrator is available and ceph-exporter is running modify rgw instance id
        # to match the one from exporter
        modify_instance_id = self.orch_is_available() and self.get_module_option('exclude_perf_counters')
        rgw_zone_ids = self.get_rgw_zone_ids()
        if modify_instance_id:
            daemons = raise_if_exception(self.list_daemons(daemon_type='rgw'))
            for daemon in daemons:
                if daemon.daemon_id and '.' in daemon.daemon_id:
                    instance_id = daemon.daemon_id.split(".")[2]
                else:
                    instance_id = daemon.daemon_id if daemon.daemon_id else ""
                self.metrics['rgw_metadata'].set(1,
                                                 (f"{daemon.daemon_type}.{daemon.daemon_id}",
                                                  str(daemon.hostname),
                                                  str(daemon.version),
                                                  instance_id,
                                                  rgw_zone_ids.get(daemon.daemon_id or '', '')))
        for key, value in servers.items():
            service_id, service_type = key
            if service_type == 'rgw' and not modify_instance_id:
                hostname, version, name = value
                self.metrics['rgw_metadata'].set(
                    1,
                    ('{}.{}'.format(service_type, name),
                     hostname, version, service_id,
                     rgw_zone_ids.get(service_id, ''))
                )
            elif service_type == 'rbd-mirror':
                mirror_metadata = self.get_metadata('rbd-mirror', service_id)
                if mirror_metadata is None:
                    continue
                mirror_metadata['ceph_daemon'] = '{}.{}'.format(service_type,
                                                                service_id)
                rbd_mirror_metadata = cast(LabelValues,
                                           (mirror_metadata.get(k, '')
                                            for k in RBD_MIRROR_METADATA))
                self.metrics['rbd_mirror_metadata'].set(
                    1, rbd_mirror_metadata
                )
        try:
            rbd = RBD()
            for pool in osd_map['pools']:
                pool_id = pool['pool']
                pool_name = pool['pool_name']
                if 'rbd' in pool.get('application_metadata', {}):
                    with self.rados.open_ioctx(pool_name) as ioctx:
                        for image_meta in rbd.list2(ioctx):
                            image_name = image_meta['name']
                            self.metrics['rbd_image_metadata'].set(
                                1, (str(pool_id), image_name)
                            )
        except Exception as e:
            self.log.error(f"Failed to collect RBD image metadata: {e}")

    def get_osd_crush_location(self, osd_map: Dict[str, Any],
                               osd_map_crush: Dict[str, Any]) -> None:
        """
        Export one series per OSD in the OSD map, labeled with the bucket of
        each CRUSH type above it, so that any series with a ceph_daemon
        label can be joined to its location. Down, out, and unplaced OSDs
        are included, so that such a join never drops an OSD. A failure is
        logged and leaves the metric without samples, so that the other
        metrics are still collected.
        """
        try:
            types = crush_location_labels(osd_map_crush)
            osd_ids = [osd['osd'] for osd in osd_map['osds']]
            locations = crush_locations(osd_map_crush, osd_ids)
        except Exception as e:
            self.log.error(f'Failed to collect OSD CRUSH locations: {e}')
            return
        static = self.metrics['osd_crush_location']
        metric = Metric(static.mtype, static.name, static.desc,
                        ('ceph_daemon',) + tuple(label for _, label in types))
        for osd_id in osd_ids:
            location = locations[osd_id]
            metric.set(1, ('osd.{}'.format(osd_id),)
                       + tuple(location.get(type_id, '') for type_id, _ in types))
        self.metrics['osd_crush_location'] = metric

    @profile_method()
    def get_num_objects(self) -> None:
        pg_sum = self.get('pg_summary')['pg_stats_sum']['stat_sum']
        for obj in NUM_OBJECTS:
            stat = 'num_objects_{}'.format(obj)
            self.metrics[stat].set(pg_sum[stat])

    @profile_method()
    def get_rbd_stats(self) -> None:
        # Per RBD image stats is collected by registering a dynamic osd perf
        # stats query that tells OSDs to group stats for requests associated
        # with RBD objects by pool, namespace, and image id, which are
        # extracted from the request object names or other attributes.
        # The RBD object names have the following prefixes:
        #   - rbd_data.{image_id}. (data stored in the same pool as metadata)
        #   - rbd_data.{pool_id}.{image_id}. (data stored in a dedicated data pool)
        #   - journal_data.{pool_id}.{image_id}. (journal if journaling is enabled)
        # The pool_id in the object name is the id of the pool with the image
        # metdata, and should be used in the image spec. If there is no pool_id
        # in the object name, the image pool is the pool where the object is
        # located.

        # Parse rbd_stats_pools option, which is a comma or space separated
        # list of pool[/namespace] entries. If no namespace is specifed the
        # stats are collected for every namespace in the pool. The wildcard
        # '*' can be used to indicate all pools or namespaces
        pools_string = cast(str, self.get_localized_module_option('rbd_stats_pools'))
        pool_keys = set()
        osd_map = self.get('osd_map')
        rbd_pools = [pool['pool_name'] for pool in osd_map['pools']
                     if 'rbd' in pool.get('application_metadata', {})]
        for x in re.split(r'[\s,]+', pools_string):
            if not x:
                continue

            s = x.split('/', 2)
            pool_name = s[0]
            namespace_name = None
            if len(s) == 2:
                namespace_name = s[1]

            if pool_name == "*":
                # collect for all pools
                for pool in rbd_pools:
                    pool_keys.add((pool, namespace_name))
            else:
                if pool_name in rbd_pools:
                    pool_keys.add((pool_name, namespace_name))  # avoids adding deleted pool

        pools = {}  # type: Dict[str, Set[str]]
        for pool_key in pool_keys:
            pool_name = pool_key[0]
            namespace_name = pool_key[1]
            if not namespace_name or namespace_name == "*":
                # empty set means collect for all namespaces
                pools[pool_name] = set()
                continue

            if pool_name not in pools:
                pools[pool_name] = set()
            elif not pools[pool_name]:
                continue
            pools[pool_name].add(namespace_name)

        rbd_stats_pools = {}
        for pool_id in list(self.rbd_stats['pools']):
            name = self.rbd_stats['pools'][pool_id]['name']
            if name not in pools:
                del self.rbd_stats['pools'][pool_id]
            else:
                rbd_stats_pools[name] = \
                    self.rbd_stats['pools'][pool_id]['ns_names']

        pools_refreshed = False
        if pools:
            next_refresh = self.rbd_stats['pools_refresh_time'] + \
                self.get_localized_module_option(
                'rbd_stats_pools_refresh_interval', 300)
            if rbd_stats_pools != pools or time.time() >= next_refresh:
                self.refresh_rbd_stats_pools(pools)
                pools_refreshed = True

        pool_ids = list(self.rbd_stats['pools'])
        pool_ids.sort()
        pool_id_regex = '^(' + '|'.join([str(x) for x in pool_ids]) + ')$'

        nspace_names = []
        for pool_id, pool in self.rbd_stats['pools'].items():
            if pool['ns_names']:
                nspace_names.extend(pool['ns_names'])
            else:
                nspace_names = []
                break
        if nspace_names:
            namespace_regex = '^(' + \
                              "|".join([re.escape(x)
                                        for x in set(nspace_names)]) + ')$'
        else:
            namespace_regex = '^(.*)$'

        if ('query' in self.rbd_stats
            and (pool_id_regex != self.rbd_stats['query']['key_descriptor'][0]['regex']
                 or namespace_regex != self.rbd_stats['query']['key_descriptor'][1]['regex'])):
            self.remove_osd_perf_query(self.rbd_stats['query_id'])
            del self.rbd_stats['query_id']
            del self.rbd_stats['query']

        if not self.rbd_stats['pools']:
            return

        counters_info = self.rbd_stats['counters_info']

        if 'query_id' not in self.rbd_stats:
            query = {
                'key_descriptor': [
                    {'type': 'pool_id', 'regex': pool_id_regex},
                    {'type': 'namespace', 'regex': namespace_regex},
                    {'type': 'object_name',
                     'regex': r'^(?:rbd|journal)_data\.(?:([0-9]+)\.)?([^.]+)\.'},
                ],
                'performance_counter_descriptors': list(counters_info),
            }
            query_id = self.add_osd_perf_query(query)
            if query_id is None:
                self.log.error('failed to add query %s' % query)
                return
            self.rbd_stats['query'] = query
            self.rbd_stats['query_id'] = query_id

        res = self.get_osd_perf_counters(self.rbd_stats['query_id'])
        assert res
        for c in res['counters']:
            # if the pool id is not found in the object name use id of the
            # pool where the object is located
            if c['k'][2][0]:
                pool_id = int(c['k'][2][0])
            else:
                pool_id = int(c['k'][0][0])
            if pool_id not in self.rbd_stats['pools'] and not pools_refreshed:
                self.refresh_rbd_stats_pools(pools)
                pools_refreshed = True
            if pool_id not in self.rbd_stats['pools']:
                continue
            pool = self.rbd_stats['pools'][pool_id]
            nspace_name = c['k'][1][0]
            if nspace_name not in pool['images']:
                continue
            image_id = c['k'][2][1]
            if image_id not in pool['images'][nspace_name] and \
               not pools_refreshed:
                self.refresh_rbd_stats_pools(pools)
                pool = self.rbd_stats['pools'][pool_id]
                pools_refreshed = True
            if image_id not in pool['images'][nspace_name]:
                continue
            counters = pool['images'][nspace_name][image_id]['c']
            for i in range(len(c['c'])):
                counters[i][0] += c['c'][i][0]
                counters[i][1] += c['c'][i][1]

        label_names = ("pool", "namespace", "image")
        for pool_id, pool in self.rbd_stats['pools'].items():
            pool_name = pool['name']
            for nspace_name, images in pool['images'].items():
                for image_id in images:
                    image_name = images[image_id]['n']
                    counters = images[image_id]['c']
                    i = 0
                    for key in counters_info:
                        counter_info = counters_info[key]
                        stattype = self._stattype_to_str(counter_info['type'])
                        labels = (pool_name, nspace_name, image_name)
                        if counter_info['type'] == self.PERFCOUNTER_COUNTER:
                            path = 'rbd_' + key
                            if path not in self.metrics:
                                self.metrics[path] = Metric(
                                    stattype,
                                    path,
                                    counter_info['desc'],
                                    label_names,
                                )
                            self.metrics[path].set(counters[i][0], labels)
                        elif counter_info['type'] == self.PERFCOUNTER_LONGRUNAVG:
                            path = 'rbd_' + key + '_sum'
                            if path not in self.metrics:
                                self.metrics[path] = Metric(
                                    stattype,
                                    path,
                                    counter_info['desc'] + ' Total',
                                    label_names,
                                )
                            self.metrics[path].set(counters[i][0], labels)
                            path = 'rbd_' + key + '_count'
                            if path not in self.metrics:
                                self.metrics[path] = Metric(
                                    'counter',
                                    path,
                                    counter_info['desc'] + ' Count',
                                    label_names,
                                )
                            self.metrics[path].set(counters[i][1], labels)
                        i += 1

    def refresh_rbd_stats_pools(self, pools: Dict[str, Set[str]]) -> None:
        self.log.debug('refreshing rbd pools %s' % (pools))

        rbd = RBD()
        counters_info = self.rbd_stats['counters_info']
        for pool_name, cfg_ns_names in pools.items():
            try:
                pool_id = self.rados.pool_lookup(pool_name)
                with self.rados.open_ioctx(pool_name) as ioctx:
                    if pool_id not in self.rbd_stats['pools']:
                        self.rbd_stats['pools'][pool_id] = {'images': {}}
                    pool = self.rbd_stats['pools'][pool_id]
                    pool['name'] = pool_name
                    pool['ns_names'] = cfg_ns_names
                    if cfg_ns_names:
                        nspace_names = list(cfg_ns_names)
                    else:
                        nspace_names = [''] + rbd.namespace_list(ioctx)
                    for nspace_name in pool['images']:
                        if nspace_name not in nspace_names:
                            del pool['images'][nspace_name]
                    for nspace_name in nspace_names:
                        if nspace_name and\
                           not rbd.namespace_exists(ioctx, nspace_name):
                            self.log.debug('unknown namespace %s for pool %s' %
                                           (nspace_name, pool_name))
                            continue
                        ioctx.set_namespace(nspace_name)
                        if nspace_name not in pool['images']:
                            pool['images'][nspace_name] = {}
                        namespace = pool['images'][nspace_name]
                        images = {}
                        for image_meta in RBD().list2(ioctx):
                            image = {'n': image_meta['name']}
                            image_id = image_meta['id']
                            if image_id in namespace:
                                image['c'] = namespace[image_id]['c']
                            else:
                                image['c'] = [[0, 0] for x in counters_info]
                            images[image_id] = image
                        pool['images'][nspace_name] = images
            except Exception as e:
                self.log.error('failed listing pool %s: %s' % (pool_name, e))
        self.rbd_stats['pools_refresh_time'] = time.time()

    def shutdown_rbd_stats(self) -> None:
        if 'query_id' in self.rbd_stats:
            self.remove_osd_perf_query(self.rbd_stats['query_id'])
            del self.rbd_stats['query_id']
            del self.rbd_stats['query']
        self.rbd_stats['pools'].clear()

    def add_fixed_name_metrics(self) -> None:
        """
        Add fixed name metrics from existing ones that have details in their names
        that should be in labels (not in name).
        For backward compatibility, a new fixed name metric is created (instead of replacing)
        and details are put in new labels.
        Intended for RGW sync perf. counters but extendable as required.
        See: https://tracker.ceph.com/issues/45311
        """
        new_metrics = {}
        for metric_path, metrics in self.metrics.items():
            # Address RGW sync perf. counters. Zone names may contain
            # characters such as hyphens and underscores.
            match = re.match(r'^data-sync-from-(.+)\.(\w+)$', metric_path)
            if match:
                zone_name = match.group(1)
                counter_name = match.group(2)
                new_path = 'data-sync-from-zone.' + counter_name
                if new_path not in new_metrics:
                    new_metrics[new_path] = Metric(
                        metrics.mtype,
                        new_path,
                        metrics.desc,
                        cast(LabelValues, metrics.labelnames) + ('source_zone',)
                    )
                for label_values, value in metrics.value.items():
                    new_metrics[new_path].set(value, label_values + (zone_name,))

        self.metrics.update(new_metrics)

    def get_collect_time_metrics(self) -> None:
        sum_metric = self.metrics.get('prometheus_collect_duration_seconds_sum')
        count_metric = self.metrics.get('prometheus_collect_duration_seconds_count')
        if sum_metric is None:
            sum_metric = MetricCounter(
                'prometheus_collect_duration_seconds_sum',
                'The sum of seconds took to collect all metrics of this exporter',
                ('method',))
            self.metrics['prometheus_collect_duration_seconds_sum'] = sum_metric
        if count_metric is None:
            count_metric = MetricCounter(
                'prometheus_collect_duration_seconds_count',
                'The amount of metrics gathered for this exporter',
                ('method',))
            self.metrics['prometheus_collect_duration_seconds_count'] = count_metric

        # Collect all timing data and make it available as metric, excluding the
        # `collect` method because it has not finished at this point and hence
        # there's no `_execution_duration` attribute to be found. The
        # `_execution_duration` attribute is added by the `profile_method`
        # decorator.
        for method_name, method in Module.__dict__.items():
            duration = getattr(method, '_execution_duration', None)
            if duration is not None:
                cast(MetricCounter, sum_metric).add(duration, (method_name,))
                cast(MetricCounter, count_metric).add(1, (method_name,))

    @profile_method()
    def get_pool_repaired_objects(self) -> None:
        stats = self.get('pool_stats')
        for pool in stats['pool_stats']:
            path = 'pool_objects_repaired'
            self.metrics[path].set(pool['stat_sum']['num_objects_repaired'],
                                   labelvalues=(pool['poolid'],))

    @profile_method()
    def get_all_daemon_health_metrics(self) -> None:
        daemon_metrics = self.get_daemon_health_metrics()
        for daemon_name, health_metrics in daemon_metrics.items():
            for health_metric in health_metrics:
                path = 'daemon_health_metrics'
                self.metrics[path].set(health_metric['value'], labelvalues=(
                    health_metric['type'], daemon_name,))

    @profile_method()
    def get_perf_counters(self) -> None:
        """
        Get the perf counters for all daemons
        """
        for daemon, counters in self.get_unlabeled_perf_counters().items():
            for path, counter_info in counters.items():
                # Skip histograms, they are represented by long running avgs
                stattype = self._stattype_to_str(counter_info['type'])
                if not stattype or stattype == 'histogram':
                    self.log.debug('ignoring %s, type %s' % (path, stattype))
                    continue

                path, label_names, labels = self._perfpath_to_path_labels(
                    daemon, path)

                # Get the value of the counter
                value = self._perfvalue_to_value(
                    counter_info['type'], counter_info['value'])

                # Represent the long running avgs as sum/count pairs
                if counter_info['type'] & self.PERFCOUNTER_LONGRUNAVG:
                    _path = path + '_sum'
                    if _path not in self.metrics:
                        self.metrics[_path] = Metric(
                            stattype,
                            _path,
                            counter_info['description'] + ' Total',
                            label_names,
                        )
                    self.metrics[_path].set(value, labels)
                    _path = path + '_count'
                    if _path not in self.metrics:
                        self.metrics[_path] = Metric(
                            'counter',
                            _path,
                            counter_info['description'] + ' Count',
                            label_names,
                        )
                    self.metrics[_path].set(counter_info['count'], labels,)
                else:
                    if path not in self.metrics:
                        self.metrics[path] = Metric(
                            stattype,
                            path,
                            counter_info['description'],
                            label_names,
                        )
                    self.metrics[path].set(value, labels)
        self.add_fixed_name_metrics()

    @profile_method()
    def get_smb_metadata(self) -> None:
        try:
            mgr_map = self.get('mgr_map')
            enabled_modules = mgr_map['modules']
            if 'smb' not in enabled_modules:
                self.log.debug("SMB module is not enabled, skipping SMB metadata collection")
                return

            if not self.available()[0]:
                self.log.debug("Orchestrator not available")
                return

            try:
                if not self.remote('smb', 'db_ready'):
                    self.log.debug(
                        "SMB DB not ready, skipping SMB metadata collection"
                    )
                    return
            except Exception as e:
                self.log.debug(f"SMB DB readiness check failed: {str(e)}")
                return

            smb_version = ""

            try:
                daemons = raise_if_exception(self.list_daemons(daemon_type='smb'))
                if daemons:
                    smb_version = str(daemons[0].version)
            except Exception as e:
                self.log.error(f"Failed to get SMB daemons: {str(e)}")
                return

            ret, out, err = self.mon_command({
                'prefix': 'smb show',
                'format': 'json'
            })
            if ret != 0:
                self.log.error(f"Failed to get SMB info: {err}")
                return

            try:
                smb_data = json.loads(out)

                self.log.info("Processing SMB share resource")
                for resource in smb_data.get('resources', []):
                    if resource.get('resource_type') == 'ceph.smb.share':
                        cluster_id = resource.get('cluster_id')
                        if not cluster_id:
                            self.log.debug("Skipping share with missing cluster_id")
                            continue

                        share_id = resource.get('share_id', '')
                        self.log.debug(f"Processing SMB share resource: {share_id} in cluster {cluster_id}")
                        cephfs = resource.get('cephfs', {})
                        cephfs_volume = cephfs.get('volume', '')
                        cephfs_subvolumegroup = cephfs.get('subvolumegroup', '_nogroup')
                        cephfs_subvolume = cephfs.get('subvolume', '')
                        self.metrics['smb_metadata'].set(1, (
                            smb_version,
                            cephfs_volume,
                            cephfs_subvolumegroup,
                            cephfs_subvolume,
                            cluster_id,
                            share_id
                        ))
            except json.JSONDecodeError:
                self.log.error("Failed to decode SMB module output")
            except Exception as e:
                self.log.error(f"Error processing SMB metadata: {str(e)}")
        except Exception as e:
            self.log.error(f"Failed to get SMB metadata: {str(e)}")

    @staticmethod
    def _hw_status_value(status_val: Any, field: str) -> str:
        """Return the value of a Redfish Status field (e.g. state, health), 'unknown' if missing."""
        status = status_val if isinstance(status_val, dict) else {}
        return status.get(field, 'unknown')

    def _hw_get_health_value(
            self, status_val: Any, hostname: str = '',
            comp_id: str = '', category: str = ''
    ) -> Optional[int]:
        """Map a Redfish health status to a numeric value (-1=Unknown, 0=OK, 1=Warning, 2=Error)."""
        if isinstance(status_val, str):
            health_str = status_val
        else:
            health_str = self._hw_status_value(status_val, 'health')

        value = HEALTH_STATUS_MAP.get(health_str)
        if value is None:
            self.log.warning(
                f"node-proxy: unexpected health status "
                f"'{health_str}' for {category}/{comp_id} "
                f"on {hostname}, skipping"
            )
        return value

    def _hw_set_health_metric(
            self, status_val: Any, hostname: str,
            comp_id: str, category: str
    ) -> None:
        """Set hardware_status gauge for a single component.

        The value is the Redfish health, the Redfish state is exported as a label.
        """
        state = self._hw_status_value(status_val, 'state')
        health_value = self._hw_get_health_value(
            status_val, hostname, comp_id, category
        )
        if health_value is None:
            return
        self.metrics['hardware_status'].set(
            health_value, (hostname, comp_id, category, state)
        )

    def _hw_iter_components(
            self, status: Dict[str, Any], category: str
    ) -> Iterator[Tuple[str, Dict[str, Any]]]:
        """Yield (comp_id, comp_dict) pairs from nested status[category] dicts."""
        for components in status.get(category, {}).values():
            for comp_id, comp in components.items():
                if isinstance(comp, dict):
                    yield comp_id, comp

    def _hw_set_sensor_metric(
            self, comp: Dict[str, Any], comp_id: str,
            hostname: str, category: str, metric_key: str
    ) -> None:
        """Set sensor value (temperature/fan) and health gauges using the sensor name."""
        name = comp.get('name', comp_id)
        reading = comp.get('reading')
        if reading is not None and reading != 'unknown':
            try:
                self.metrics[metric_key].set(float(reading), (hostname, name))
            except (ValueError, TypeError):
                pass
        self._hw_set_health_metric(comp.get('status', {}), hostname, name, category)

    def _process_storage(self, status: Dict[str, Any], hostname: str) -> None:
        """Set storage capacity and health metrics per drive."""
        for device_id, device in self._hw_iter_components(status, 'storage'):
            capacity = device.get('capacity_bytes', 0)
            labels = (
                hostname,
                device_id,
                device.get('model', 'unknown'),
                device.get('protocol', 'unknown'),
                device.get('firmware_version', 'unknown'),
                device.get('slot', 'unknown'),
                device.get('serial_number', 'unknown')
            )
            self.metrics['hardware_storage_capacity_bytes'].set(capacity, labels)
            self._hw_set_health_metric(device.get('status', {}), hostname, device_id, 'storage')

    def _process_processors(self, status: Dict[str, Any], hostname: str) -> None:
        """Set CPU cores count and health metrics per processor."""
        for cpu_id, cpu in self._hw_iter_components(status, 'processors'):
            cores = cpu.get('total_cores', 0)
            labels = (
                hostname,
                cpu_id,
                cpu.get('manufacturer', 'unknown'),
                cpu.get('model', 'unknown'),
                cpu.get('total_threads', 'unknown')
            )
            self.metrics['hardware_cpu_cores'].set(cores, labels)
            self._hw_set_health_metric(cpu.get('status', {}), hostname, cpu_id, 'processors')

    def _process_memory(self, status: Dict[str, Any], hostname: str) -> None:
        """Set memory capacity (in bytes) and health metrics per DIMM."""
        for dimm_id, dimm in self._hw_iter_components(status, 'memory'):
            capacity_mib = dimm.get('capacity_mi_b', 0)
            capacity_bytes = capacity_mib * MIB_TO_BYTES
            labels = (
                hostname,
                dimm_id,
                dimm.get('memory_device_type', 'unknown'),
            )
            self.metrics['hardware_memory_capacity_bytes'].set(capacity_bytes, labels)
            self._hw_set_health_metric(dimm.get('status', {}), hostname, dimm_id, 'memory')

    def _process_power_network(self, status: Dict[str, Any], hostname: str) -> None:
        """Set health metrics for power and network"""
        for comp_id, comp in self._hw_iter_components(status, 'power'):
            name = comp.get('name', comp_id)
            self._hw_set_health_metric(comp.get('status', {}), hostname, name, 'power')
        for comp_id, comp in self._hw_iter_components(status, 'network'):
            self._hw_set_health_metric(comp.get('status', {}), hostname, comp_id, 'network')

    def _process_sensors(self, status: Dict[str, Any], hostname: str) -> None:
        """Set fan and temperature readings and health metrics"""
        for category, sensor in SENSOR_METRICS.items():
            for comp_id, comp in self._hw_iter_components(status, category):
                self._hw_set_sensor_metric(comp, comp_id, hostname, category, sensor.metric)

    def _process_firmware(self, hostname: str, data: Dict[str, Any]) -> None:
        """Set firmware info metrics (value=1) with version as label, skip unknown."""
        fw_data = data.get('firmware', data.get('firmwares', {}))
        for fw_id, fw_info in fw_data.items():
            component = fw_info.get('name', fw_id)
            version = fw_info.get('version', 'unknown')
            if version and version != 'unknown':
                labels = (hostname, component, str(version))
                self.metrics['hardware_firmware_info'].set(1, labels)

    @profile_method(True)
    def get_hardware_metrics(self) -> None:
        """Fetch node-proxy fullreport and export all hardware metrics."""
        if not self.orch_is_available():
            return

        # node-proxy is only implemented by the cephadm orchestrator backend.
        # Other backends (e.g. rook) report available() as True but don't
        # implement node_proxy_fullreport(), so calling it every scrape would
        # raise NotImplementedError on every invocation for no reason.
        #
        # Read the backend name directly from config instead of asking the
        # orchestrator module for it: orch_is_available() above already
        # makes that exact remote() call internally (via available()), so
        # a second self.remote() here would just repeat the same
        # dispatch_remote() round trip for no benefit.
        try:
            if self.get_module_option_ex('orchestrator', 'orchestrator') != 'cephadm':
                return
        except Exception as e:
            self.log.debug(f"Failed to determine orchestrator backend: {e}")
            return

        try:
            report = raise_if_exception(self.node_proxy_fullreport())
        except Exception as e:
            self.log.debug(f"node-proxy data not available: {e}")
            return

        for hostname, data in report.items():
            status = data.get('status', {})
            self._process_firmware(hostname, data)
            self._process_storage(status, hostname)
            self._process_processors(status, hostname)
            self._process_memory(status, hostname)
            self._process_power_network(status, hostname)
            self._process_sensors(status, hostname)

    @profile_method(True)
    def collect(self) -> str:
        # Clear the metrics before scraping
        for k in self.metrics.keys():
            self.metrics[k].clear()

        self.get_health()
        self.get_df()
        self.get_osd_blocklisted_entries()
        self.get_pool_stats()
        self.get_fs()
        self.get_osd_stats()
        self.get_quorum_status()
        self.get_mgr_status()
        self.get_metadata_and_osd_status()
        self.get_pg_status()
        self.get_pool_repaired_objects()
        self.get_num_objects()
        self.get_all_daemon_health_metrics()
        self.get_smb_metadata()
        self.get_hardware_metrics()
        self.set_cephadm_daemon_status_metrics()

        if not self.get_module_option('exclude_perf_counters'):
            self.get_perf_counters()
        self.get_rbd_stats()

        self.get_collect_time_metrics()

        # Return formatted metrics and clear no longer used data
        _metrics = [m.str_expfmt() for m in self.metrics.values()]
        for k in self.metrics.keys():
            self.metrics[k].clear()

        return ''.join(_metrics) + '\n'

    @PrometheusCLICommand.Read('prometheus file_sd_config')
    def get_file_sd_config(self) -> Tuple[int, str, str]:
        '''
        Return file_sd compatible prometheus config for mgr cluster
        '''
        servers = self.list_servers()
        targets = []
        for server in servers:
            hostname = server.get('hostname', '')
            for service in cast(List[ServiceInfoT], server.get('services', [])):
                if service['type'] != 'mgr':
                    continue
                id_ = service['id']
                use_ssl = self._get_module_option('ssl', False, id_)
                if use_ssl:
                    port = self._get_module_option('ssl_server_port', DEFAULT_SSL_PORT, id_)
                else:
                    port = self._get_module_option('server_port', DEFAULT_PORT, id_)
                targets.append(f'{hostname}:{port}')
        ret = [
            {
                "targets": targets,
                "labels": {}
            }
        ]
        return 0, json.dumps(ret), ""

    @PrometheusCLICommand.Write('prometheus set-ssl-certificate')
    def set_ssl_certificate(self, mgr_id: Optional[str] = None, inbuf: Optional[str] = None) -> Tuple[int, str, str]:
        if inbuf is None:
            return -errno.EINVAL, '', 'Please specify the certificate with "-i" option'
        if mgr_id is not None:
            self.set_store(_get_localized_key(mgr_id, 'crt'), inbuf)
        else:
            self.set_store('crt', inbuf)
        return 0, 'SSL certificate updated', ''

    @PrometheusCLICommand.Write('prometheus set-ssl-certificate-key')
    def set_ssl_certificate_key(self, mgr_id: Optional[str] = None, inbuf: Optional[str] = None) -> Tuple[int, str, str]:
        if inbuf is None:
            return -errno.EINVAL, '', 'Please specify the certificate key with "-i" option'
        if mgr_id is not None:
            self.set_store(_get_localized_key(mgr_id, 'key'), inbuf)
        else:
            self.set_store('key', inbuf)
        return 0, 'SSL certificate key updated', ''

    @PrometheusCLICommand.Write('prometheus clear-ssl-certificate')
    def clear_ssl_certificate(self, mgr_id: Optional[str] = None) -> Tuple[int, str, str]:
        if mgr_id is not None:
            self.set_store(_get_localized_key(mgr_id, 'crt'), None)
            self.set_store(_get_localized_key(mgr_id, 'key'), None)
        else:
            self.set_store('crt', None)
            self.set_store('key', None)
        return 0, 'SSL certificate and key cleared', ''

    def self_test(self) -> None:
        self.collect()
        self.get_file_sd_config()

    def configure(self) -> Tuple[Dict[str, Dict[str, Any]], Optional[Dict[str, str]], str]:
        cmd = {'prefix': 'orch get-security-config'}
        ret, out, _ = self.mon_command(cmd)

        if ret == 0 and out is not None:
            try:
                security_config = json.loads(out)
                if security_config.get('security_enabled', False):
                    return self.setup_tls_config()
            except Exception as e:
                self.log.exception(
                    'Failed to setup cephadm based secure monitoring stack: %s\n'
                    'Falling back to default configuration',
                    e
                )

        use_ssl = self.get_localized_module_option('ssl', False)
        if use_ssl:
            return self.setup_direct_tls_config()

        return self.setup_default_config()

    def get_cherrypy_config(self) -> Dict[str, Dict[str, Any]]:
        config = {
            '/': {
                'response.headers.server': 'Ceph-Prometheus',
                'tools.gzip.on': True,
                'tools.gzip.mime_types': [
                    'text/plain',
                    'text/html',
                    'application/json',
                ],
                'tools.gzip.compress_level': 6,
            }
        }
        return config

    def setup_default_config(self) -> Tuple[Dict[str, Dict[str, Any]], None, str]:
        return self.get_cherrypy_config(), None, 'http'

    def setup_direct_tls_config(self) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, Any], str]:
        ssl_info = _build_ssl_info(self)
        return self.get_cherrypy_config(), ssl_info, 'https'

    def setup_tls_config(self) -> Tuple[Dict[str, Dict[str, Any]], Optional[Dict[str, Any]], str]:
        # Temporarily disabling the verify function due to issues.
        # Please check verify_tls_files below to more information.
        # from mgr_util import verify_tls_files
        cmd = {'prefix': 'orch certmgr generate-certificates',
               'module_name': 'prometheus',
               'format': 'json'}
        ret, out, err = self.mon_command(cmd)
        if ret != 0:
            self.log.error(f'mon command to generate-certificates failed: {err}')
            return self.setup_default_config()
        elif not out or not out.strip():
            self.log.error('mon command to generate-certificates failed to generate certificates')
            return self.setup_default_config()

        cert_key = json.loads(out)
        self.cert_file = NamedTemporaryFile()
        self.cert_file.write(cert_key['cert'].encode('utf-8'))
        self.cert_file.flush()  # cert_tmp must not be gc'ed
        self.key_file = NamedTemporaryFile()
        self.key_file.write(cert_key['key'].encode('utf-8'))
        self.key_file.flush()  # pkey_tmp must not be gc'ed

        # Temporarily disabling the verify function due to issues:
        # See https://github.com/pyca/bcrypt/issues/694 for details.
        # Re-enable once the issue is resolved.
        # verify_tls_files(self.cert_file.name, self.key_file.name)
        cert_file_path, key_file_path = self.cert_file.name, self.key_file.name
        ssl_info = {
            'cert': cert_file_path,
            'key': key_file_path
        }

        return self.get_cherrypy_config(), ssl_info, 'https'

    def serve(self) -> None:

        class Root(object):

            # collapse everything to '/'
            def _cp_dispatch(self, vpath: str) -> 'Root':
                cherrypy.request.path = ''
                return self

            @cherrypy.expose
            def index(self) -> str:
                return '''<!DOCTYPE html>
<html>
    <head><title>Ceph Exporter</title></head>
    <body>
        <h1>Ceph Exporter</h1>
        <p><a href='/metrics'>Metrics</a></p>
    </body>
</html>'''

            @cherrypy.expose
            def metrics(self) -> Optional[str]:
                # Lock the function execution
                assert isinstance(_global_instance, Module)
                with _global_instance.collect_lock:
                    cherrypy.response.headers['Content-Type'] = 'text/plain; charset=utf-8'
                    return self._metrics(_global_instance)

            @staticmethod
            def _metrics(instance: 'Module') -> Optional[str]:
                if not instance.cache:
                    instance.log.debug('Cache disabled, collecting and returning without cache')
                    return instance.collect()

                # Return cached data if available
                if not instance.collect_cache:
                    raise cherrypy.HTTPError(503, 'No cached data available yet')

                def respond() -> Optional[str]:
                    assert isinstance(instance, Module)
                    return instance.collect_cache

                if instance.collect_time < instance.scrape_interval:
                    # Respond if cache isn't stale
                    return respond()

                if instance.stale_cache_strategy == instance.STALE_CACHE_RETURN:
                    # Respond even if cache is stale
                    instance.log.info(
                        'Gathering data took {:.2f} seconds, metrics are stale for {:.2f} seconds, '
                        'returning metrics from stale cache.'.format(
                            instance.collect_time,
                            instance.collect_time - instance.scrape_interval
                        )
                    )
                    return respond()

                if instance.stale_cache_strategy == instance.STALE_CACHE_FAIL:
                    # Fail if cache is stale
                    msg = (
                        'Gathering data took {:.2f} seconds, metrics are stale for {:.2f} seconds, '
                        'returning "service unavailable".'.format(
                            instance.collect_time,
                            instance.collect_time - instance.scrape_interval,
                        )
                    )
                    instance.log.error(msg)
                    raise cherrypy.HTTPError(503, msg)
                return None

        # Make the cache timeout for collecting configurable
        self.scrape_interval = cast(float, self.get_localized_module_option('scrape_interval'))

        self.stale_cache_strategy = cast(
            str, self.get_localized_module_option('stale_cache_strategy'))
        if self.stale_cache_strategy not in [self.STALE_CACHE_FAIL,
                                             self.STALE_CACHE_RETURN]:
            self.stale_cache_strategy = self.STALE_CACHE_FAIL

        self.cache = cast(bool, self.get_localized_module_option('cache', True))
        if self.cache:
            self.log.info('Cache enabled')
            self.metrics_thread.start()
        else:
            self.log.info('Cache disabled')

        def start_server() -> cherrypy.process.servers.ServerAdapter:
            server_addr = cast(str, self.get_localized_module_option('server_addr', get_default_addr()))
            use_ssl = self.get_localized_module_option('ssl', False)
            if use_ssl:
                server_port = cast(int, self.get_localized_module_option('ssl_server_port', DEFAULT_SSL_PORT))
            else:
                server_port = cast(int, self.get_localized_module_option('server_port', DEFAULT_PORT))

            config, ssl_info, scheme = self.configure()
            tree = _cptree.Tree()
            tree.mount(Root(), "/", config=config)

            # Wait for port to be available before starting (handles standby->active transition)
            if not _wait_for_port_available(self.log, server_addr, server_port):
                self.log.warning(f'Port {server_port} still in use after waiting, attempting to start anyway')

            self.log.info(f'Starting prometheus server on {server_addr}:{server_port}')
            adapter, _ = CherryPyMgr.mount(
                tree,
                'prometheus',
                (server_addr, int(server_port)),
                ssl_info=ssl_info
            )
            self.set_uri(build_url(scheme=scheme, host=self.get_server_addr(), port=server_port, path='/'))
            return adapter

        try:
            self.server_adapter = start_server()
        except Exception as e:
            self.log.error(f'Failed to start Prometheus: {e}')
            return
        # Main event loop: handle both shutdown and config change events
        while True:
            # Wait for either shutdown or config change event (check every 0.5s)
            while not self.shutdown_event.is_set() and not self.config_change_event.is_set():
                self.shutdown_event.wait(timeout=0.5)

            if self.shutdown_event.is_set():
                # Clean shutdown requested
                break

            if self.config_change_event.is_set():
                # Config changed, restart engine with new configuration
                self.config_change_event.clear()
                self.log.info('Restarting engine due to config change...')
                self.stop_adapter()

                retries = 10
                for attempt in range(retries):
                    try:
                        self.server_adapter = start_server()
                        self.log.debug('Prometheus restarted successfully.')
                        break
                    except OSError as e:
                        if e.errno == errno.EADDRINUSE:
                            self.log.warning(f'Port still in use after config change (attempt {attempt + 1}/{retries}), retrying...')
                            time.sleep(1)
                        else:
                            self.log.error(f'Failed to restart Prometheus (attempt {attempt + 1}/{retries}): {e}')
                            self.stop_adapter()
                            break
                    except Exception as e:
                        self.log.error(f'Failed to restart Prometheus (attempt {attempt + 1}/{retries}): {e}')
                        self.stop_adapter()
                        break
                else:
                    self.log.error('Failed to restart Prometheus after multiple attempts.')
                    continue

        # Cleanup on shutdown
        self.shutdown_event.clear()
        # tell metrics collection thread to stop collecting new metrics
        self.metrics_thread.stop()
        self.stop_adapter()
        self.log.info('Engine stopped.')
        self.shutdown_rbd_stats()
        # wait for the metrics collection thread to stop
        self.metrics_thread.join()

    def shutdown(self) -> None:
        self.log.info('Stopping engine...')
        self.shutdown_event.set()

    def stop_adapter(self) -> None:
        if hasattr(self, 'server_adapter'):
            self.server_adapter.stop()
            self.server_adapter.unsubscribe()
            CherryPyMgr.unregister('prometheus')
            self.log.info('Server adapter stopped.')

    @PrometheusCLICommand.Read('healthcheck history ls')
    def _list_healthchecks(self, format: Format = Format.plain) -> HandleCommandResult:
        """List all the healthchecks being tracked

        The format options are parsed in ceph_argparse, before they get evaluated here so
        we can safely assume that what we have to process is valid. ceph_argparse will throw
        a ValueError if the cast to our Format class fails.

        Args:
            format (Format, optional): output format. Defaults to Format.plain.

        Returns:
            HandleCommandResult: return code, stdout and stderr returned to the caller
        """

        out = ""
        if format == Format.plain:
            out = str(self.health_history)
        elif format == Format.yaml:
            out = self.health_history.as_yaml()
        else:
            out = self.health_history.as_json(format == Format.json_pretty)

        return HandleCommandResult(retval=0, stdout=out)

    @PrometheusCLICommand.Write('healthcheck history clear')
    def _clear_healthchecks(self) -> HandleCommandResult:
        """Clear the healthcheck history"""
        self.health_history.reset()
        return HandleCommandResult(retval=0, stdout="healthcheck history cleared")


class StandbyModule(MgrStandbyModule):

    MODULE_OPTIONS = Module.MODULE_OPTIONS

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super(StandbyModule, self).__init__(*args, **kwargs)
        self.shutdown_event = threading.Event()

    def serve(self) -> None:
        server_addr = cast(str, self.get_localized_module_option(
            'server_addr', get_default_addr()))
        use_ssl = self.get_localized_module_option('ssl', False)
        if use_ssl:
            server_port = cast(int, self.get_localized_module_option(
                'ssl_server_port', DEFAULT_SSL_PORT))
        else:
            server_port = cast(int, self.get_localized_module_option(
                'server_port', DEFAULT_PORT))
        self.log.info("server_addr: %s server_port: %s" %
                      (server_addr, server_port))

        ssl_info = None
        if use_ssl:
            try:
                ssl_info = _build_ssl_info(self)
            except Exception as e:
                self.log.error(f'Failed to start Prometheus standby with TLS: {e}')
                return

        module = self

        class Root(object):
            @cherrypy.expose
            def index(self) -> str:
                standby_behaviour = module.get_module_option('standby_behaviour')
                if standby_behaviour == 'default':
                    active_uri = module.get_active_uri()
                    return '''<!DOCTYPE html>
<html>
    <head><title>Ceph Exporter</title></head>
    <body>
        <h1>Ceph Exporter</h1>
        <p><a href='{}metrics'>Metrics</a></p>
    </body>
</html>'''.format(active_uri)
                else:
                    status = module.get_module_option('standby_error_status_code')
                    raise cherrypy.HTTPError(status, message="Keep on looking")

            @cherrypy.expose
            def metrics(self) -> str:
                cherrypy.response.headers['Content-Type'] = 'text/plain; charset=utf-8'
                return ''

        config = {
            '/': {
                'response.headers.server': 'Ceph-Prometheus',
                'engine.autoreload.on': False,
            }
        }
        tree = _cptree.Tree()
        tree.mount(Root(), '/', config=config)

        # Wait for port to be available before starting
        if not _wait_for_port_available(self.log, server_addr, server_port):
            self.log.warning(f'Port {server_port} still in use after waiting, attempting to start anyway')
        self.log.info('Starting engine...')
        self.server_adapter, _ = CherryPyMgr.mount(
            tree,
            'prometheus-standby',
            (server_addr, int(server_port)),
            ssl_info=ssl_info
        )
        self.log.info('Engine started.')

        # Wait for shutdown event
        self.shutdown_event.wait()
        self.shutdown_event.clear()
        self.stop_adapter()
        self.log.info('Engine stopped.')

    def shutdown(self) -> None:
        self.log.info("Stopping engine...")
        self.shutdown_event.set()
        self.log.info("Stopped engine")

    def stop_adapter(self) -> None:
        if hasattr(self, 'server_adapter'):
            self.server_adapter.stop()
            self.server_adapter.unsubscribe()
            CherryPyMgr.unregister('prometheus-standby')
            self.log.info('Server adapter stopped.')
