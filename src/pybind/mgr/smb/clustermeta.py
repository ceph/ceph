from typing import (
    TYPE_CHECKING,
    Dict,
    Iterable,
    Iterator,
    List,
    NamedTuple,
    Optional,
    TypedDict,
)

import contextlib
import logging
import operator

from . import rados_store
from .proto import Simplified

if TYPE_CHECKING:  # pragma: no cover
    from mgr_module import MgrModule


log = logging.getLogger(__name__)


ClusterNodeEntry = TypedDict(
    'ClusterNodeEntry',
    {'pnn': int, 'identity': str, 'node': str, 'state': str, 'rank': int},
)

CephDaemonInfo = TypedDict(
    'CephDaemonInfo',
    {'daemon_type': str, 'daemon_id': str, 'hostname': str, 'host_ip': str},
)

RankMap = Dict[int, Dict[int, Optional[str]]]
DaemonMap = Dict[str, CephDaemonInfo]


class _GenerationInfo(NamedTuple):
    generation: int
    name: Optional[str]


def _current_generation(
    generations: Dict[int, Optional[str]]
) -> _GenerationInfo:
    max_gen = max(generations.keys())
    return _GenerationInfo(max_gen, generations[max_gen])


class ClusterMeta:
    def __init__(self) -> None:
        self._data: Simplified = {'nodes': [], '_source': 'cephadm'}
        self._orig = self._data

    def to_simplified(self) -> Simplified:
        return self._data

    def load(self, data: Simplified) -> None:
        if not data:
            return
        assert 'nodes' in data
        self._data = data
        self._orig = data

    def modified(self) -> bool:
        return self._data == self._orig

    def sync_ranks(self, rank_map: RankMap, daemon_map: DaemonMap) -> None:
        """Convert cephadm's ranks and node info into something sambacc
        can understand and manage for ctdb.
        """
        log.debug('rank_map=%r, daemon_map=%r', rank_map, daemon_map)
        log.debug('current data: %r', self._data)
        if not (rank_map and daemon_map):
            return
        missing = set()
        for rank, rankval in rank_map.items():
            curr_entry = self._get_rank(rank)
            if not curr_entry:
                missing.add(rank)
                continue
            # "reconcile" existing rank-pnn values
            try:
                ceph_entry = self._to_entry(
                    rank,
                    _current_generation(rankval).name,
                    daemon_map,
                    curr_entry['pnn'],
                )
            except KeyError as err:
                log.warning(
                    'daemon not available: %s not in %r', err, daemon_map
                )
                continue
            if (ceph_entry['identity'], ceph_entry['node']) != (
                curr_entry['identity'],
                curr_entry['node'],
            ):
                # ctdb does not allow the address of an existing pnn to
                # change. mark the old pnn deleted and add the rank's new
                # daemon as a new pnn.
                log.debug("replacing entry %r", curr_entry)
                curr_entry['state'] = 'gone'
                self._replace_entry(curr_entry)
                missing.add(rank)
        if missing:
            log.debug('adding new entries')
            for rank in sorted(missing):
                try:
                    entry = self._to_entry(
                        rank,
                        _current_generation(rank_map[rank]).name,
                        daemon_map,
                        self._pnn_max() + 1,
                    )
                except KeyError as err:
                    log.warning(
                        'daemon not available: %s not in %r', err, daemon_map
                    )
                    continue
                self._append_entries([entry])
        for entry in self._nodes():
            if (
                entry['state'] != 'gone'
                and _entry_rank(entry) not in rank_map
            ):
                log.debug('removing extra entry %r', entry)
                # need to "prune" entries
                entry['state'] = 'gone'
                self._replace_entry(entry)
        log.debug('synced data: %r; modified=%s', self._data, self.modified())

    def _nodes(self) -> List[ClusterNodeEntry]:
        return [node for node in self._data['nodes']]

    def _pnn_max(self) -> int:
        return max((n['pnn'] for n in self._nodes()), default=-1)

    def _get_rank(self, rank: int) -> Optional[ClusterNodeEntry]:
        nodes = self._nodes()
        for value in nodes:
            assert isinstance(value, dict)
            if value['state'] != 'gone' and _entry_rank(value) == rank:
                return value
        return None

    def _sort_nodes(self) -> None:
        self._data['nodes'].sort(key=operator.itemgetter('pnn'))

    def _replace_entry(self, entry: ClusterNodeEntry) -> None:
        assert isinstance(entry, dict)
        pnn = entry['pnn']
        self._data['nodes'] = [e for e in self._nodes() if e['pnn'] != pnn]
        self._data['nodes'].append(entry)
        self._sort_nodes()
        log.debug('_replace_entry updated data=%r', self._data)

    def _append_entries(
        self, new_entries: Iterable[ClusterNodeEntry]
    ) -> None:
        self._data['nodes'].extend(new_entries)
        self._sort_nodes()
        log.debug('_append_entries updated data=%r', self._data)

    def _to_entry(
        self,
        rank: int,
        name: Optional[str],
        daemon_map: DaemonMap,
        pnn: int,
    ) -> ClusterNodeEntry:
        assert name
        name = f'smb.{name}'
        di = daemon_map[name]
        return {
            'pnn': pnn,
            'identity': name,
            'node': di['host_ip'],
            'state': 'ready',
            'rank': rank,
        }


def _entry_rank(entry: ClusterNodeEntry) -> int:
    # entries written by older versions have no rank, but had pnn == rank
    return entry.get('rank', entry['pnn'])


_LOCK_NAME = "cluster_meta"


@contextlib.contextmanager
def rados_object(mgr: 'MgrModule', uri: str) -> Iterator[ClusterMeta]:
    """Return a cluster meta object that will store persistent data in rados."""
    pool, ns, objname = rados_store.parse_uri(uri)
    store = rados_store.RADOSConfigStore.lazy_init(mgr, pool)

    cmeta = ClusterMeta()
    previous = {}
    entry = store[ns, objname]
    try:
        with entry.locked(_LOCK_NAME):
            previous = entry.get()
    except KeyError:
        log.debug('no previous object %s found', uri)
    cmeta.load(previous)
    yield cmeta
    with entry.locked(_LOCK_NAME):
        entry.set(cmeta.to_simplified())
