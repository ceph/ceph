# -*- coding: utf-8 -*-
"""
Multi-cluster configuration.

It holds credentials (JWTs of the remote clusters and Prometheus access info),
so it is kept in the mgr module's private KV store instead of a module option,
which is readable by anyone allowed to read the ``config-opt`` scope and shows
up in ``ceph config dump``.

KV layout (relative to ``mgr/dashboard/``)::

    multicluster/local                      hub URL of this cluster
    multicluster/current                    cluster selected in the UI
    multicluster/remote/<fsid>/<user>       one key per remote cluster and user
"""
import hashlib
import json
import logging
from ast import literal_eval
from dataclasses import asdict, dataclass, field, fields
from typing import Any, ClassVar, Dict, List, Optional, Tuple
from urllib.parse import quote

from .. import mgr

logger = logging.getLogger(__name__)


def _loads(raw: Optional[str]) -> Dict[str, Any]:
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _loads_legacy(raw: Optional[str]) -> Dict[str, Any]:
    """
    Decode the ``MULTICLUSTER_CONFIG`` module option. Previous releases saved
    dictionaries with ``str(value)`` and read them with ``literal_eval``, so
    besides JSON, a Python literal is accepted here (and only here).
    """
    parsed = _loads(raw)
    if parsed or not raw:
        return parsed
    try:
        value = literal_eval(raw)
    except (ValueError, SyntaxError, MemoryError, RecursionError):
        return {}
    return value if isinstance(value, dict) else {}


# pylint: disable=R0902
@dataclass
class ClusterConfig:
    LOCAL_ALIAS: ClassVar[str] = 'local-cluster'
    # Never returned by the REST API (but for the token of the selected cluster)
    SECRET_FIELDS: ClassVar[Tuple[str, ...]] = ('token', 'prometheus_access_info')

    name: str  # fsid of the cluster
    url: str
    user: str
    cluster_alias: str
    token: str = ''
    prometheus_url: str = ''
    ssl_verify: bool = False
    ssl_certificate: str = ''
    prometheus_access_info: Optional[Dict[str, Any]] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'ClusterConfig':
        """
        Build a cluster from a stored record.

        :raises TypeError: if the record is not a mapping, lacks a required field
            or holds a value of the wrong type, so that callers can skip it.
        """
        if not isinstance(data, dict):
            raise TypeError('The multi-cluster record is not a mapping')
        known = {f.name: data[f.name] for f in fields(cls)
                 if data.get(f.name) is not None}
        for field_name in ('name', 'url', 'user', 'cluster_alias'):
            if not isinstance(known.get(field_name), str):
                raise TypeError(f'Invalid or missing "{field_name}" in a multi-cluster record')
        for field_name in ('token', 'prometheus_url', 'ssl_certificate'):
            if not isinstance(known.get(field_name, ''), str):
                raise TypeError(f'Invalid "{field_name}" in a multi-cluster record')
        if not isinstance(known.get('ssl_verify', False), bool):
            raise TypeError('Invalid "ssl_verify" in a multi-cluster record')
        if not isinstance(known.get('prometheus_access_info', {}), dict):
            raise TypeError('Invalid "prometheus_access_info" in a multi-cluster record')
        return cls(**known)

    def to_dict(self, reveal_token: bool = False) -> Dict[str, Any]:
        """Representation that is safe to send to API clients."""
        result = asdict(self)
        for secret in self.SECRET_FIELDS:
            if not (secret == 'token' and reveal_token):
                del result[secret]
        return result


@dataclass
class MultiClusterConfig:
    KEY_LOCAL: ClassVar[str] = 'multicluster/local'
    KEY_CURRENT: ClassVar[str] = 'multicluster/current'
    KEY_REMOTE: ClassVar[str] = 'multicluster/remote/'
    # Digest of the legacy option last copied and the remote keys it held
    KEY_MIGRATED: ClassVar[str] = 'multicluster/migrated'
    # Module option used by previous releases, only read to migrate it
    LEGACY_OPTION: ClassVar[str] = 'MULTICLUSTER_CONFIG'

    hub_url: str = ''
    current_name: str = ''
    current_url: str = ''
    current_user: str = ''
    clusters: List[ClusterConfig] = field(default_factory=list)  # remote clusters

    @classmethod
    def load(cls) -> 'MultiClusterConfig':
        current = _loads(mgr.get_store(cls.KEY_CURRENT))
        clusters = []
        for raw in mgr.get_store_prefix(cls.KEY_REMOTE).values():
            try:
                clusters.append(ClusterConfig.from_dict(_loads(raw)))
            except TypeError:
                logger.warning('Ignoring an invalid multi-cluster entry')
        return cls(hub_url=_loads(mgr.get_store(cls.KEY_LOCAL)).get('url', ''),
                   current_name=current.get('name', ''),
                   current_url=current.get('url', ''),
                   current_user=current.get('user', ''),
                   clusters=clusters)

    @staticmethod
    def _remote_key(cluster: ClusterConfig) -> str:
        # both parts are quoted so that neither can alias another entry's key
        return (f'{MultiClusterConfig.KEY_REMOTE}{quote(cluster.name, safe="")}/'
                f'{quote(cluster.user, safe="")}')

    @staticmethod
    def local_fsid() -> str:
        try:
            return mgr.get('config')['fsid']
        except KeyError:
            return ''

    def set_hub_url(self, url: str) -> None:
        if url and not self.hub_url:
            self.hub_url = url
            mgr.set_store(self.KEY_LOCAL, json.dumps({'url': url}))

    def select(self, name: str, url: str, user: str) -> None:
        # the name (fsid) is needed: several clusters may share a URL and user
        self.current_name, self.current_url, self.current_user = name, url, user
        mgr.set_store(self.KEY_CURRENT,
                      json.dumps({'name': name, 'url': url, 'user': user}))

    def find(self, url: str, user: str) -> Optional[ClusterConfig]:
        return next((c for c in self.clusters if c.url == url and c.user == user), None)

    def find_by_name(self, name: str, user: str) -> Optional[ClusterConfig]:
        return next((c for c in self.clusters if c.name == name and c.user == user), None)

    def save_cluster(self, cluster: ClusterConfig) -> None:
        mgr.set_store(self._remote_key(cluster), json.dumps(asdict(cluster)))
        if cluster not in self.clusters:
            self.clusters.append(cluster)

    def remove_cluster(self, cluster: ClusterConfig) -> None:
        mgr.set_store(self._remote_key(cluster), None)
        self.clusters.remove(cluster)

    def to_dict(self, username: str, default_hub_url: str = '',
                reveal_token_for: Optional[Tuple[str, str, str]] = None) -> Dict[str, Any]:
        """
        Representation that is safe to send to API clients.

        The local cluster is not stored: it is always the cluster the user is
        logged in to. It is added here, with the user making the request.

        :param reveal_token_for: ``(fsid, url, user)`` of the remote cluster the
            caller is switching to, whose token the browser needs in order to
            talk to it. The cluster identity is part of it: several clusters may
            share a URL and user. Every other secret is removed.
        """
        hub_url = self.hub_url or default_hub_url
        fsid = self.local_fsid()
        local = ClusterConfig(name=fsid, url=hub_url, user=username,
                              cluster_alias=ClusterConfig.LOCAL_ALIAS)
        config: Dict[str, List[Dict[str, Any]]] = {fsid: [local.to_dict()]}
        for cluster in self.clusters:
            reveal = reveal_token_for == (cluster.name, cluster.url, cluster.user)
            config.setdefault(cluster.name, []).append(cluster.to_dict(reveal))
        current_url = self.current_url or hub_url
        # the URL alone is not enough: a remote may share the URL of the hub
        is_hub = current_url == hub_url and self.current_name in ('', fsid)
        return {
            'current_name': fsid if is_hub else self.current_name,
            'current_url': current_url,
            'current_user': username if is_hub else self.current_user,
            'hub_url': hub_url,
            'config': config,
        }

    @staticmethod
    def _legacy_remotes(legacy: Dict[str, Any]) -> Optional[List[ClusterConfig]]:
        """The valid remote clusters of a legacy value, None if it is malformed."""
        legacy_clusters = legacy.get('config') or {}
        if not isinstance(legacy_clusters, dict):
            logger.warning('Ignoring an invalid legacy multi-cluster configuration')
            return None
        remotes = []
        for entries in legacy_clusters.values():
            if not isinstance(entries, (list, tuple)):
                logger.warning('Skipping an invalid legacy multi-cluster entry list')
                continue
            for entry in entries:
                if not isinstance(entry, dict):
                    logger.warning('Skipping an invalid legacy multi-cluster entry')
                    continue
                try:
                    cluster = ClusterConfig.from_dict(entry)
                except TypeError:
                    logger.warning('Skipping an invalid legacy multi-cluster entry')
                    continue
                # The local cluster is not stored anymore, only remote ones. It is told by its
                # fsid: the alias is chosen by the user and a remote may have the same.
                if cluster.name != MultiClusterConfig.local_fsid():
                    remotes.append(cluster)
        return remotes

    @classmethod
    def migrate_legacy(cls) -> None:
        """
        Copy the configuration saved by previous releases in the
        ``MULTICLUSTER_CONFIG`` module option to the KV store. It runs when the
        dashboard module starts.

        ``KEY_MIGRATED`` records a digest of the legacy value that was copied and
        the remote keys it held, once every entry has been processed:

        - Not recorded yet (first run, or an interrupted one): the entries
          missing in the KV store are added, nothing stored is overwritten.
        - Same digest: nothing to do. Changes made since in the KV store, such as
          a disconnected cluster, are not undone by the stale legacy value.
        - Different digest: an older dashboard, which keeps writing the legacy
          option after a downgrade or failover, changed it. Its entries are newer
          than the copies in the KV store, so they replace them, and the clusters
          it disconnected are removed. Entries only found in the KV store stay.
        """
        raw = mgr.get_module_option(cls.LEGACY_OPTION, '')
        if not raw:
            return
        logger.warning('The multi-cluster configuration, including credentials, is still '
                       'stored in the "%s" module option. Once the upgrade is confirmed, '
                       'remove it with: ceph config rm mgr mgr/dashboard/%s',
                       cls.LEGACY_OPTION, cls.LEGACY_OPTION)
        digest = hashlib.sha256(raw.encode('utf-8')).hexdigest()
        migrated = _loads(mgr.get_store(cls.KEY_MIGRATED))
        if migrated.get('digest') == digest:
            return
        legacy = _loads_legacy(raw)
        remotes = cls._legacy_remotes(legacy) if legacy else None
        if remotes is None:
            return
        updating = bool(migrated)
        config = cls.load()
        config.set_hub_url(legacy.get('hub_url', ''))
        if (updating or not config.current_url) and \
                legacy.get('current_url') not in (None, '', config.hub_url):
            # the legacy configuration holds the cluster the URL belongs to
            selected = next((c for c in remotes
                             if c.url == legacy['current_url']
                             and c.user == legacy.get('current_user', '')), None)
            config.select(selected.name if selected else '', legacy['current_url'],
                          legacy.get('current_user', ''))
        keys = []
        for cluster in remotes:
            keys.append(cls._remote_key(cluster))
            existing = config.find_by_name(cluster.name, cluster.user)
            if existing is not None and updating:
                config.clusters.remove(existing)
                existing = None
            if existing is None:
                config.save_cluster(cluster)
        for cluster in list(config.clusters):
            key = cls._remote_key(cluster)
            if key in migrated.get('keys', []) and key not in keys:
                config.remove_cluster(cluster)
        mgr.set_store(cls.KEY_MIGRATED, json.dumps({'digest': digest, 'keys': keys}))
        logger.info('Multi-cluster configuration migrated to the KV store')
