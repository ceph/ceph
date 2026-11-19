from typing import (
    Any,
    Callable,
    Collection,
    Dict,
    Iterator,
    List,
    Optional,
)

import functools
import json
import re
import sys

from .proto import ConfigEntry, ConfigStore, EntryKey, FindParams, Simplified

# The mon option mon_config_key_max_entry_size (64KiB by default) limits the
# size of one config-key entry.
MON_MAX_ENTRY_SIZE = 64 * 1024


def chunk_key(ns: str, name: str, idx: int) -> EntryKey:
    """Return the key of chunk number `idx` of the chunked entry `name`.

    This naming is the contract for anything that reads chunked entries:
    the chunks of an entry called `name` are called `name.<N>.json`, where N
    is a decimal number without leading zeros, counted from 0. A reader finds
    all of them with a prefix lookup on `name.` and must read them in
    numerical (not alphabetical) order.
    """
    return (ns, f'{name}.{idx}.json')


def _split_data_by_serialized_size(
    items: Dict[str, Any],
    wrap_fn: Callable[[Dict[str, Any]], Any],
    max_bytes: int,
) -> List[Dict[str, Any]]:
    """Split items into as few chunks as possible that, wrapped by wrap_fn
    and serialized with json.dumps, fit within max_bytes. Items are packed in
    the order given. An item too big for max_bytes gets a chunk of its own.
    """
    base = len(json.dumps(wrap_fn({})))
    chunks: List[Dict[str, Any]] = []
    current: Dict[str, Any] = {}
    size = base
    for name in items:
        item = len(json.dumps(name)) + 2 + len(json.dumps(items[name]))
        sep = 2 if current else 0
        if current and size + sep + item > max_bytes:
            chunks.append(current)
            current, size, sep = {}, base, 0
        current[name] = items[name]
        size += sep + item
    if current:
        chunks.append(current)
    return chunks


def _write_chunks(
    store: ConfigStore,
    ns: str,
    name: str,
    items: Dict[str, Any],
    wrap_fn: Callable[[Dict[str, Any]], Any],
    max_bytes: Optional[int],
) -> List[EntryKey]:
    chunks = _split_data_by_serialized_size(
        items, wrap_fn, max_bytes or sys.maxsize
    )
    written: List[EntryKey] = []
    for idx, chunk in enumerate(chunks):
        key = chunk_key(ns, name, idx)
        store[key].set(wrap_fn(chunk))
        written.append(key)
    return written


@functools.lru_cache(maxsize=32)
def _chunk_key_pattern(name: str) -> 're.Pattern[str]':
    return re.compile(re.escape(name) + r'\.(0|[1-9][0-9]*)\.json')


def _find_chunk_keys(
    store: ConfigStore, ns: str, name: str
) -> List[EntryKey]:
    pattern = _chunk_key_pattern(name)
    found: Dict[int, EntryKey] = {}
    for key_name in find_keys(store, ns, f'{name}.'):
        match = pattern.fullmatch(key_name)
        if match:
            found[int(match.group(1))] = (ns, key_name)
    return [found[num] for num in sorted(found)]


class ChunkedStoreMixin:
    """Mixin for a store that can not hold an entry of any size. It lets the
    caller save a mapping of items without knowing about the limit: the items
    are spread over numbered entries (see chunk_key) that each fit
    `max_entry_size`. None means there is no limit.

    Stores implementing this fulfil the ChunkingConfigStore protocol.
    """

    max_entry_size: Optional[int] = MON_MAX_ENTRY_SIZE

    def set_chunked(
        self,
        ns: str,
        name: str,
        items: Dict[str, Any],
        wrap_fn: Callable[[Dict[str, Any]], Any],
    ) -> List[EntryKey]:
        """Save the items packed, in the order given, into as few chunk
        entries as fit the limit. Each entry holds wrap_fn(subset of items),
        sized as serialized by json.dumps. Return the keys written. Entries
        of earlier chunks that are not needed any more are not touched.
        """
        return _write_chunks(
            self,  # type: ignore[arg-type]
            ns,
            name,
            items,
            wrap_fn,
            self.max_entry_size,
        )

    def chunk_keys(self, ns: str, name: str) -> List[EntryKey]:
        """Return the keys of all existing chunks of `name`, in order."""
        return _find_chunk_keys(self, ns, name)  # type: ignore[arg-type]


def set_chunked(
    store: ConfigStore,
    ns: str,
    name: str,
    items: Dict[str, Any],
    wrap_fn: Callable[[Dict[str, Any]], Any],
) -> List[EntryKey]:
    """Save the items with the chunking of the store. A store that does not
    implement the ChunkingConfigStore protocol has no size limit, so all the
    items go in the first chunk.
    """
    _set_chunked = getattr(store, 'set_chunked', None)
    if _set_chunked:
        return _set_chunked(ns, name, items, wrap_fn)  # type: ignore
    return _write_chunks(store, ns, name, items, wrap_fn, None)


def chunk_keys(store: ConfigStore, ns: str, name: str) -> List[EntryKey]:
    """Return the keys of all existing chunks of `name`, in order."""
    _chunk_keys = getattr(store, 'chunk_keys', None)
    if _chunk_keys:
        return _chunk_keys(ns, name)  # type: ignore
    return _find_chunk_keys(store, ns, name)


class MemConfigEntry:
    """A simple in-memory config store entry. Meant only for testing.
    Objects are not serialized like most other stores.
    """

    def __init__(self, store: 'MemConfigStore', ns: str, name: str) -> None:
        self._store = store
        self._ns = ns
        self._name = name

    def set(self, obj: Simplified) -> None:
        self._store._data[(self._ns, self._name)] = obj

    def get(self) -> Simplified:
        return self._store._data[(self._ns, self._name)]

    def get_data(self) -> str:
        value = self._store.data[(self._ns, self._name)]
        assert isinstance(value, str)
        return value

    def set_data(self, value: Simplified) -> None:
        self._store._data[(self._ns, self._name)] = value

    def remove(self) -> bool:
        return self._store.remove(self.full_key)

    def exists(self) -> bool:
        return (self._ns, self._name) in self._store._data

    @property
    def uri(self) -> str:
        return f'mem:{self._ns}/{self._name}'

    @property
    def full_key(self) -> EntryKey:
        return (self._ns, self._name)


class MemConfigStore(ChunkedStoreMixin):
    """A simple in-memory config store. Meant only for testing."""

    def __init__(self) -> None:
        self._data: Dict[EntryKey, Simplified] = {}

    def __getitem__(self, key: EntryKey) -> MemConfigEntry:
        return MemConfigEntry(self, key[0], key[1])

    def remove(self, key: EntryKey) -> bool:
        return self._data.pop(key, None) is not None

    def namespaces(self) -> Collection[str]:
        return {k[0] for k in self._data.keys()}

    def contents(self, ns: str) -> Collection[str]:
        return [k[1] for k in self._data.keys() if k[0] == ns]

    def __iter__(self) -> Iterator[EntryKey]:
        return iter(self._data.keys())

    # for testing only
    def overwrite(self, data: Simplified) -> None:
        self._data = {}
        for key, value in data.items():
            if isinstance(key, str):
                keyns, keyname = key.split('.', 1)
            else:
                keyns, keyname = key
            self._data[(keyns, keyname)] = value

    # for testing only
    @property
    def data(self) -> Dict[EntryKey, Simplified]:
        return self._data


class EntryCache:
    """An in-memory cache compatible with the ConfigStore interface. It should
    be used to cache *existing* ConfigEntry objects produced by/for other
    stores.
    """

    def __init__(self) -> None:
        self._entries: Dict[EntryKey, ConfigEntry] = {}

    def __getitem__(self, key: EntryKey) -> ConfigEntry:
        return self._entries[key]

    def __setitem__(self, key: EntryKey, value: ConfigEntry) -> None:
        self._entries[key] = value

    def remove(self, key: EntryKey) -> bool:
        return self._entries.pop(key, None) is not None

    def namespaces(self) -> Collection[str]:
        return {k[0] for k in self}

    def contents(self, ns: str) -> Collection[str]:
        return [kname for kns, kname in self if kns == ns]

    def __iter__(self) -> Iterator[EntryKey]:
        return iter(self._entries.keys())


class ObjectCachingEntry:
    """A config entry that wraps a different ConfigEntry and caches the
    simplified object. If the object is set the cache will be updated. If the
    object is removed the cached object will be forgotten. The cached object
    can be manually reset with the `clear_cached_obj` method.
    """

    def __init__(
        self, base_entry: ConfigEntry, *, obj: Optional[Simplified] = None
    ) -> None:
        self._base = base_entry
        self._obj = obj

    def clear_cached_obj(self) -> None:
        self._obj = None

    def set(self, obj: Simplified) -> None:
        self._obj = None  # if base.set fails, obj will be left unset
        self._base.set(obj)
        self._obj = obj

    def get(self) -> Simplified:
        if self._obj is not None:
            return self._obj
        self._obj = self._base.get()
        return self._obj

    def remove(self) -> bool:
        self._obj = None
        return self._base.remove()

    def exists(self) -> bool:
        return self._base.exists()

    @property
    def uri(self) -> str:
        return self._base.uri

    @property
    def full_key(self) -> EntryKey:
        return self._base.full_key


def find_in_store(
    store: ConfigStore, ns: str, params: FindParams
) -> Collection[ConfigEntry]:
    """Given a ConfigStore and namespace within that store, search the stored
    objects for matching parameters. Params is a dict that will be compared to
    the same keys/attributes of the objects being searched. Only exact matches
    will be returned.
    If the store implements the FindingConfigStore protocol the operation
    of finding
    """
    # is it a FindingConfigStore?
    _find_entries = getattr(store, 'find_entries', None)
    if _find_entries:
        try:
            return _find_entries(ns, params)
        except NotImplementedError:
            # Allow the store to reject any of the ns/params/whatnot with a
            # NotImplementedError even if it implements the find_entries
            # function. This will fall back to the simple-but-slow approach of
            # deserializing and examining every object.
            pass
    return _find_in_store(store, ns, params)


def _find_in_store(
    store: ConfigStore, ns: str, params: FindParams
) -> Collection[ConfigEntry]:
    """Fallback mode for find_in_store."""
    found = []
    for sub_key in store.contents(ns):
        entry = store[(ns, sub_key)]
        obj = entry.get()
        if all(obj[pkey] == pval for pkey, pval in params.items()):
            found.append(ObjectCachingEntry(entry, obj=obj))
    return found


def find_keys(store: ConfigStore, ns: str, prefix: str) -> List[str]:
    """Return the sorted names of the entries in the namespace `ns` whose
    names start with `prefix`. Only names are matched, no entry is read or
    deserialized.
    If the store implements the PrefixFindingConfigStore protocol the store
    performs the search itself, otherwise all the names in the namespace are
    listed and filtered here.
    """
    _find_keys = getattr(store, 'find_keys', None)
    if _find_keys:
        try:
            return sorted(_find_keys(ns, prefix))
        except NotImplementedError:
            pass
    return sorted(k for k in store.contents(ns) if k.startswith(prefix))
