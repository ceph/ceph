"""Per-key locks, and the lock order the cephadm module keeps between them.

prepare_create() is meant to run for several daemons at once, so the
components that own shared state guard it themselves. Some of those critical
sections nest, so every lock in the module has a rank and locks are only ever
taken in increasing rank order:

    1. AgentEndpoint._client_ssl_lock  (the cached client TLS context)
    2. CephadmOrchestrator._named_locks (named_lock())
    3. CertMgr._service_locks          (every get/save/renew/remove of a
                                        cert/key *pair*, keyed by
                                        (service, host))
    4. TLSObjectStore._target_locks    (save/rm of one TLS object, keyed by
                                        (obj_name, target))
    5. CertMgr._registry_lock          (the known-name/consumer registry)

Locks introduced later are added to this list with their rank.

Leaf locks nest with nothing and are outside the order: NodeProxyCache._lock,
CephadmOrchestrator.d3n_alloc_locks (one per host).

Rank 3 is what keeps a cert and its key consistent: the stores guard one
object each, so anything touching both takes the pair lock around them. Reads
take it too - a reader that skipped it could see the renewed certificate next
to the key it replaced.

Blocking I/O under a lock is allowed - the TLS object store writes to the mon
store under its target lock, the smb cluster-meta section does RADOS I/O
under a named lock - but it costs concurrency, so keep the section as
small as the invariant allows.

The locks are reentrant because a section sometimes calls another one on the
same key: get_or_create_self_signed_cert() holds the pair lock and then calls
get_self_signed_tls_credentials() and save_self_signed_cert_key_pair(), which
take it again. Re-entering one key is fine; taking a lock of a lower rank
while holding one is not.
"""
from contextlib import contextmanager
from threading import Lock, RLock
from typing import Dict, Generic, Hashable, Iterator, TypeVar

K = TypeVar('K', bound=Hashable)


class _Entry:
    def __init__(self) -> None:
        # reentrant: callers nest hold() on one key (see the module
        # docstring), and a plain Lock would turn that into a permanent hang
        # - no timeout, nothing to break the deadlock
        self.lock = RLock()
        self.users = 0  # threads holding or waiting for self.lock


class KeyedLock(Generic[K]):
    """A set of mutually exclusive locks, one per key, created on demand.

    hold(key) serializes callers using the same key; callers using other keys
    do not wait for each other. A key's lock is dropped as soon as no thread
    holds or waits for it, so only the keys in use right now are kept.

    The locks are reentrant: the same thread may nest hold(key) on a key it
    already holds. See the module docstring for the order to take different
    locks in.
    """

    def __init__(self) -> None:
        self._guard = Lock()
        self._entries: Dict[K, _Entry] = {}

    @contextmanager
    def hold(self, key: K) -> Iterator[None]:
        with self._guard:
            entry = self._entries.get(key)
            if entry is None:
                entry = self._entries[key] = _Entry()
            entry.users += 1
        try:
            with entry.lock:
                yield
        finally:
            with self._guard:
                entry.users -= 1
                if entry.users == 0:
                    del self._entries[key]

    def __len__(self) -> int:
        with self._guard:
            return len(self._entries)
