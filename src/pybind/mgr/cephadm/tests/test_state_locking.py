"""Tests for the locking done by the components that own shared state.

prepare_create() can run for several daemons at once during an upgrade, so
CertMgr and the mon store helpers must be safe against concurrent callers
without the callers taking any lock themselves.
"""
import threading
import time
from typing import Any, Callable, List

NUM_THREADS = 8


def _run_in_threads(func: Callable[[int], Any], count: int = NUM_THREADS) -> List[Any]:
    barrier = threading.Barrier(count, timeout=10)
    results: List[Any] = [None] * count
    errors: List[BaseException] = []

    def worker(i: int) -> None:
        try:
            barrier.wait()
            results[i] = func(i)
        except Exception as e:  # pragma: no cover - reported below
            errors.append(e)

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(count)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert all(not t.is_alive() for t in threads), 'worker threads did not finish'
    assert not errors, errors
    return results


def test_keyed_lock_serializes_same_key_and_drops_idle_entries():
    from cephadm.keyed_lock import KeyedLock
    locks: KeyedLock[str] = KeyedLock()
    inside: List[int] = []
    overlap: List[int] = []

    def work(i: int) -> None:
        with locks.hold('k'):
            inside.append(i)
            if len(inside) > 1:
                overlap.append(i)
            time.sleep(0.01)
            inside.remove(i)

    _run_in_threads(work)
    assert not overlap
    assert len(locks) == 0


def test_keyed_lock_different_keys_do_not_block_and_entry_kept_while_in_use():
    from cephadm.keyed_lock import KeyedLock
    locks: KeyedLock[str] = KeyedLock()
    acquired: List[int] = []

    def take_b() -> None:
        with locks.hold('b'):
            acquired.append(1)

    with locks.hold('a'):
        assert len(locks) == 1
        t = threading.Thread(target=take_b)
        t.start()
        t.join(timeout=5)
    assert acquired == [1]
    assert len(locks) == 0


def test_keyed_lock_entry_dropped_when_body_raises():
    from cephadm.keyed_lock import KeyedLock
    locks: KeyedLock[str] = KeyedLock()
    try:
        with locks.hold('a'):
            raise ValueError('boom')
    except ValueError:
        pass
    assert len(locks) == 0


def test_keyed_lock_is_reentrant():
    """Sections nest hold() on one key (see keyed_lock's module docstring),
    so re-entering the same key on the same thread must not deadlock, and the
    entry must still be dropped."""
    from cephadm.keyed_lock import KeyedLock
    locks: KeyedLock[str] = KeyedLock()
    with locks.hold('a'):
        with locks.hold('a'):
            assert len(locks) == 1
        assert len(locks) == 1
    assert len(locks) == 0
