"""
PG rebuild duration tracking for the prometheus module.

A PG is "rebuilding" from the first time it is observed in a state that means
data is missing or is being recovered/backfilled (degraded, undersized,
recovering, backfilling, ...). The rebuild ends the first time the PG is
observed ``clean`` with none of those states.

The tracker keeps one entry per PG that is rebuilding right now and, per pool,
a fixed-size histogram of completed rebuild durations. Its memory use and the
number of exported series therefore depend on the number of pools and on the
number of PGs rebuilding at the same moment, never on the total number of PGs
or on how many rebuilds happened in the past.

Durations are approximations. Their resolution is the interval at which the
prometheus module collects metrics. A rebuild that is already in progress when
the tracker starts (for example after a mgr failover) is measured from the
moment the tracker first sees it.
"""

import threading
from typing import Dict, Iterable, List, Tuple

# Upper bounds, in seconds, of the duration histogram buckets
BUCKETS: Tuple[float, ...] = (10, 30, 60, 300, 900, 1800, 3600, 7200,
                              14400, 28800, 86400)

# PG states that mean the PG is being rebuilt (recovered or backfilled).
# 'remapped' alone is not included: it also describes planned data movement,
# for example by the balancer, and such PGs do not lose redundancy.
REBUILD_STATES = frozenset({
    'degraded',
    'undersized',
    'recovering',
    'recovery_wait',
    'recovery_toofull',
    'recovery_unfound',
    'forced_recovery',
    'backfilling',
    'backfill_wait',
    'backfill_toofull',
    'backfill_unfound',
    'forced_backfill',
})


def is_rebuilding(state: str) -> bool:
    """True if a '+' separated PG state string contains a rebuild state."""
    return not REBUILD_STATES.isdisjoint(state.split('+'))


def pool_of(pgid: str) -> str:
    return pgid.split('.', 1)[0]


class _Histogram:
    def __init__(self) -> None:
        self.counts: List[int] = [0] * len(BUCKETS)  # non-cumulative
        self.count = 0
        self.sum = 0.0

    def observe(self, value: float) -> None:
        self.count += 1
        self.sum += value
        for i, bound in enumerate(BUCKETS):
            if value <= bound:
                self.counts[i] += 1
                return

    def cumulative(self) -> List[int]:
        out, total = [], 0
        for c in self.counts:
            total += c
            out.append(total)
        return out


class PGRebuildTracker:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        # pgid -> time at which the rebuild in progress was first observed
        self._active: Dict[str, float] = {}
        # pool_id -> histogram of completed rebuild durations
        self._histograms: Dict[str, _Histogram] = {}

    def has_active(self) -> bool:
        with self._lock:
            return bool(self._active)

    def update(self, pg_states: Dict[str, str], now: float) -> None:
        """Feed the current state of all PGs ({pgid: 'active+clean', ...})."""
        with self._lock:
            for pgid, state in pg_states.items():
                if is_rebuilding(state):
                    self._active.setdefault(pgid, now)
                elif 'clean' in state.split('+'):
                    start = self._active.pop(pgid, None)
                    if start is not None:
                        self._histograms.setdefault(
                            pool_of(pgid), _Histogram()).observe(max(0.0, now - start))

            # PGs that vanished (e.g. pool deleted) are no longer rebuilding
            for pgid in [p for p in self._active if p not in pg_states]:
                del self._active[pgid]

    def snapshot(self, pools: Iterable[str], now: float
                 ) -> Tuple[Dict[str, Tuple[List[int], float, int]], Dict[str, float]]:
        """
        Return (histograms, longest_active) for the given pools.

        histograms: pool_id -> (cumulative bucket counts, sum, count). Every
            given pool is present, so that counters start at 0 and the first
            completed rebuild is visible to increase()/rate().
        longest_active: pool_id -> age in seconds of the oldest rebuild in
            progress; only pools that have a rebuild in progress.
        """
        with self._lock:
            hists = {}
            for pool in pools:
                h = self._histograms.get(pool) or _Histogram()
                hists[pool] = (h.cumulative(), h.sum, h.count)
            longest: Dict[str, float] = {}
            for pgid, start in self._active.items():
                pool = pool_of(pgid)
                longest[pool] = max(longest.get(pool, 0.0), max(0.0, now - start))
            return hists, longest
