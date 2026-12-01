import threading
import time
from unittest import mock

import pytest

from stats.fs import perf_stats
from stats.fs.perf_stats import FSPerfStats


def fs_map(*filesystems):
    # each file system is (fscid, [(gid, rank, state), ...])
    return {
        'filesystems': [
            {
                'id': fscid,
                'mdsmap': {
                    'fs_name': f'fs{fscid}',
                    'info': {
                        f'gid_{gid}': {'gid': gid, 'rank': rank, 'state': state}
                        for gid, rank, state in daemons
                    },
                },
            }
            for fscid, daemons in filesystems
        ]
    }


def active(gid):
    return (gid, 0, 'up:active')


class FakeTimer:
    # records the timer instead of starting a thread; fire() runs it. It
    # has no cancel(), because nothing should cancel a timer.
    def __init__(self, interval, function, args=None, kwargs=None):
        self.function = function
        self.args = args or []
        self.kwargs = kwargs or {}
        self.started = False

    def start(self):
        self.started = True

    def fire(self):
        self.function(*self.args, **self.kwargs)


@pytest.fixture
def stats():
    module = mock.Mock()
    module.get.return_value = fs_map()
    # no report processor thread
    with mock.patch.object(perf_stats, 'Thread'):
        fps = FSPerfStats(module)
    # user_queries is a class attribute: give each test its own
    fps.user_queries = {}
    yield fps


@pytest.fixture
def timers():
    created = []

    def make(*args, **kwargs):
        timer = FakeTimer(*args, **kwargs)
        created.append(timer)
        return timer

    with mock.patch.object(perf_stats, 'Timer', new=make):
        yield created


@pytest.fixture
def clock():
    now = [100.0]
    fake_time = mock.Mock()
    fake_time.monotonic.side_effect = lambda: now[0]
    with mock.patch.object(perf_stats, 'time', new=fake_time):
        yield now


def notify(stats, *filesystems):
    stats.module.get.return_value = fs_map(*filesystems)
    stats.notify_fsmap()


class TestReregisterTimer:
    def test_timer_stops_without_user_query(self, stats, timers):
        notify(stats, (1, [active(10)]), (2, [active(20)]))
        notify(stats, (1, [active(11)]), (2, [active(20)]))
        assert len(timers) == 1
        assert stats.rank0_gids == {1: 11, 2: 20}
        timers[0].fire()
        stats.module.reregister_mds_perf_queries.assert_not_called()
        assert len(timers) == 1
        assert stats.rqtimer is None
        # no new rank 0 MDS
        stats.user_queries['query'] = {}
        notify(stats, (1, [active(11)]), (2, [active(20)]))
        assert len(timers) == 1

    def test_query_added_before_timer_fires(self, stats, timers, clock):
        # the new rank 0 MDS may have dropped a query registered just
        # after it was seen, so the timer re-registers it
        notify(stats, (1, [active(10)]))
        stats.user_queries['query'] = {}
        stats.mx_last_updated = clock[0]
        timers[0].fire()
        stats.module.reregister_mds_perf_queries.assert_called_once_with()
        assert stats.rqtimer is None

    def test_one_timer_for_all_file_systems(self, stats, timers):
        stats.user_queries['query'] = {}
        notify(stats, *[(fscid, [active(100 + fscid)])
                        for fscid in range(1, 56)])
        assert len(timers) == 1
        assert stats.rqtimer is timers[0]
        assert timers[0].started

    def test_rank0_tracked_per_file_system(self, stats, timers, clock):
        stats.user_queries['query'] = {}
        fs1 = (1, [active(10)])
        notify(stats, fs1, (2, [active(20)]))
        stats.mx_last_updated = clock[0]
        timers[0].fire()
        assert stats.rqtimer is None
        # nothing changed
        notify(stats, fs1, (2, [active(20)]))
        # fs2's new rank 0 MDS is not up:active yet
        notify(stats, fs1, (2, [(21, 0, 'up:replay')]))
        assert len(timers) == 1
        # fs2's new rank 0 MDS is up:active, with a standby-replay MDS
        notify(stats, fs1, (2, [active(21), (22, 0, 'up:standby-replay')]))
        assert len(timers) == 2
        assert stats.rank0_gids == {1: 10, 2: 21}
        clock[0] += 1
        stats.mx_last_updated = clock[0]
        timers[1].fire()
        # a new standby-replay MDS is not a new rank 0
        notify(stats, fs1, (2, [active(21), (23, 0, 'up:standby-replay')]))
        # fs2 is removed
        notify(stats, fs1)
        assert stats.rank0_gids == {1: 10}
        assert len(timers) == 2
        # a new file system
        notify(stats, fs1, (3, [active(30)]))
        assert len(timers) == 3
        assert stats.module.reregister_mds_perf_queries.call_count == 2

    def test_reregister_once_metrics_catch_up(self, stats, timers, clock):
        stats.user_queries['query'] = {}
        notify(stats, (1, [active(10)]))
        # the metrics predate the new rank 0 MDS: check again later
        stats.mx_last_updated = clock[0] - 1
        timers[0].fire()
        stats.module.reregister_mds_perf_queries.assert_not_called()
        assert len(timers) == 2
        assert stats.rqtimer is timers[1]
        stats.mx_last_updated = clock[0]
        timers[1].fire()
        stats.module.reregister_mds_perf_queries.assert_called_once_with()
        assert len(timers) == 2
        assert stats.rqtimer is None

    def test_new_rank0_while_timer_pending(self, stats, timers, clock):
        stats.user_queries['query'] = {}
        notify(stats, (1, [active(10)]), (2, [active(20)]))
        # metrics arrive after the first new rank 0 MDS...
        clock[0] += 1
        stats.mx_last_updated = clock[0]
        # ...but fs2 gets another one before the timer fires
        clock[0] += 1
        notify(stats, (1, [active(10)]), (2, [active(21)]))
        assert len(timers) == 1
        # the pending timer waits for metrics newer than the second one
        timers[0].fire()
        stats.module.reregister_mds_perf_queries.assert_not_called()
        assert len(timers) == 2
        stats.mx_last_updated = clock[0]
        timers[1].fire()
        stats.module.reregister_mds_perf_queries.assert_called_once_with()
        assert stats.rqtimer is None

    def test_timer_stops_when_queries_expire(self, stats, timers):
        stats.user_queries['query'] = {}
        notify(stats, (1, [active(10)]))
        timers[0].fire()
        assert len(timers) == 2
        # scrub_expired_queries() removed the last query
        stats.user_queries.clear()
        timers[1].fire()
        stats.module.reregister_mds_perf_queries.assert_not_called()
        assert len(timers) == 2
        assert stats.rqtimer is None
        # a later new rank 0 MDS starts a timer again
        stats.user_queries['query'] = {}
        notify(stats, (1, [active(11)]))
        assert len(timers) == 3
        assert stats.rqtimer is timers[2]

    def test_failed_reregister_allows_a_new_timer(self, stats, timers):
        stats.user_queries['query'] = {}
        stats.module.reregister_mds_perf_queries.side_effect = RuntimeError
        notify(stats, (1, [active(10)]))
        stats.mx_last_updated = float('inf')
        with pytest.raises(RuntimeError):
            timers[0].fire()
        assert stats.rqtimer is None
        notify(stats, (1, [active(11)]))
        assert len(timers) == 2
        assert stats.rqtimer is timers[1]

    def test_failed_timer_start_allows_a_new_timer(self, stats, timers):
        stats.user_queries['query'] = {}
        with mock.patch.object(FakeTimer, 'start', side_effect=RuntimeError):
            with pytest.raises(RuntimeError):
                notify(stats, (1, [active(10)]))
        assert stats.rqtimer is None
        notify(stats, (1, [active(11)]))
        assert stats.rqtimer is timers[1]

    def test_get_rank0_mds_gids(self):
        fsmap = fs_map((1, [(11, 0, 'up:standby-replay'), active(10),
                            (12, 1, 'up:active')]),
                       (2, [(20, 0, 'up:rejoin')]),
                       (3, []))
        fsmap['filesystems'].append({'id': 4, 'mdsmap': None})
        assert FSPerfStats.get_rank0_mds_gids(fsmap) == {1: 10}
        assert FSPerfStats.get_rank0_mds_gids(fs_map()) == {}


INTERVAL = 0.01


def rq_timers(stats):
    return [t for t in threading.enumerate()
            if isinstance(t, threading.Timer)
            and t.function == stats.re_register_queries]


def live_timers(stats):
    # count under the lock. A timer whose callback has just started the
    # next timer is alive until its thread exits, so take the lowest count.
    counts = []
    for _ in range(10):
        with stats.lock:
            counts.append(len(rq_timers(stats)))
        time.sleep(INTERVAL)
    return min(counts)


def wait_for_no_timers(stats, timeout=10):
    deadline = time.monotonic() + timeout
    while rq_timers(stats):
        if time.monotonic() > deadline:
            return False
        time.sleep(INTERVAL)
    return True


class TestReregisterTimerThreads:
    def test_timer_firing_during_notify_leaves_one_timer(self, stats):
        # notify_fsmap() holds the lock for longer than the timer interval,
        # so the pending timer fires and waits for the lock every time
        stats.user_queries['query'] = {}
        rank0_gid = [10]

        def get(_):
            time.sleep(INTERVAL * 5)
            return fs_map((1, [active(rank0_gid[0])]))

        stats.module.get.side_effect = get
        with mock.patch.object(perf_stats, 'REREGISTER_TIMER_INTERVAL',
                               INTERVAL):
            try:
                # six new rank 0 MDSs
                for gid in range(10, 16):
                    rank0_gid[0] = gid
                    stats.notify_fsmap()
                live = live_timers(stats)
            finally:
                # let the timers re-register and stop
                stats.mx_last_updated = float('inf')
                stopped = wait_for_no_timers(stats)
        assert live == 1
        assert stopped
        stats.module.reregister_mds_perf_queries.assert_called_once_with()


class TestQueryAfterTimerStopsAndRetry:
    def test_query_added_after_timer_stopped(self, stats, timers, clock):
        stats.r_cv = mock.Mock()
        stats.module.add_mds_perf_query.return_value = 1
        notify(stats, (1, [active(10)]))
        timers[0].fire()                      # no query: timer stops
        assert stats.rqtimer is None
        # metrics last fetched before the new rank 0 MDS was seen
        stats.mx_last_updated = clock[0] - 1
        with stats.lock:
            stats.register_query(perf_stats.FilterSpec((-1,), r'\d*', '.*'))
        assert stats.rqtimer is timers[1]
        timers[1].fire()
        stats.module.reregister_mds_perf_queries.assert_not_called()
        stats.mx_last_updated = clock[0]
        timers[2].fire()
        stats.module.reregister_mds_perf_queries.assert_called_once_with()
        assert stats.rqtimer is None

    def test_query_added_with_fresh_metrics_starts_no_timer(self, stats, timers, clock):
        stats.r_cv = mock.Mock()
        stats.module.add_mds_perf_query.return_value = 1
        notify(stats, (1, [active(10)]))
        timers[0].fire()
        stats.mx_last_updated = clock[0]
        with stats.lock:
            stats.register_query(perf_stats.FilterSpec((-1,), r'\d*', '.*'))
        assert len(timers) == 1

    def test_failed_timer_start_is_retried_on_next_fsmap(self, stats, timers):
        stats.user_queries['query'] = {}
        with mock.patch.object(FakeTimer, 'start', side_effect=RuntimeError):
            with pytest.raises(RuntimeError):
                notify(stats, (1, [active(10)]))
        assert stats.rqtimer is None
        # the same FSMap again: the rank 0 MDS is still unhandled
        notify(stats, (1, [active(10)]))
        assert stats.rqtimer is timers[1]
