from threading import Lock
from unittest import mock

import pytest

from stats.fs import perf_stats
from stats.fs.perf_stats import FSPerfStats


class FakeTimer:
    def __init__(self, interval, function, args=None):
        self.function = function
        self.args = args or ()
        self.started = False
        self.cancelled = False

    def start(self):
        self.started = True

    def cancel(self):
        self.cancelled = True

    def is_alive(self):
        return self.started and not self.cancelled


def fsmap(*filesystems):
    return {
        'filesystems': [
            {
                'id': fscid,
                'mdsmap': {
                    'info': {
                        'gid_{}'.format(gid): {'rank': 0, 'gid': gid, 'state': state},
                    },
                },
            }
            for fscid, gid, state in filesystems
        ]
    }


@pytest.fixture()
def fps():
    # build the object by hand: __init__ starts the report processor thread
    fps = FSPerfStats.__new__(FSPerfStats)
    fps.module = mock.MagicMock()
    fps.log = mock.MagicMock()
    fps.lock = Lock()
    fps.rank0_gids = {}
    fps.mx_last_updated = 0.0
    fps.user_queries = {}
    fps.rqtimer = None
    with mock.patch.object(perf_stats, 'Timer', FakeTimer):
        yield fps


def test_no_timer_without_user_query(fps):
    fps.module.get.return_value = fsmap((1, 100, 'up:active'), (2, 200, 'up:active'))
    fps.notify_fsmap()
    assert fps.rqtimer is None
    assert fps.rank0_gids == {1: 100, 2: 200}


def test_timer_not_restarted_for_known_rank0(fps):
    fps.user_queries = {'q': {}}
    fps.module.get.return_value = fsmap((1, 100, 'up:active'), (2, 200, 'up:active'))
    fps.notify_fsmap()
    timer = fps.rqtimer
    assert timer is not None and timer.started

    # an unrelated FSMap update must not restart the timer
    fps.notify_fsmap()
    assert fps.rqtimer is timer
    assert not timer.cancelled

    # a new rank 0 in one file system restarts it once
    fps.module.get.return_value = fsmap((1, 100, 'up:active'), (2, 201, 'up:active'))
    fps.notify_fsmap()
    assert timer.cancelled
    assert fps.rqtimer is not timer
    assert fps.rank0_gids == {1: 100, 2: 201}


def test_rank0_not_active_is_not_recorded(fps):
    fps.user_queries = {'q': {}}
    fps.module.get.return_value = fsmap((1, 100, 'up:replay'))
    fps.notify_fsmap()
    assert fps.rqtimer is None
    assert fps.rank0_gids == {}


def test_removed_fs_is_forgotten(fps):
    fps.module.get.return_value = fsmap((1, 100, 'up:active'), (2, 200, 'up:active'))
    fps.notify_fsmap()
    fps.module.get.return_value = fsmap((1, 100, 'up:active'))
    fps.notify_fsmap()
    assert fps.rank0_gids == {1: 100}


def test_stale_callback_does_not_reschedule(fps):
    fps.user_queries = {'q': {}}
    current = FakeTimer(1, None)
    fps.rqtimer = current
    # called from a thread that is not self.rqtimer, as a timer callback
    # that lost the race with notify_fsmap() would be
    fps.re_register_queries(1.0)
    assert fps.rqtimer is current
    fps.module.reregister_mds_perf_queries.assert_not_called()


def test_callback_stops_when_queries_expired(fps):
    timer = FakeTimer(1, None)
    fps.rqtimer = timer
    with mock.patch.object(perf_stats, 'current_thread', return_value=timer):
        fps.re_register_queries(1.0)
    assert fps.rqtimer is None
    fps.module.reregister_mds_perf_queries.assert_not_called()


def test_callback_reschedules_until_metrics_are_fresh(fps):
    fps.user_queries = {'q': {}}
    timer = FakeTimer(1, None)
    fps.rqtimer = timer
    with mock.patch.object(perf_stats, 'current_thread', return_value=timer):
        fps.re_register_queries(5.0)
    assert fps.rqtimer is not timer and fps.rqtimer.started
    fps.module.reregister_mds_perf_queries.assert_not_called()

    timer = fps.rqtimer
    fps.mx_last_updated = 6.0
    with mock.patch.object(perf_stats, 'current_thread', return_value=timer):
        fps.re_register_queries(5.0)
    fps.module.reregister_mds_perf_queries.assert_called_once()
    assert fps.rqtimer is None
