"""
Unit tests for radosbench.py's join, run from the qa directory:

pytest tasks/tests/test_radosbench.py
"""
import pytest

from tasks import radosbench


class Clock:
    def __init__(self):
        self.now = 0.0

    def time(self):
        return self.now

    def sleep(self, secs):
        self.now += secs


class Proc:
    """A rados bench process that exits at time 'end'."""

    def __init__(self, clock, end):
        self.clock = clock
        self.end = end

    @property
    def finished(self):
        return self.clock.now >= self.end


class Manager:
    """A pool whose object count falls by 'rate' per second from time 'start'."""

    def __init__(self, clock, objects, start, rate):
        self.clock = clock
        self.objects = objects
        self.start = start
        self.rate = rate
        self.calls = 0

    def get_pool_df(self, name):
        self.calls += 1
        gone = max(0.0, self.clock.now - self.start) * self.rate
        return {'objects': max(0, int(self.objects - gone))}


@pytest.fixture
def clock(monkeypatch):
    c = Clock()
    monkeypatch.setattr(radosbench.time, 'time', c.time)
    monkeypatch.setattr(radosbench.time, 'sleep', c.sleep)
    monkeypatch.setattr(radosbench.run, 'wait', lambda procs: None)
    return c


def test_finishes_in_time(clock):
    manager = Manager(clock, 1000, 0, 0)
    radosbench.wait_for_bench(manager, [Proc(clock, 100)], ['p'], 4800)
    assert manager.calls == 0


def test_slow_cleanup_that_progresses(clock):
    # job 824654: 130123 objects deleted at 14.6/s took 8911 s
    manager = Manager(clock, 130123, 290, 14.6)
    radosbench.wait_for_bench(manager, [Proc(clock, 290 + 8911)], ['p'], 4800)
    assert clock.now >= 290 + 8911


def test_cleanup_that_stops(clock):
    manager = Manager(clock, 130123, 290, 0)
    with pytest.raises(RuntimeError, match='did not finish within 4800s'):
        radosbench.wait_for_bench(manager, [Proc(clock, 10 ** 9)], ['p'], 4800)
    assert clock.now < 4800 + 2 * 900


def test_unreadable_object_count(clock):
    class Broken(Manager):
        def get_pool_df(self, name):
            raise Exception('no mgr')
    manager = Broken(clock, 0, 0, 0)
    with pytest.raises(RuntimeError, match='could not be read'):
        radosbench.wait_for_bench(manager, [Proc(clock, 10 ** 9)], ['p'], 4800)
