import multiprocessing.pool
from typing import Any
from unittest import mock
from unittest.mock import MagicMock

import pytest

from cephadm.offline_watcher import OfflineHostWatcher
from cephadm.utils import cephadmNoImage


@pytest.fixture()
def mgr() -> MagicMock:
    # A plain stand-in: OfflineHostWatcher only calls a few methods on the mgr.
    m = MagicMock()
    m.offline_hosts = set()
    return m


@pytest.fixture()
def watcher(mgr: MagicMock) -> OfflineHostWatcher:
    # The thread is never started, so tests drive the methods directly.
    return OfflineHostWatcher(mgr)


class TestInit:

    def test_initial_state(self, watcher: OfflineHostWatcher, mgr: MagicMock) -> None:
        assert watcher.mgr is mgr
        assert watcher.hosts is None
        assert watcher.new_hosts is None
        assert watcher.stop is False
        assert not watcher.event.is_set()
        assert not watcher.is_alive()


class TestSetHosts:

    def test_sets_new_hosts_sorted_and_wakes_up(self, watcher: OfflineHostWatcher) -> None:
        watcher.set_hosts(['host-b', 'host-a'])
        assert watcher.new_hosts == ['host-a', 'host-b']
        assert watcher.event.is_set()

    def test_same_hosts_do_not_wake_up(self, watcher: OfflineHostWatcher) -> None:
        watcher.hosts = ['host-a', 'host-b']
        watcher.set_hosts(['host-b', 'host-a'])
        assert watcher.new_hosts is None
        assert not watcher.event.is_set()

    def test_different_hosts_replace_watched_hosts(self, watcher: OfflineHostWatcher) -> None:
        watcher.hosts = ['host-a']
        watcher.set_hosts(['host-a', 'host-b'])
        assert watcher.new_hosts == ['host-a', 'host-b']
        assert watcher.event.is_set()

    def test_empty_list_is_ignored(self, watcher: OfflineHostWatcher) -> None:
        watcher.hosts = ['host-a']
        watcher.set_hosts([])
        assert watcher.new_hosts is None
        assert not watcher.event.is_set()

    def test_empty_list_is_ignored_when_nothing_watched(self, watcher: OfflineHostWatcher) -> None:
        watcher.set_hosts([])
        assert watcher.new_hosts is None
        assert not watcher.event.is_set()


class TestWakeupShutdown:

    def test_wakeup_sets_event(self, watcher: OfflineHostWatcher) -> None:
        watcher.wakeup()
        assert watcher.event.is_set()

    def test_shutdown_stops_and_wakes_up(self, watcher: OfflineHostWatcher) -> None:
        watcher.shutdown()
        assert watcher.stop is True
        assert watcher.event.is_set()


class TestCheckHost:

    @mock.patch('cephadm.offline_watcher.CephadmServe')
    def test_online_host_runs_check_online(self, serve: MagicMock,
                                           watcher: OfflineHostWatcher,
                                           mgr: MagicMock) -> None:
        watcher.check_host('host-a')

        mgr.async_timeout_handler.assert_called_once_with(
            'host-a', 'cephadm _orch check-online')
        serve.assert_called_once_with(mgr)
        serve.return_value._run_cephadm.assert_called_once_with(
            'host-a',
            cephadmNoImage,
            ['_orch', 'check-online'],
            [],
            no_fsid=True,
            log_output=mgr.log_refresh_metadata)
        mgr.wait_async.assert_called_once()
        mgr._kick_serve_loop.assert_not_called()

    @mock.patch('cephadm.offline_watcher.CephadmServe')
    def test_failed_check_kicks_serve_loop(self, serve: MagicMock,
                                           watcher: OfflineHostWatcher,
                                           mgr: MagicMock) -> None:
        mgr.wait_async.side_effect = RuntimeError('ssh failed')

        # the exception must be swallowed
        watcher.check_host('host-a')

        mgr._kick_serve_loop.assert_called_once_with()

    @mock.patch('cephadm.offline_watcher.CephadmServe')
    def test_already_offline_host_is_skipped(self, serve: MagicMock,
                                             watcher: OfflineHostWatcher,
                                             mgr: MagicMock) -> None:
        mgr.offline_hosts = {'host-a'}

        watcher.check_host('host-a')

        serve.assert_not_called()
        mgr.wait_async.assert_not_called()
        mgr._kick_serve_loop.assert_not_called()


class TestRun:

    @staticmethod
    def _run_one_iteration(watcher: OfflineHostWatcher) -> MagicMock:
        """Run the loop body once: the first wait() asks the watcher to stop."""
        def stop_after_wait(timeout: Any) -> None:
            watcher.stop = True

        watcher.event = MagicMock()
        watcher.event.wait.side_effect = stop_after_wait
        with mock.patch.object(multiprocessing.pool, 'ThreadPool') as pool_cls:
            watcher.run()
        pool_cls.assert_called_once_with(10)
        watcher.event.wait.assert_called_once_with(20)
        watcher.event.clear.assert_called_once_with()
        return pool_cls.return_value

    def test_no_hosts_does_not_check_anything(self, watcher: OfflineHostWatcher) -> None:
        pool = self._run_one_iteration(watcher)
        pool.map.assert_not_called()
        pool.close.assert_called_once_with()
        pool.join.assert_called_once_with()

    def test_new_hosts_become_watched_hosts(self, watcher: OfflineHostWatcher) -> None:
        watcher.new_hosts = ['host-a', 'host-b']
        pool = self._run_one_iteration(watcher)
        assert watcher.hosts == ['host-a', 'host-b']
        assert watcher.new_hosts is None
        pool.map.assert_called_once_with(watcher.check_host, ['host-a', 'host-b'])
        pool.close.assert_called_once_with()
        pool.join.assert_called_once_with()

    def test_known_hosts_are_checked_again(self, watcher: OfflineHostWatcher) -> None:
        watcher.hosts = ['host-a']
        pool = self._run_one_iteration(watcher)
        assert watcher.hosts == ['host-a']
        pool.map.assert_called_once_with(watcher.check_host, ['host-a'])

    def test_stop_flag_skips_loop(self, watcher: OfflineHostWatcher) -> None:
        watcher.stop = True
        watcher.hosts = ['host-a']
        with mock.patch.object(multiprocessing.pool, 'ThreadPool') as pool_cls:
            watcher.run()
        pool_cls.return_value.map.assert_not_called()
        pool_cls.return_value.close.assert_called_once_with()
        pool_cls.return_value.join.assert_called_once_with()
