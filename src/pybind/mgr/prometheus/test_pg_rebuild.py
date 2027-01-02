from unittest import TestCase, mock

from prometheus.module import Module, Metric
from prometheus.pg_rebuild import BUCKETS, PGRebuildTracker, is_rebuilding, pool_of

CLEAN = 'active+clean'
DEGRADED = 'active+undersized+degraded+recovering'


class IsRebuildingTest(TestCase):
    def test_rebuild_states(self):
        for state in ('active+recovery_wait+degraded',
                      'active+remapped+backfilling',
                      'active+clean+degraded',
                      'active+undersized'):
            self.assertTrue(is_rebuilding(state), state)

    def test_non_rebuild_states(self):
        for state in ('active+clean',
                      'active+clean+scrubbing+deep',
                      'peering',
                      'active+clean+remapped',
                      'active+remapped',
                      'active+clean+snaptrim'):
            self.assertFalse(is_rebuilding(state), state)

    def test_pool_of(self):
        self.assertEqual(pool_of('12.1f'), '12')


class PGRebuildTrackerTest(TestCase):
    def setUp(self):
        self.t = PGRebuildTracker()

    def _snap(self, now, pools=('1',)):
        return self.t.snapshot(pools, now)

    def test_no_rebuild(self):
        self.t.update({'1.0': CLEAN}, 10)
        hists, oldest = self._snap(10)
        self.assertEqual(hists['1'][1:], (0.0, 0))
        self.assertEqual(oldest, {})
        self.assertFalse(self.t.has_active())

    def test_rebuild_lifecycle(self):
        self.t.update({'1.0': DEGRADED}, 100)
        self.assertTrue(self.t.has_active())
        # still rebuilding: age is reported, nothing completed
        hists, oldest = self._snap(110)
        self.assertEqual(oldest, {'1': 10.0})
        self.assertEqual(hists['1'][1:], (0.0, 0))

        self.t.update({'1.0': CLEAN}, 145)
        self.assertFalse(self.t.has_active())
        hists, oldest = self._snap(150)
        cumulative, total, count = hists['1']
        self.assertEqual((total, count), (45.0, 1))
        self.assertEqual(oldest, {})
        # 45s falls in the le=60 bucket and in every bucket above it
        self.assertEqual(cumulative[BUCKETS.index(30)], 0)
        self.assertEqual(cumulative[BUCKETS.index(60)], 1)
        self.assertEqual(cumulative[-1], 1)

    def test_start_time_not_reset_while_rebuilding(self):
        self.t.update({'1.0': DEGRADED}, 100)
        self.t.update({'1.0': 'active+remapped+backfilling'}, 120)
        self.t.update({'1.0': CLEAN}, 130)
        self.assertEqual(self._snap(130)[0]['1'][1:], (30.0, 1))

    def test_clean_but_still_degraded_is_not_complete(self):
        self.t.update({'1.0': DEGRADED}, 100)
        self.t.update({'1.0': 'active+clean+degraded'}, 110)
        self.assertTrue(self.t.has_active())
        self.assertEqual(self._snap(110)[0]['1'][1:], (0.0, 0))

    def test_peering_does_not_end_rebuild(self):
        self.t.update({'1.0': DEGRADED}, 100)
        self.t.update({'1.0': 'peering'}, 110)
        self.assertTrue(self.t.has_active())

    def test_vanished_pg_is_dropped_without_completing(self):
        self.t.update({'1.0': DEGRADED, '2.0': DEGRADED}, 100)
        self.t.update({'1.0': DEGRADED}, 110)   # pool 2 deleted
        hists, oldest = self._snap(120, ('1', '2'))
        self.assertEqual(oldest, {'1': 20.0})
        self.assertEqual(hists['2'][1:], (0.0, 0))

    def test_oldest_active_per_pool(self):
        self.t.update({'1.0': DEGRADED}, 100)
        self.t.update({'1.0': DEGRADED, '1.1': DEGRADED, '2.0': DEGRADED}, 150)
        _, oldest = self._snap(160, ('1', '2'))
        self.assertEqual(oldest, {'1': 60.0, '2': 10.0})

    def test_counters_are_exported_for_pools_without_rebuilds(self):
        hists, _ = self._snap(0, ('1', '7'))
        self.assertEqual(set(hists), {'1', '7'})

    def test_memory_is_bounded_by_pools_not_rebuilds(self):
        for i in range(1000):
            self.t.update({'1.0': DEGRADED}, i * 10)
            self.t.update({'1.0': CLEAN}, i * 10 + 5)
        self.assertEqual(self._snap(10000)[0]['1'][1:], (5000.0, 1000))
        self.assertEqual(len(self.t._histograms), 1)
        self.assertEqual(self.t._active, {})

    def test_duration_above_last_bucket_only_in_inf(self):
        self.t.update({'1.0': DEGRADED}, 0)
        self.t.update({'1.0': CLEAN}, BUCKETS[-1] + 1)
        cumulative, _, count = self._snap(0)[0]['1']
        self.assertEqual(cumulative[-1], 0)
        self.assertEqual(count, 1)


class ModulePGRebuildTest(TestCase):
    def setUp(self):
        self.module = mock.MagicMock(spec=Module)
        self.module.log = mock.MagicMock()
        self.module.metrics = Module._setup_static_metrics(self.module)
        self.module.pg_rebuild = PGRebuildTracker()
        self.module._update_pg_rebuild = Module._update_pg_rebuild.__get__(self.module)
        self.module.get_pg_rebuild = Module.get_pg_rebuild.__get__(self.module)
        self.module.notify = Module.notify.__get__(self.module)

    def _set_cluster(self, by_state, pgs, ready=True):
        pools = {}
        for pgid, st in pgs.items():
            pools.setdefault(pool_of(pgid), {})[st] = 1
        data = {
            'pg_summary': {'all': by_state, 'by_pool': pools},
            'pg_progress': {'pg_ready': ready,
                            'pgs': {p: {'state': s} for p, s in pgs.items()}},
        }
        self.module.get.side_effect = lambda what: data[what]

    def test_idle_cluster_does_not_fetch_per_pg_states(self):
        self._set_cluster({CLEAN: 2}, {'1.0': CLEAN, '1.1': CLEAN})
        self.module._update_pg_rebuild()
        self.module.get.assert_called_once_with('pg_summary')

    def test_per_pg_states_fetched_while_rebuilding(self):
        self._set_cluster({DEGRADED: 1}, {'1.0': DEGRADED})
        self.module._update_pg_rebuild()
        self.module.get.assert_any_call('pg_progress')
        self.assertTrue(self.module.pg_rebuild.has_active())

    def test_not_ready_is_ignored(self):
        self._set_cluster({DEGRADED: 1}, {'1.0': DEGRADED}, ready=False)
        self.module._update_pg_rebuild()
        self.assertFalse(self.module.pg_rebuild.has_active())

    def test_other_notifications_ignored(self):
        self.module.notify(mock.sentinel.other, '')
        self.module.get.assert_not_called()

    def test_errors_in_notify_are_logged_not_raised(self):
        self.module.get.side_effect = RuntimeError('boom')
        from mgr_module import NotifyType
        self.module.notify(NotifyType.pg_summary, '')
        self.module.log.exception.assert_called_once()

    def test_metrics_series_count_is_per_pool(self):
        pgs = {'%d.%x' % (p, i): DEGRADED for p in (1, 2) for i in range(500)}
        self._set_cluster({DEGRADED: len(pgs)}, pgs)
        self.module._update_pg_rebuild()
        self.module.get_pg_rebuild()
        m = self.module.metrics
        # (len(BUCKETS) finite + Inf) buckets, per pool; independent of PG count
        self.assertEqual(len(m['pg_rebuild_duration_seconds_bucket'].value),
                         2 * (len(BUCKETS) + 1))
        self.assertEqual(len(m['pg_rebuild_duration_seconds_sum'].value), 2)
        self.assertEqual(len(m['pg_rebuild_duration_seconds_count'].value), 2)
        self.assertEqual(len(m['pg_rebuild_oldest_active_seconds'].value), 2)

    def test_completed_rebuild_is_exported(self):
        self._set_cluster({DEGRADED: 1}, {'1.0': DEGRADED})
        with mock.patch('prometheus.module.time.time', return_value=100.0):
            self.module._update_pg_rebuild()
        self._set_cluster({CLEAN: 1}, {'1.0': CLEAN})
        with mock.patch('prometheus.module.time.time', return_value=140.0):
            self.module._update_pg_rebuild()
            self.module.get_pg_rebuild()
        m = self.module.metrics
        self.assertEqual(m['pg_rebuild_duration_seconds_count'].value[('1',)], 1)
        self.assertEqual(m['pg_rebuild_duration_seconds_sum'].value[('1',)], 40.0)
        self.assertEqual(m['pg_rebuild_duration_seconds_bucket'].value[('1', '60')], 1)
        self.assertEqual(m['pg_rebuild_duration_seconds_bucket'].value[('1', '30')], 0)
        self.assertEqual(m['pg_rebuild_duration_seconds_bucket'].value[('1', '+Inf')], 1)
        self.assertEqual(m['pg_rebuild_oldest_active_seconds'].value, {})

    def test_exposition_format(self):
        self._set_cluster({CLEAN: 1}, {'1.0': CLEAN})
        self.module.get_pg_rebuild()
        out = self.module.metrics['pg_rebuild_duration_seconds_bucket'].str_expfmt()
        self.assertIn('ceph_pg_rebuild_duration_seconds_bucket{pool_id="1",le="10"} 0', out)
        self.assertIn('ceph_pg_rebuild_duration_seconds_bucket{pool_id="1",le="+Inf"} 0', out)
        self.assertIsInstance(self.module.metrics['pg_rebuild_oldest_active_seconds'], Metric)
