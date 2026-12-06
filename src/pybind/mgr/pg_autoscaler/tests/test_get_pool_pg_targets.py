# python unit test
from types import SimpleNamespace
from typing import Any, Dict, List
import pytest
from tests import mock
from pg_autoscaler import module


ROOT_ID = 0
THRESHOLD = 3.0


class TestGetPoolPgTargets(object):

    def setup_method(self):
        self.autoscaler = module.PgAutoscaler('module_name', 0, 0)
        self.log = mock.MagicMock()
        patcher = mock.patch.object(
            module.PgAutoscaler, 'log', new_callable=mock.PropertyMock,
            return_value=self.log)
        patcher.start()
        self.patcher = patcher

    def teardown_method(self):
        self.patcher.stop()

    def run_get_pool_pg_targets(
            self,
            pg_num_target: int,
            final_pg_target: int,
            final_ratio: float,
            autoscale_mode: str,
    ) -> Dict[str, Any]:
        pool = {
            'pool': 1,
            'pool_name': 'pool1',
            'pg_num_target': pg_num_target,
            'pg_autoscale_mode': autoscale_mode,
            'size': 1,
            'options': {},
        }
        root_map = {ROOT_ID: SimpleNamespace(pg_left=1000, capacity=1000)}
        pool_metrics = {
            1: {
                'target_bytes': 0,
                'raw_used_rate': 1.0,
                'actual_raw_used': 0,
                'actual_capacity_ratio': 0.0,
                'pool_raw_used': 0,
                'capacity_ratio': 0.0,
                'target_ratio': 0.0,
                'bulk': False,
            },
        }
        with mock.patch.object(
                self.autoscaler,
                '_calculate_final_pool_pg_target',
                return_value=([final_ratio], [final_pg_target],
                              [final_pg_target], [pool])):
            ret: List[Dict[str, Any]] = self.autoscaler._get_pool_pg_targets(
                root_map, [], THRESHOLD, 'first', {ROOT_ID: {}}, pool_metrics)
        assert len(ret) == 1
        return ret[0]

    def warnings(self) -> List[str]:
        return [c.args[0] % c.args[1:]
                for c in self.log.warning.call_args_list]

    def test_would_adjust_when_all_checks_pass(self):
        out = self.run_get_pool_pg_targets(32, 256, 0.5, 'on')
        assert out['would_adjust'] is True
        assert not self.log.warning.called

    @pytest.mark.parametrize('mode', ['warn', 'off'])
    def test_no_adjust_when_autoscale_mode_not_on(self, mode):
        out = self.run_get_pool_pg_targets(32, 256, 0.5, mode)
        assert out['would_adjust'] is False
        msgs = self.warnings()
        assert len(msgs) == 1
        assert "pg_autoscale_mode is '%s' instead of 'on'" % mode in msgs[0]

    @pytest.mark.parametrize('ratio', [-0.1, 1.5])
    def test_no_adjust_when_final_ratio_out_of_range(self, ratio):
        out = self.run_get_pool_pg_targets(32, 256, ratio, 'on')
        assert out['would_adjust'] is False
        msgs = self.warnings()
        assert len(msgs) == 1
        assert 'outside the valid range' in msgs[0]

    def test_no_adjust_when_below_threshold(self):
        # 64 is only 2x of 32, which does not exceed the threshold of 3
        out = self.run_get_pool_pg_targets(32, 64, 0.5, 'on')
        assert out['would_adjust'] is False
        msgs = self.warnings()
        assert len(msgs) == 1
        assert 'does not vary from current PG_NUM value 32' in msgs[0]
        assert 'recommended PG_NUM target value 64' in msgs[0]

    def test_scale_down_below_threshold_message_arguments(self):
        # recommendation (2048) is lower than the current value (4096) but
        # not by more than the threshold, so it must not scale
        out = self.run_get_pool_pg_targets(4096, 2048, 0.5, 'on')
        assert out['would_adjust'] is False
        msgs = self.warnings()
        assert len(msgs) == 1
        assert 'recommended PG_NUM target value 2048' in msgs[0]
        assert 'current PG_NUM value 4096' in msgs[0]

    def test_multiple_reasons_are_all_logged(self):
        out = self.run_get_pool_pg_targets(32, 64, 1.5, 'warn')
        assert out['would_adjust'] is False
        assert len(self.warnings()) == 3

    def test_no_warning_when_target_unchanged(self):
        out = self.run_get_pool_pg_targets(32, 32, 0.5, 'warn')
        assert out['would_adjust'] is False
        assert not self.log.warning.called


def pool(name, pool_id, ratio=0, size=3, mode='warn', root=-1,
         minimum=None, maximum=None, bulk=True, bias=1, used=0, target_bytes=0):
    options = {'target_size_ratio': ratio, 'pg_autoscale_bias': bias}
    if minimum is not None:
        options['pg_num_min'] = minimum
    if maximum is not None:
        options['pg_num_max'] = maximum
    if target_bytes:
        options['target_size_bytes'] = target_bytes
    return {
        'pool': pool_id, 'pool_name': name, 'pg_num': 4096,
        'pg_num_target': 4096, 'size': size, 'crush_rule': root,
        'pg_autoscale_mode': mode, 'flags_names': 'bulk' if bulk else '',
        'options': options, 'used_for_test': used,
    }


@pytest.fixture
def cluster():
    autoscaler = module.PgAutoscaler('module_name', 0, 0)
    autoscaler.mon_target_pg_per_osd = 100
    autoscaler.osd_pool_default_pg_num = 32
    autoscaler.threshold = 3.0
    autoscaler.has_noautoscale_flag = mock.Mock(return_value=False)
    autoscaler.mon_command = mock.Mock(return_value=(0, '', ''))
    autoscaler.set_health_checks = mock.Mock()
    autoscaler.remote = mock.Mock()

    def run(pools, roots):
        crush = mock.Mock()
        crush.get_rule_by_id.side_effect = lambda rule: {'rule_name': str(rule)}
        crush.get_rule_root.side_effect = lambda name: int(name)
        crush.get_osds_under.side_effect = lambda root: roots[root]
        osdmap = mock.Mock()
        osdmap.get_crush.return_value = crush
        osdmap.pool_raw_used_rate.side_effect = lambda pool_id: next(
            p['size'] for p in pools.values() if p['pool'] == pool_id)
        osdmap.get_require_osd_release.return_value = 'tentacle'
        osds = set(osd for members in roots.values() for osd in members)
        stats = {'osd_stats': [{'osd': osd, 'kb': 1024} for osd in osds]}
        df = {'pools': [{'id': p['pool'], 'stats': {'bytes_used': p['used_for_test']}}
                        for p in pools.values()]}
        autoscaler.get = mock.Mock(side_effect=lambda key: {'osd_stats': stats, 'df': df}[key])
        status, root_map = autoscaler._get_pool_status(osdmap, pools)
        autoscaler._maybe_adjust(osdmap, pools)
        checks = autoscaler.set_health_checks.call_args.args[0]
        return ({p['pool_name']: p for p in status}, root_map,
                checks.get('PG_AUTOSCALER_CONSTRAINT_CONFLICT', {}).get('detail', []))
    return autoscaler, run


@pytest.mark.parametrize('reverse', [False, True])
def test_pg_num_min_constraint_starves_bulk_pool(cluster, reverse):
    autoscaler, run = cluster
    ec = pool('data.ec', 2 if reverse else 1, 0.50, size=8, minimum=4096)
    rep = pool('data.rep', 1 if reverse else 2, 0.35)
    pools = {p['pool_name']: p for p in ([rep, ec] if reverse else [ec, rep])}
    status, roots, conflicts = run(
        {name: dict(p, crush_rule=-24) for name, p in pools.items()}, {-24: list(range(342))})
    assert roots[-24].pg_target == 34200
    assert status['data.ec']['pg_num_final'] == 4096
    assert status['data.ec']['pg_num_final'] * ec['size'] == 32768
    assert status['data.rep']['pg_num_final'] == 256
    assert len(conflicts) == 1
    assert all(text in conflicts[0] for text in
               ('-24', 'data.ec', 'pg_num_min 4096', '32768', '34200',
                '20117', 'Other managed pools are recommended 768 raw PGs versus 12288'))
    assert not autoscaler.mon_command.called


def test_pg_num_max_constraint_limits_bulk_pool(cluster):
    _, run = cluster
    # 256 OSDs at 96 raw PGs each give a budget of 24576.
    autoscaler, _ = cluster
    autoscaler.mon_target_pg_per_osd = 96
    pools = {p['pool_name']: p for p in [
        pool('a', 1, 0.75, maximum=512),
        pool('b', 2, 0.25)]}
    status, roots, conflicts = run(pools, {-1: list(range(256))})
    assert roots[-1].pg_target == 24576
    assert status['a']['pg_num_final'] == 512
    assert status['b']['pg_num_final'] == 4096
    assert sum(p['pg_num_final'] * 3 for p in status.values()) == 13824
    assert len(conflicts) == 1
    assert all(text in conflicts[0] for text in
               ('pool a', 'pg_num_max 512', '1536', '18432', '16896',
                '10752 raw PGs unallocated'))


@pytest.mark.parametrize('minimum,maximum', [(64, None), (None, 8192)])
def test_harmless_constraints_do_not_warn(cluster, minimum, maximum):
    _, run = cluster
    pools = {'a': pool('a', 1, 0.5, minimum=minimum, maximum=maximum),
             'b': pool('b', 2, 0.5)}
    _, _, conflicts = run(pools, {-1: list(range(100))})
    assert conflicts == []


def test_rounding_candidate_change_alone_does_not_warn(cluster):
    _, run = cluster
    pools = {'a': pool('a', 1, 0.5), 'b': pool('b', 2, 0.5)}
    baseline, _, _ = run(pools, {-1: list(range(100))})
    pools['a']['options']['pg_num_min'] = 2048
    constrained, _, conflicts = run(pools, {-1: list(range(100))})
    assert baseline['a']['pg_num_final'] == 1024
    assert constrained['a']['pg_num_final'] == 2048
    assert not conflicts


def test_mandatory_minimums_and_unmanaged_reservation(cluster):
    _, run = cluster
    pools = {'a': pool('a', 1, minimum=2048),
             'b': pool('b', 2, minimum=2048),
             'fixed': pool('fixed', 3, mode='off', bias=4, maximum=512)}
    status, roots, conflicts = run(pools, {-1: list(range(100))})
    assert status['fixed']['pg_num_final'] == 4096
    assert roots[-1].pg_left == 10000 - (4096 + 2048 + 2048) * 3
    assert any('requires 24576 raw PGs' in c and 'budget of 10000' in c
               for c in conflicts)


def test_combined_minimums_overcommit_without_unmanaged_pools(cluster):
    _, run = cluster
    pools = {'a': pool('a', 1, minimum=2048),
             'b': pool('b', 2, minimum=2048)}
    _, _, conflicts = run(pools, {-1: list(range(100))})
    assert any('requires 12288 raw PGs' in c and 'budget of 10000' in c
               for c in conflicts)


def test_candidate_overcommit_is_not_mandatory_overcommit(cluster):
    _, run = cluster
    pools = {'a': pool('a', 1, 0.5, minimum=4096, mode='on'),
             'b': pool('b', 2, 0.5, mode='on')}
    status, roots, conflicts = run(pools, {-1: list(range(150))})
    assert roots[-1].pg_left == 15000 - 3 * (4096 + 2048)
    assert not any('fixed unmanaged pool targets' in c for c in conflicts)
    assert any('pool a pg_num_min' in c for c in conflicts)
    assert all(not p['would_adjust'] for p in status.values())


def test_depleted_budget_never_reports_negative_preference(cluster):
    _, run = cluster
    pools = {'fixed': pool('fixed', 1, mode='off'),
             'a': pool('a', 2, minimum=1024)}
    _, _, conflicts = run(pools, {-1: list(range(100))})
    assert any('preference 0 raw PGs' in c for c in conflicts)
    assert not any('preference -' in c for c in conflicts)


def test_zero_budget_reports_undefined_minimum_share(cluster):
    autoscaler, run = cluster
    autoscaler.mon_target_pg_per_osd = 0
    pools = {'a': pool('a', 1, minimum=64)}
    _, _, conflicts = run(pools, {-1: [0]})
    assert any('requires 192 raw PGs' in c and 'budget of 0' in c for c in conflicts)
    assert any('undefined percentage of budget 0' in c for c in conflicts)


@pytest.mark.parametrize('used,capacity_ratio,ideal', [
    (40, 0.4, 8000),
    (10, 0.3, 6000),
])
def test_preference_uses_actual_usage_target_bytes_and_bias(cluster, used, capacity_ratio, ideal):
    _, run = cluster
    pools = {'a': pool('a', 1, bulk=False, maximum=512, bias=2,
                       used=used * 1024 * 1024, target_bytes=10 * 1024 * 1024),
             'b': pool('b', 2, ratio=0.5)}
    status, _, conflicts = run(pools, {-1: list(range(100))})
    assert status['a']['capacity_ratio'] == pytest.approx(capacity_ratio)
    assert status['b']['effective_target_ratio'] == pytest.approx(0.7)
    assert any('pool a' in c and f'preference {ideal} raw PGs' in c for c in conflicts)


@pytest.mark.parametrize('ratio,minimum,expected', [(0.01, 64, False), (0.1, 512, True)])
def test_minimum_materiality_threshold(cluster, ratio, minimum, expected):
    _, run = cluster
    pools = {'a': pool('a', 1, ratio, minimum=minimum, bulk=False),
             'b': pool('b', 2, 1 - ratio)}
    _, _, conflicts = run(pools, {-1: list(range(100))})
    assert any('pool a pg_num_min' in c for c in conflicts) is expected


def test_bulk_preference_uses_fourth_pass(cluster):
    _, run = cluster
    pools = {'a': pool('a', 1, 0.1, maximum=256),
             'b': pool('b', 2, 0.9)}
    _, _, conflicts = run(pools, {-1: list(range(100))})
    assert any('pool a' in c and 'preference 3856 raw PGs' in c for c in conflicts)


def test_no_explicit_constraints_preserves_allocation(cluster):
    _, run = cluster
    pools = {'a': pool('a', 1, 0.50, size=8),
             'b': pool('b', 2, 0.35)}
    status, roots, conflicts = run(pools, {-1: list(range(342))})
    assert {name: p['pg_num_final'] for name, p in status.items()} == {
        'a': 2048, 'b': 4096}
    assert roots[-1].pg_left == 34200 - 2048 * 8 - 4096 * 3
    assert not conflicts


@pytest.mark.parametrize('overlap', [False, True])
def test_conflicts_are_per_root(cluster, overlap):
    _, run = cluster
    pools = {'a': pool('a', 1, 0.5, minimum=4096, root=-1),
             'b': pool('b', 2, 0.5, root=-1),
             'c': pool('c', 3, root=-2)}
    roots = {-1: list(range(100)), -2: list(range(50, 150)) if overlap else list(range(100, 200))}
    _, root_map, conflicts = run(pools, roots)
    assert root_map[-1].pg_target == (7500 if overlap else 10000)
    assert root_map[-2].pg_target == (7500 if overlap else 10000)
    assert conflicts
    assert all('root -1 ' in c for c in conflicts)


def test_warning_clears_and_warn_on_recommendations_match(cluster):
    autoscaler, run = cluster
    pools = {'a': pool('a', 1, 0.50, size=8, minimum=4096),
             'b': pool('b', 2, 0.35)}
    warn_status, _, conflicts = run(pools, {-1: list(range(342))})
    assert conflicts
    assert not autoscaler.mon_command.called
    pools['a']['pg_autoscale_mode'] = 'on'
    pools['b']['pg_autoscale_mode'] = 'on'
    on_status, _, conflicts = run(pools, {-1: list(range(342))})
    assert {n: p['pg_num_final'] for n, p in warn_status.items()} == {
        n: p['pg_num_final'] for n, p in on_status.items()}
    assert conflicts
    assert not on_status['b']['would_adjust']
    assert not autoscaler.mon_command.called
    assert 'scale-downs paused' in autoscaler.set_health_checks.call_args.args[0][
        'PG_AUTOSCALER_CONSTRAINT_CONFLICT']['summary']
    pools['a']['options'].pop('pg_num_min')
    pools['b']['pg_num'] = pools['b']['pg_num_target'] = 16384
    status, _, conflicts = run(pools, {-1: list(range(342))})
    assert not conflicts
    assert 'PG_AUTOSCALER_CONSTRAINT_CONFLICT' not in autoscaler.set_health_checks.call_args.args[0]
    assert status['b']['would_adjust']
    autoscaler.mon_command.assert_called_once_with({
        'prefix': 'osd pool set', 'pool': 'b', 'var': 'pg_num', 'val': '4096'})


def test_conflict_blocks_only_downscales_on_affected_root(cluster):
    autoscaler, run = cluster
    pools = {'a': pool('a', 1, 0.50, size=8, minimum=4096, mode='on', root=-1),
             'b': pool('b', 2, 0.35, mode='on', root=-1),
             'c': pool('c', 3, mode='on', root=-2)}
    pools['a']['pg_num'] = pools['a']['pg_num_target'] = 32
    pools['c']['pg_num'] = pools['c']['pg_num_target'] = 16384
    status, _, conflicts = run(pools, {-1: list(range(342)), -2: list(range(342, 442))})
    assert conflicts
    assert status['a']['would_adjust']
    assert status['b']['pg_num_final'] == 256
    assert not status['b']['would_adjust']
    assert status['c']['would_adjust']
    assert autoscaler.mon_command.call_args_list == [
        mock.call({'prefix': 'osd pool set', 'pool': 'a', 'var': 'pg_num', 'val': '4096'}),
        mock.call({'prefix': 'osd pool set', 'pool': 'c', 'var': 'pg_num', 'val': '2048'}),
    ]


@pytest.mark.parametrize('source_mode', ['on', 'warn'])
def test_maximum_conflict_blocks_other_pool_downscale(cluster, source_mode):
    autoscaler, run = cluster
    autoscaler.mon_target_pg_per_osd = 96
    pools = {'a': pool('a', 1, 0.75, maximum=512, mode=source_mode),
             'b': pool('b', 2, 0.25, mode='on')}
    pools['a']['pg_num'] = pools['a']['pg_num_target'] = 512
    pools['b']['pg_num'] = pools['b']['pg_num_target'] = 16384
    status, _, conflicts = run(pools, {-1: list(range(256))})
    assert any('pg_num_max' in c for c in conflicts)
    assert status['b']['pg_num_final'] == 4096
    assert not status['b']['would_adjust']
    assert not autoscaler.mon_command.called


def test_conflict_does_not_block_overlapping_root(cluster):
    autoscaler, run = cluster
    pools = {'a': pool('a', 1, 0.50, size=8, minimum=4096, root=-1),
             'b': pool('b', 2, 0.35, mode='on', root=-1),
             'c': pool('c', 3, mode='on', root=-2)}
    pools['c']['pg_num'] = pools['c']['pg_num_target'] = 16384
    status, roots, conflicts = run(
        pools, {-1: list(range(392)), -2: list(range(342, 442))})
    assert roots[-1].pg_target == 36700
    assert roots[-2].pg_target == 7500
    assert conflicts
    assert not roots[-2].constraint_conflicts
    assert status['b']['pg_num_final'] == 1024
    assert not status['b']['would_adjust']
    assert status['c']['would_adjust']
    autoscaler.mon_command.assert_called_once_with({
        'prefix': 'osd pool set', 'pool': 'c', 'var': 'pg_num', 'val': '2048'})


def test_mandatory_overcommit_blocks_earlier_pass_downscale(cluster):
    autoscaler, run = cluster
    pools = {'a': pool('a', 1, 0.01, bulk=False, mode='on'),
             'b': pool('b', 2, 0.99, minimum=4096, mode='on')}
    status, _, conflicts = run(pools, {-1: list(range(100))})
    assert any('requires 12384 raw PGs' in c for c in conflicts)
    assert status['a']['pg_num_final'] == 32
    assert not status['a']['would_adjust']
    assert not autoscaler.mon_command.called
