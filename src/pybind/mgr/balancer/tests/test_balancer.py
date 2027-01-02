import copy
import errno
import hashlib
import math
import random
from typing import Any, Dict, List, Optional, Tuple
from unittest import mock

import pytest

from mgr_module import CommandResult
from balancer import module as balancer_module
from balancer.module import Eval, MappingState, Module, MsPlan, Plan


class CRUSHMap:
    # mgr_module.CRUSHMap derives from a C++ type that is only a mock in
    # unit tests, which would turn these constants and static helpers into
    # mocks too.  Mirror the parts of it that the balancer uses.
    ITEM_NONE = 0x7fffffff
    DEFAULT_CHOOSE_ARGS = '-1'

    @staticmethod
    def have_default_choose_args(dump: Dict[str, Any]) -> bool:
        return CRUSHMap.DEFAULT_CHOOSE_ARGS in dump.get('choose_args', {})

    @staticmethod
    def get_default_choose_args(dump: Dict[str, Any]) -> List[Dict[str, Any]]:
        return dump['choose_args'].get(CRUSHMap.DEFAULT_CHOOSE_ARGS, [])


# The balancer reads everything it needs from an OSDMap and its CRUSHMap,
# both of which wrap C++ objects in a running mgr.  The fakes below provide
# just the calls the module makes, with a small straw2-like placement so
# that changing compat weight-set weights really moves PGs around.

class FakeIncremental:
    def __init__(self) -> None:
        self.osd_reweights: Dict[int, float] = {}
        self.compat_ws: Dict[int, float] = {}
        self.new_pg_upmap_items: List[Dict[str, Any]] = []

    def set_osd_reweights(self, weights: Dict[int, float]) -> None:
        self.osd_reweights = dict(weights)

    def set_crush_compat_weight_set_weights(self, weights: Dict[int, float]) -> None:
        self.compat_ws = dict(weights)

    def dump(self) -> Dict[str, Any]:
        return {
            'new_pg_upmap_items': self.new_pg_upmap_items,
            'old_pg_upmap_items': [],
            'new_pg_upmap_primaries': [],
            'old_pg_upmap_primaries': [],
        }


class FakeCrush:
    def __init__(self, roots: Dict[str, Tuple[int, Dict[int, float]]],
                 compat_ws: Optional[Dict[int, float]]) -> None:
        self.roots = roots
        self.compat_ws = compat_ws

    def dump(self) -> Dict[str, Any]:
        buckets = []
        choose_args = []
        for name, (rid, osds) in self.roots.items():
            items = sorted(osds)
            buckets.append({
                'id': rid,
                'name': name,
                'items': [{'id': o, 'weight': osds[o]} for o in items],
            })
            if self.compat_ws is not None:
                choose_args.append({
                    'bucket_id': rid,
                    'weight_set': [[self.compat_ws[o] for o in items]],
                })
        d: Dict[str, Any] = {'buckets': buckets, 'choose_args': {}}
        if self.compat_ws is not None:
            d['choose_args'][CRUSHMap.DEFAULT_CHOOSE_ARGS] = choose_args
        return d

    def find_takes(self) -> List[int]:
        return [rid for rid, _ in self.roots.values()]

    def get_item_name(self, item: int) -> str:
        for name, (rid, _) in self.roots.items():
            if rid == item:
                return name
        raise KeyError(item)

    def _osds(self, rootid: int) -> Dict[int, float]:
        return self.roots[self.get_item_name(rootid)][1]

    def get_take_weight_osd_map(self, rootid: int) -> Dict[int, float]:
        osds = self._osds(rootid)
        total = sum(osds.values())
        return {o: w / total for o, w in osds.items()}

    def get_item_weight(self, item: int) -> float:
        return sum(self._osds(item).values())


def _draw(pgid: str, osd: int) -> float:
    h = hashlib.md5(('%s/%d' % (pgid, osd)).encode()).digest()
    return (int.from_bytes(h[:8], 'little') + 1) / float(2 ** 64 + 1)


class FakeOSDMap:
    def __init__(self,
                 roots: Dict[str, Tuple[int, Dict[int, float]]],
                 pools: List[Dict[str, Any]],
                 reweights: Optional[Dict[int, float]] = None,
                 compat_ws: Optional[Dict[int, float]] = None,
                 with_choose_args: bool = True,
                 epoch: int = 10) -> None:
        self.roots = roots
        self.pools = pools
        all_osds = {o: w for _, osds in roots.values() for o, w in osds.items()}
        self.reweights = reweights or {o: 1.0 for o in all_osds}
        if compat_ws is None and with_choose_args:
            compat_ws = dict(all_osds)
        self.compat_ws = compat_ws
        self.epoch = epoch
        # pool id -> number of upmap changes calc_pg_upmaps() can find
        self.upmap_budget: Dict[int, int] = {}
        self.upmap_calls: List[Tuple[int, int, List[str]]] = []

    def dump(self) -> Dict[str, Any]:
        return {
            'epoch': self.epoch,
            'pools': copy.deepcopy(self.pools),
            'osds': [{'osd': o, 'weight': w} for o, w in sorted(self.reweights.items())],
        }

    def get_epoch(self) -> int:
        return self.epoch

    def get_crush_version(self) -> int:
        return 1

    def get_crush(self) -> FakeCrush:
        return FakeCrush(self.roots, self.compat_ws)

    def _root_of(self, poolid: int) -> Tuple[int, Dict[int, float]]:
        pool = next(p for p in self.pools if p['pool'] == poolid)
        return self.roots[pool['root']]

    def get_pools_by_take(self, rootid: int) -> List[int]:
        return [p['pool'] for p in self.pools if self.roots[p['root']][0] == rootid]

    def map_pool_pgs_up(self, poolid: int) -> Dict[str, List[int]]:
        pool = next(p for p in self.pools if p['pool'] == poolid)
        _, osds = self._root_of(poolid)
        ws = self.compat_ws if self.compat_ws is not None else osds
        r = {}
        for ps in range(pool['pg_num']):
            pgid = '%d.%x' % (poolid, ps)
            # straw2: every osd draws ln(u) / weight, the longest straws win
            candidates = [o for o in osds if ws[o] > 0 and self.reweights[o] > 0]
            candidates.sort(key=lambda o: -math.log(_draw(pgid, o)) / ws[o])
            r[pgid] = candidates[:pool['size']]
        return r

    def new_incremental(self) -> FakeIncremental:
        return FakeIncremental()

    def apply_incremental(self, inc: FakeIncremental) -> 'FakeOSDMap':
        reweights = dict(self.reweights)
        reweights.update(inc.osd_reweights)
        compat_ws = dict(self.compat_ws or {})
        compat_ws.update(inc.compat_ws)
        m = FakeOSDMap(self.roots, self.pools, reweights, compat_ws,
                       epoch=self.epoch + 1)
        return m

    def calc_pg_upmaps(self, inc: FakeIncremental, max_deviation: int,
                       max_iterations: int, pools: List[str]) -> int:
        self.upmap_calls.append((max_deviation, max_iterations, list(pools)))
        poolid = next(p['pool'] for p in self.pools if p['pool_name'] == pools[0])
        did = min(max_iterations, self.upmap_budget.get(poolid, 0))
        for i in range(did):
            inc.new_pg_upmap_items.append({
                'pgid': '%d.%x' % (poolid, i),
                'mappings': [{'from': 0, 'to': 1}],
            })
        return did


def _pool(poolid: int, name: str, pg_num: int = 64, size: int = 2,
          root: str = 'default', **kw: Any) -> Dict[str, Any]:
    p = {
        'pool': poolid,
        'pool_name': name,
        'crush_rule': 0,
        'pg_num': pg_num,
        'pg_num_target': pg_num,
        'size': size,
        'root': root,
    }
    p.update(kw)
    return p


def _stats(osdmap: FakeOSDMap, objects_per_pg: int = 10,
           bytes_per_object: int = 4096) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    pg_stats = []
    for p in osdmap.pools:
        for ps in range(p['pg_num']):
            pg_stats.append({
                'pgid': '%d.%x' % (p['pool'], ps),
                'stat_sum': {'num_objects': objects_per_pg,
                             'num_bytes': objects_per_pg * bytes_per_object},
            })
    pool_stats = [{'poolid': p['pool']} for p in osdmap.pools]
    return {'pg_stats': pg_stats}, {'pool_stats': pool_stats}


def _state(osdmap: FakeOSDMap, desc: str = 'test') -> MappingState:
    pg_stats, pool_stats = _stats(osdmap)
    return MappingState(osdmap, pg_stats, pool_stats, desc)


def _pg_status(pools: List[Dict[str, Any]], **ratios: float) -> Dict[str, Any]:
    status: Dict[str, Any] = {
        'pgs_by_pool_state': [
            {'pool_id': p['pool'],
             'pg_state_counts': [{'state_name': 'active+clean',
                                  'count': p['pg_num']}]}
            for p in pools
        ],
        'pgs_by_state': [{'state_name': 'active+clean',
                          'count': sum(p['pg_num'] for p in pools)}],
    }
    status.update(ratios)
    return status


FOUR_OSDS = {'default': (-1, {0: 1.0, 1: 1.0, 2: 1.0, 3: 1.0})}


@pytest.fixture(autouse=True)
def crushmap():
    with mock.patch.object(balancer_module, 'CRUSHMap', CRUSHMap):
        yield


class Options(dict):
    """
    Module and ceph options for one test, starting from the defaults.
    """

    def __init__(self) -> None:
        super().__init__({o['name']: o.get('default') for o in Module.MODULE_OPTIONS})
        self['target_max_misplaced_ratio'] = 0.05


@pytest.fixture()
def options():
    return Options()


@pytest.fixture()
def module(options):
    m = Module('balancer', 0, 0)
    with mock.patch.object(m, 'get_module_option', side_effect=options.__getitem__), \
            mock.patch.object(m, 'get_ceph_option', side_effect=options.__getitem__):
        yield m


def _set_get(m: Module, **data: Any) -> None:
    m.get = mock.MagicMock(side_effect=lambda what: data[what])


class TestCalcStats:
    def test_even_distribution_scores_zero(self):
        pe = Eval(mock.MagicMock())
        target = {0: 0.25, 1: 0.25, 2: 0.25, 3: 0.25}
        count = {t: {o: 0.25 for o in target} for t in ('pgs', 'objects', 'bytes')}
        total = {'pgs': 1, 'objects': 1, 'bytes': 1}
        stats = pe.calc_stats(count, target, total)
        for t in ('pgs', 'objects', 'bytes'):
            assert stats[t]['score'] == 0
            assert stats[t]['stddev'] == 0

    def test_overfull_device_raises_score(self):
        pe = Eval(mock.MagicMock())
        target = {0: 0.25, 1: 0.25, 2: 0.25, 3: 0.25}
        even = {o: 0.25 for o in target}
        skewed = {0: 0.55, 1: 0.15, 2: 0.15, 3: 0.15}
        total = {'pgs': 1, 'objects': 1, 'bytes': 1}
        stats = pe.calc_stats({'pgs': skewed, 'objects': even, 'bytes': even},
                              target, total)
        assert 0 < stats['pgs']['score'] < 1
        assert stats['pgs']['max'] == 0.55
        assert stats['pgs']['min'] == 0.15
        assert stats['objects']['score'] == 0

    def test_score_is_weighted_by_target(self):
        # an osd with twice the weight should hold twice the data
        pe = Eval(mock.MagicMock())
        target = {0: 0.5, 1: 0.25, 2: 0.25}
        count = {t: {0: 0.5, 1: 0.25, 2: 0.25} for t in ('pgs', 'objects', 'bytes')}
        total = {'pgs': 1, 'objects': 1, 'bytes': 1}
        assert pe.calc_stats(count, target, total)['pgs']['score'] == 0

    def test_score_of_overfull_devices(self):
        # osd.0 is 10% and osd.1 40% over their share; each overfull device
        # adds the erf() of how far it is off, scaled by its target weight
        pe = Eval(mock.MagicMock())
        target = {0: 0.5, 1: 0.25, 2: 0.25}
        count = {t: {0: 0.55, 1: 0.35, 2: 0.10} for t in ('pgs', 'objects', 'bytes')}
        total = {'pgs': 1, 'objects': 1, 'bytes': 1}
        stats = pe.calc_stats(count, target, total)['pgs']
        expected = 0.5 * math.erf(0.1 / math.sqrt(2)) + 0.25 * math.erf(0.4 / math.sqrt(2))
        assert stats['score'] == pytest.approx(expected)
        assert stats['sum_weight'] == pytest.approx(0.75)

    def test_empty_totals(self):
        pe = Eval(mock.MagicMock())
        target = {0: 0.5, 1: 0.5}
        count = {t: {0: 0, 1: 0} for t in ('pgs', 'objects', 'bytes')}
        total = {'pgs': 0, 'objects': 0, 'bytes': 0}
        stats = pe.calc_stats(count, target, total)
        assert stats['bytes'] == {'max': 0, 'min': 0, 'avg': 0, 'stddev': 0,
                                  'sum_weight': 0, 'score': 0}


class TestMappingState:
    def test_skips_pools_without_stats(self):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'a'), _pool(2, 'b')])
        pg_stats, _ = _stats(osdmap)
        ms = MappingState(osdmap, pg_stats, {'pool_stats': [{'poolid': 1}]})
        assert ms.poolids == {1}
        assert set(ms.pg_up_by_poolid) == {1}
        assert len(ms.pg_up) == 64

    def test_calc_misplaced_from(self):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'a', pg_num=8)])
        before = _state(osdmap)
        assert before.calc_misplaced_from(before) == 0.0
        after = _state(osdmap)
        for pgid in list(after.pg_up)[:2]:
            after.pg_up[pgid] = [9, 9]
        assert after.calc_misplaced_from(before) == 2 / 8

    def test_calc_misplaced_from_empty(self):
        osdmap = FakeOSDMap(FOUR_OSDS, [])
        ms = _state(osdmap)
        assert ms.calc_misplaced_from(ms) == 0.0


class TestCalcEval:
    def test_unbalanced_map_has_positive_score(self, module):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd')])
        pe = module.calc_eval(_state(osdmap), [])
        assert pe.pool_roots == {'rbd': ['default']}
        assert pe.root_pools == {'default': ['rbd']}
        assert pe.target_by_root['default'] == {0: 0.25, 1: 0.25, 2: 0.25, 3: 0.25}
        # 64 PGs x 2 replicas
        assert pe.total_by_pool['rbd']['pgs'] == 128
        assert pe.total_by_root['default']['pgs'] == 128
        assert sum(pe.count_by_pool['rbd']['pgs'].values()) == 128
        assert pe.total_by_pool['rbd']['objects'] == 128 * 10
        assert 0 < pe.score < 1

    def test_balanced_map_scores_zero(self, module):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd', pg_num=4)])
        ms = _state(osdmap)
        # every osd holds exactly two PG instances
        for i, pgid in enumerate(sorted(ms.pg_up)):
            ms.pg_up[pgid] = ms.pg_up_by_poolid[1][pgid] = [i, (i + 1) % 4]
        pe = module.calc_eval(ms, [])
        assert pe.score == 0
        assert pe.show().startswith('test score 0.000000')

    def test_only_requested_pools(self, module):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'a'), _pool(2, 'b')])
        pe = module.calc_eval(_state(osdmap), ['b'])
        assert pe.pool_name == {2: 'b'}
        assert list(pe.total_by_pool) == ['b']

    def test_no_matching_pools(self, module):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'a')])
        pe = module.calc_eval(_state(osdmap), ['missing'])
        assert pe.score == 0.0
        assert pe.total_by_root == {}

    def test_out_osd_has_no_target(self, module):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd')],
                            reweights={0: 1.0, 1: 1.0, 2: 1.0, 3: 0.0})
        pe = module.calc_eval(_state(osdmap), [])
        assert set(pe.target_by_root['default']) == {0, 1, 2}
        assert 3 not in pe.count_by_pool['rbd']['pgs']

    def test_item_none_is_ignored(self, module):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd', pg_num=4)])
        ms = _state(osdmap)
        for pgid in ms.pg_up_by_poolid[1]:
            ms.pg_up_by_poolid[1][pgid] = [0, CRUSHMap.ITEM_NONE]
        pe = module.calc_eval(ms, [])
        assert pe.count_by_pool['rbd']['pgs'] == {0: 4}
        assert pe.total_by_root['default']['pgs'] == 4

    def test_score_averages_metrics_and_roots(self, module, options):
        roots = {
            'ssd': (-1, {0: 1.0, 1: 1.0, 2: 1.0}),
            'hdd': (-2, {3: 1.0, 4: 1.0, 5: 1.0}),
        }
        osdmap = FakeOSDMap(roots, [_pool(1, 'fast', root='ssd'),
                                    _pool(2, 'slow', root='hdd')])
        ms = _state(osdmap)
        options['crush_compat_metrics'] = 'pgs'
        pe = module.calc_eval(ms, [])
        assert set(pe.score_by_root) == {'ssd', 'hdd'}
        expected = (pe.score_by_root['ssd']['pgs']
                    + pe.score_by_root['hdd']['pgs']) / 2
        assert pe.score == pytest.approx(expected)

    def test_read_balance_scores(self, module):
        rb = {'score_acting': 1.5, 'score_stable': 1.5, 'optimal_score': 1.0,
              'raw_score_acting': 1.5, 'raw_score_stable': 1.5,
              'primary_affinity_weighted': 1.0, 'average_primary_affinity': 1.0,
              'average_primary_affinity_weighted': 1.0,
              'unrelated': 'ignored'}
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd', read_balance=rb),
                                        _pool(2, 'ec')])
        pe = module.calc_eval(_state(osdmap), [])
        assert pe.read_balance_score_acting_by_pool == {'rbd': 1.5}
        assert 'unrelated' not in pe.read_balance_score_by_pool['rbd']
        assert 'ec' not in pe.read_balance_score_by_pool


class TestPlanCreate:
    def test_upmap_plan_skips_pg_stats(self, module, options):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd')])
        options['mode'] = 'upmap'
        module.get = mock.MagicMock()
        plan = module.plan_create('p', osdmap, ['rbd'])
        assert type(plan) is Plan
        assert plan.mode == 'upmap'
        assert plan.pools == ['rbd']
        # the whole point of the plain Plan is to not pull pg_stats
        module.get.assert_not_called()

    def test_crush_compat_plan_loads_mapping_state(self, module, options):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd')])
        pg_stats, pool_stats = _stats(osdmap)
        _set_get(module, pg_stats=pg_stats, pool_stats=pool_stats)
        options['mode'] = 'crush-compat'
        plan = module.plan_create('p', osdmap, [])
        assert isinstance(plan, MsPlan)
        assert plan.initial.desc == 'plan p initial'
        assert len(plan.initial.pg_up) == 64


class TestOptimizeGuards:
    def _plan(self, mode: str, pools: Optional[List[Dict[str, Any]]] = None) -> Plan:
        osdmap = FakeOSDMap(FOUR_OSDS, pools or [_pool(1, 'rbd')])
        return Plan('p', mode, osdmap, [])

    @pytest.mark.parametrize('ratios,message', [
        ({'unknown_pgs_ratio': 0.1}, 'unknown'),
        ({'degraded_ratio': 0.1}, 'degraded'),
        ({'inactive_pgs_ratio': 0.1}, 'inactive'),
        ({'misplaced_ratio': 0.05}, 'misplaced'),
    ])
    def test_unhealthy_cluster_is_retried_later(self, module, ratios, message):
        plan = self._plan('upmap')
        _set_get(module, pg_status=_pg_status(plan.osdmap.pools, **ratios))
        with mock.patch.object(module, 'do_upmap') as do_upmap:
            r, detail = module.optimize(plan)
        assert r == -errno.EAGAIN
        assert message in detail
        do_upmap.assert_not_called()

    @pytest.mark.parametrize('mode', ['upmap', 'upmap-read'])
    def test_backfill_toofull_overrides_upmap_guards(self, module, mode):
        plan = self._plan(mode)
        status = _pg_status(plan.osdmap.pools, degraded_ratio=0.2,
                            misplaced_ratio=0.5)
        status['pgs_by_state'].append({'state_name': 'active+remapped+backfill_toofull',
                                       'count': 3})
        _set_get(module, pg_status=status)
        with mock.patch.object(module, 'do_upmap', return_value=(0, '')) as do_upmap, \
                mock.patch.object(module, 'do_read_balancing', return_value=(0, '')):
            assert module.optimize(plan) == (0, '')
        do_upmap.assert_called_once_with(plan)

    def test_backfill_toofull_does_not_override_crush_compat(self, module):
        plan = self._plan('crush-compat')
        status = _pg_status(plan.osdmap.pools, degraded_ratio=0.2)
        status['pgs_by_state'].append({'state_name': 'backfill_toofull', 'count': 1})
        _set_get(module, pg_status=status)
        r, detail = module.optimize(plan)
        assert r == -errno.EAGAIN
        assert 'degraded' in detail

    def test_backfill_toofull_does_not_override_unknown(self, module):
        plan = self._plan('upmap')
        status = _pg_status(plan.osdmap.pools, unknown_pgs_ratio=0.1)
        status['pgs_by_state'].append({'state_name': 'backfill_toofull', 'count': 1})
        _set_get(module, pg_status=status)
        assert module.optimize(plan)[0] == -errno.EAGAIN

    def test_mode_none(self, module):
        plan = self._plan('none')
        _set_get(module, pg_status=_pg_status(plan.osdmap.pools))
        assert module.optimize(plan)[0] == -errno.ENOEXEC

    def test_unknown_mode(self, module):
        plan = self._plan('bogus')
        _set_get(module, pg_status=_pg_status(plan.osdmap.pools))
        assert module.optimize(plan)[0] == -errno.EINVAL

    def test_upmap_read_fails_only_if_both_fail(self, module):
        plan = self._plan('upmap-read')
        _set_get(module, pg_status=_pg_status(plan.osdmap.pools))
        with mock.patch.object(module, 'do_upmap', return_value=(-errno.EALREADY, 'u')), \
                mock.patch.object(module, 'do_read_balancing',
                                  return_value=(-errno.EALREADY, 'r')):
            assert module.optimize(plan) == (-errno.EALREADY, 'u')
        with mock.patch.object(module, 'do_upmap', return_value=(-errno.EALREADY, 'u')), \
                mock.patch.object(module, 'do_read_balancing', return_value=(0, '')):
            assert module.optimize(plan) == (0, '')


class TestOptimizeUpmap:
    def _run(self, module: Module, osdmap: FakeOSDMap,
             pools: Optional[List[str]] = None,
             pg_status: Optional[Dict[str, Any]] = None) -> Tuple[Plan, Tuple[int, str]]:
        plan = Plan('p', 'upmap', osdmap, pools or [])
        _set_get(module, pg_status=pg_status or _pg_status(osdmap.pools))
        return plan, module.optimize(plan)

    def test_prepares_upmaps(self, module):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd')])
        osdmap.upmap_budget = {1: 3}
        plan, r = self._run(module, osdmap)
        assert r == (0, '')
        assert osdmap.upmap_calls == [(5, 10, ['rbd'])]
        assert [i['pgid'] for i in plan.inc.dump()['new_pg_upmap_items']] == \
            ['1.0', '1.1', '1.2']

    def test_max_optimizations_is_shared_by_pools(self, module, options):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'a'), _pool(2, 'b'), _pool(3, 'c')])
        osdmap.upmap_budget = {1: 100, 2: 100, 3: 100}
        options['upmap_max_optimizations'] = 25
        options['upmap_max_deviation'] = 1
        random.seed(0)
        plan, r = self._run(module, osdmap)
        assert r == (0, '')
        # the first pool uses up the whole budget and the loop stops
        assert len(osdmap.upmap_calls) == 1
        assert osdmap.upmap_calls[0][:2] == (1, 25)
        assert len(plan.inc.new_pg_upmap_items) == 25

    def test_budget_carries_over_to_next_pool(self, module):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'a'), _pool(2, 'b')])
        osdmap.upmap_budget = {1: 4, 2: 4}
        _, r = self._run(module, osdmap)
        assert r == (0, '')
        assert sorted(c[1] for c in osdmap.upmap_calls) == [6, 10]

    def test_limited_by_active_clean_pgs(self, module):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd')])
        osdmap.upmap_budget = {1: 100}
        status = _pg_status(osdmap.pools)
        status['pgs_by_pool_state'][0]['pg_state_counts'] = [
            {'state_name': 'active+clean+scrubbing', 'count': 60},
            {'state_name': 'active+clean', 'count': 4},
        ]
        _, r = self._run(module, osdmap, pg_status=status)
        assert r == (0, '')
        assert osdmap.upmap_calls[0][1] == 4

    def test_skips_merging_and_missing_pools(self, module):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'merging', pg_num_target=32),
                                        _pool(2, 'rbd')])
        osdmap.upmap_budget = {1: 5, 2: 5}
        _, r = self._run(module, osdmap, pools=['merging', 'rbd', 'gone'])
        assert r == (0, '')
        assert [c[2] for c in osdmap.upmap_calls] == [['rbd']]

    def test_nothing_to_do(self, module):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd')])
        module.no_optimization_needed = False
        _, (r, detail) = self._run(module, osdmap)
        assert r == -errno.EALREADY
        assert 'already perfect' in detail
        assert module.no_optimization_needed

    def test_no_pools(self, module):
        osdmap = FakeOSDMap(FOUR_OSDS, [])
        _, (r, _) = self._run(module, osdmap)
        assert r == -errno.ENOENT


class TestOptimizeCrushCompat:
    def _plan(self, module: Module, osdmap: FakeOSDMap,
              pools: Optional[List[str]] = None) -> MsPlan:
        _set_get(module, pg_status=_pg_status(osdmap.pools))
        return MsPlan('p', 'crush-compat', _state(osdmap, 'plan p initial'),
                      pools or [])

    def test_improves_score(self, module, options):
        random.seed(1)
        # let the optimizer move as much data as it wants
        options['target_max_misplaced_ratio'] = 1.0
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd', pg_num=256)])
        plan = self._plan(module, osdmap)
        before = module.calc_eval(plan.initial, []).score
        assert module.optimize(plan) == (0, '')
        assert set(plan.compat_ws) == {0, 1, 2, 3}
        after = module.calc_eval(plan.final_state(), []).score
        assert after < before
        # the weight-set is normalized back to the weight of the root
        assert sum(plan.compat_ws.values()) == pytest.approx(4.0)
        assert 'ceph osd crush weight-set reweight-compat 0 ' in plan.show()

    def test_respects_max_misplaced(self, module, options):
        random.seed(1)
        options['target_max_misplaced_ratio'] = 0.03
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd', pg_num=256)])
        plan = self._plan(module, osdmap)
        before = module.calc_eval(plan.initial, []).score
        assert module.optimize(plan) == (0, '')
        # a perfect distribution needs more data movement than allowed, so
        # the optimizer settles for a smaller improvement
        final = plan.final_state()
        assert 0 < final.calc_misplaced_from(plan.initial) <= 0.03
        assert 0 < module.calc_eval(final, []).score < before

    def test_already_perfect(self, module):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd', pg_num=4)])
        plan = self._plan(module, osdmap)
        for i, pgid in enumerate(sorted(plan.initial.pg_up)):
            plan.initial.pg_up[pgid] = plan.initial.pg_up_by_poolid[1][pgid] = \
                [i, (i + 1) % 4]
        r, detail = module.optimize(plan)
        assert r == -errno.EALREADY
        assert detail == 'Distribution is already perfect'

    def test_below_min_score(self, module, options):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd')])
        options['min_score'] = 0.99
        r, detail = module.optimize(self._plan(module, osdmap))
        assert r == -errno.EALREADY
        assert 'min_score' in detail

    @pytest.mark.parametrize('option,value', [
        ('crush_compat_max_iterations', 0),
        ('crush_compat_step', 0.0),
        ('crush_compat_step', 1.0),
    ])
    def test_invalid_options(self, module, options, option, value):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd')])
        options[option] = value
        assert module.optimize(self._plan(module, osdmap))[0] == -errno.EINVAL

    def test_overlapping_roots(self, module):
        roots = {
            'a': (-1, {0: 1.0, 1: 1.0, 2: 1.0}),
            'b': (-2, {2: 1.0, 3: 1.0, 4: 1.0}),
        }
        osdmap = FakeOSDMap(roots, [_pool(1, 'x', root='a'), _pool(2, 'y', root='b')])
        r, detail = module.optimize(self._plan(module, osdmap))
        assert r == -errno.EOPNOTSUPP
        assert '2' in detail

    def test_creates_compat_weight_set_and_fails_if_it_cannot(self, module):
        osdmap = FakeOSDMap(FOUR_OSDS, [_pool(1, 'rbd')], with_choose_args=False)
        sent = []

        def send_command(result: CommandResult, svc_type: str, svc_id: str,
                         command: str, *args: Any) -> None:
            sent.append(command)
            result.complete(-errno.EPERM, '', 'denied')

        with mock.patch.object(module, 'send_command', side_effect=send_command):
            r, detail = module.optimize(self._plan(module, osdmap))
        assert r == -errno.EAGAIN
        assert detail == 'compat weight-set not available'
        assert 'osd crush weight-set create-compat' in sent[0]
