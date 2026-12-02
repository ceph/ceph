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
