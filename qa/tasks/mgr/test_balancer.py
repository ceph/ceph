import json
import logging

from .mgr_test_case import MgrTestCase


log = logging.getLogger(__name__)

CHECK = 'BALANCER_INACTIVE'


class TestBalancerInactive(MgrTestCase):
    MGRS_REQUIRED = 2

    def setUp(self):
        super().setUp()
        self.setup_mgrs()
        self.set_module_conf('balancer', 'sleep_interval', '5')
        self.set_module_conf('balancer', 'warn_inactive_after', '5')

    def tearDown(self):
        self._cmd('balancer', 'mode', 'upmap')
        self._cmd('balancer', 'on')
        for key in ('sleep_interval', 'warn_inactive_after'):
            self._cmd('config', 'rm', 'mgr', f'mgr/balancer/{key}')
        super().tearDown()

    def _cmd(self, *args):
        return self.mgr_cluster.mon_manager.raw_cluster_cmd(*args)

    def _checks(self):
        return self.mgr_cluster.mon_manager.get_mon_health(detail=True)['checks']

    def _health_summary(self):
        check = self._checks().get(CHECK)
        return check['summary']['message'] if check else None

    def _summary(self):
        status = json.loads(self._cmd('status', '--format=json'))
        svc = status['servicemap']['services'].get('balancer', {})
        return svc.get('daemons', {}).get('summary')

    def test_status_line(self):
        self._cmd('balancer', 'on')
        self.wait_until_true(lambda: self._summary() == 'active (upmap)', timeout=60)
        self._cmd('balancer', 'off')
        self.wait_until_true(lambda: self._summary() == 'inactive (off)', timeout=60)
        self.assertRegex(self._cmd('status'), r'balancer:\s+inactive \(off\)')

    def test_off_and_on(self):
        self._cmd('balancer', 'off')
        self.wait_for_health(CHECK, 60)
        self._cmd('balancer', 'on')
        self.wait_until_true(lambda: CHECK not in self._checks(), timeout=60)

    def test_mode_none(self):
        self._cmd('balancer', 'mode', 'none')
        self._cmd('balancer', 'on')
        self.wait_for_health(CHECK, 60)

    def test_disabled(self):
        self.set_module_conf('balancer', 'warn_inactive_after', '0')
        self._cmd('balancer', 'off')
        self.wait_until_true_and_hold(lambda: CHECK not in self._checks(),
                                      timeout=60, success_hold_time=20)

    def test_failover_keeps_since(self):
        self._cmd('balancer', 'off')
        self.wait_for_health(CHECK, 60)
        summary = self._health_summary()
        old_gid = self.mgr_cluster.get_active_gid()
        self.mgr_cluster.mgr_fail()
        self.wait_until_true(
            lambda: self.mgr_cluster.get_active_gid() != old_gid
            and self.mgr_cluster.get_mgr_map()['available'], timeout=60)
        # the mon keeps the old mgr's checks until the new mgr reports
        self.wait_until_true_and_hold(lambda: self._health_summary() == summary,
                                      timeout=60, success_hold_time=15)
