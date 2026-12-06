"""
Integration tests for the cephadm host maintenance management.

This module holds a base class with the cluster inspection helpers
shared by the host maintenance tests. The generic plumbing (command
execution, polling, ...) comes from tasks.cephadm_cases.base.

Test classes, one module per suite facet:

test_maintenance_enter_exit.py        TestMaintenanceEnterExit:
                                      ceph orch host maintenance enter/exit

test_ok_to_stop.py                    TestOkToStop:
                                      ceph orch host maintenance ok-to-stop
"""

import json
import logging
from typing import Any, Dict, List, Optional

from tasks.cephadm_cases.base import CephadmTestCase

log = logging.getLogger(__name__)

WORKDIR = '/tmp/host-maintenance-qa'


class HostManagementTestCase(CephadmTestCase):
    """ Host maintenance management tests shared helpers."""

    MGRS_REQUIRED = 2
    WORKDIR = WORKDIR

    def setUp(self) -> None:
        super().setUp()
        self._wait_orch_ready(timeout=300)

    # ------------------------------------------------------------------
    # cluster inspection
    # ------------------------------------------------------------------
    def orch_ps(
        self,
        hostname: Optional[str] = None,
        daemon_type: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        args = ['orch', 'ps', '--refresh']
        if hostname:
            args += ['--hostname', hostname]
        if daemon_type:
            args += ['--daemon-type', daemon_type]
        out = self.ceph(*args, '--format', 'json').out.strip()
        # 'orch ps' prints this plain-text line even when JSON is
        # requested
        if not out or out == 'No daemons reported':
            return []
        return json.loads(out)

    def host_without_mgr(self) -> str:
        with_mgr = {d['hostname'] for d in self.orch_ps(daemon_type='mgr')}
        without = [h for h in self.host_names if h not in with_mgr]
        self.assertEqual(
            len(without),
            1,
            f'expected exactly one host without a mgr, found {without}',
        )
        return without[0]

    def active_mgr_host(self) -> str:
        active = self.ceph_json('mgr', 'dump')['active_name']
        for d in self.orch_ps(daemon_type='mgr'):
            if d['daemon_id'] == active:
                return d['hostname']
        raise AssertionError(f'could not locate active mgr {active!r}')

    # ------------------------------------------------------------------
    # cluster state
    # ------------------------------------------------------------------
    def health_ok(self) -> bool:
        return self.ceph('health', check=False).out.strip() == 'HEALTH_OK'
