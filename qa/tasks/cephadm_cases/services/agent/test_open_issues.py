"""
Agent reproducers for bugs cephadm does not fix yet.

Each test states the expected behaviour and is marked
@unittest.expectedFailure: it keeps the job green while the bug is there,
and turns it red once a fix lands (the log reports it as an "unexpected
success"), as a reminder to drop the marker and move the test to its facet.

  test_agent_stops_on_sigterm  (https://tracker.ceph.com/issues/84308)
      on SIGTERM the agent's main loop exits, but its listener thread stays
      blocked in accept() (closing the socket does not wake it), so the
      process only goes away when systemd kills it after TimeoutStopSec.

Run by the orch/cephadm/services/agent suite (open-issues facet); shared
helpers live in common.py.
"""

import logging
import time
import unittest

from tasks.cephadm_cases.services.agent.common import AgentTestCase

log = logging.getLogger(__name__)

# well under the unit's TimeoutStopSec (30s), well over a clean exit
STOP_WITHIN = 10


class TestAgentOpenIssues(AgentTestCase):

    @unittest.expectedFailure  # open: https://tracker.ceph.com/issues/84308
    def test_agent_stops_on_sigterm(self) -> None:
        """'systemctl stop' on an agent returns quickly, and systemd does not
        have to kill it."""
        host = self.host_names[-1]
        unit = self.agent_unit(host)
        since = self.remote_for(host).sh(['date', '+%Y-%m-%d %H:%M:%S']).strip()
        start = time.monotonic()
        try:
            self.systemctl(host, 'stop', unit)
            took = time.monotonic() - start
        finally:
            self.systemctl(host, 'start', unit, check=False)
        journal = self.remote_for(host).sh(
            ['sudo', 'journalctl', '-u', unit, '--since', since, '--no-pager'])
        # an expected failure hides its reason: say what was measured, so a
        # failure for another reason (a broken step) can be told apart
        log.info('agent stop took %.1fs; SIGKILL in journal: %s', took, 'SIGKILL' in journal)
        self.assertNotIn('SIGKILL', journal, journal[-2000:])
        self.assertNotIn('State \'stop-sigterm\' timed out', journal, journal[-2000:])
        self.assertLess(took, STOP_WITHIN, f'stopping the agent took {took:.0f}s')
