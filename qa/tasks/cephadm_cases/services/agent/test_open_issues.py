"""
Agent reproducers for bugs cephadm does not fix yet.

Each test states the expected behaviour and is marked
@unittest.expectedFailure (the steps it needs run in setUp(), so that only
its assertions can count as the expected failure): it keeps the job green while the bug is there,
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
    """The steps a reproducer needs run in setUp(), outside the expected
    failure: @unittest.expectedFailure covers the whole test method, so a
    broken step there (SSH, a wrong unit name, journalctl) would pass as the
    known bug. In setUp() it is an error. The test methods only assert."""

    stop_took: float = 0.0
    stop_journal: str = ''

    def setUp(self) -> None:
        super().setUp()
        if self._testMethodName == 'test_agent_stops_on_sigterm':
            self.stop_agent_and_measure()

    def stop_agent_and_measure(self) -> None:
        """Stop an agent with 'systemctl stop', start it again, and keep how
        long the stop took and the unit's journal meanwhile."""
        host = self.host_names[-1]
        unit = self.agent_unit(host)
        since = self.remote_for(host).sh(['date', '+%Y-%m-%d %H:%M:%S']).strip()
        start = time.monotonic()
        try:
            self.systemctl(host, 'stop', unit)
            self.stop_took = time.monotonic() - start
        finally:
            self.systemctl(host, 'start', unit)
        self.stop_journal = str(self.remote_for(host).sh(
            ['sudo', 'journalctl', '-u', unit, '--since', since, '--no-pager']))
        self.assertIn('Stopped ', self.stop_journal,
                      f'no stop of {unit} in its journal: {self.stop_journal[-2000:]}')
        log.info('agent stop took %.1fs; SIGKILL in journal: %s',
                 self.stop_took, 'SIGKILL' in self.stop_journal)

    @unittest.expectedFailure  # open: https://tracker.ceph.com/issues/84308
    def test_agent_stops_on_sigterm(self) -> None:
        """'systemctl stop' on an agent returns quickly, and systemd does not
        have to kill it."""
        journal = self.stop_journal
        self.assertNotIn('SIGKILL', journal, journal[-2000:])
        self.assertNotIn('State \'stop-sigterm\' timed out', journal, journal[-2000:])
        self.assertLess(self.stop_took, STOP_WITHIN,
                        f'stopping the agent took {self.stop_took:.0f}s')
