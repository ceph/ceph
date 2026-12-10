"""
Agents across a mgr failover. The new active mgr loads the per-host agent
state (keyring, counter, listener port) from the mon store, so it accepts
the agents' reports at once, and it points the agents at its own endpoint
without redeploying them. No agent may be reported down meanwhile.

The new mgr's stats are read without a reset: they start with its cephadm
module, so they cover every report it got, the first ones included, which
is where a lost agent state shows (first contact, rejected reports).

The last test covers a persistence bug: an agent removed and redeployed
with the same state was never written back to the store (the write was
skipped as unchanged), so after the next failover the new mgr did not know
its keyring and rejected its reports.

Run by the orch/cephadm/services/agent suite (failover facet); shared
helpers live in common.py.
"""

from typing import Any, Dict

from tasks.cephadm_cases.services.agent.common import AgentTestCase


class TestAgentFailover(AgentTestCase):

    def fail_over(self) -> Dict[str, Any]:
        """Fail the active mgr; wait until every agent has reported to the
        new one at its own endpoint. Returns the new mgr's report counters
        since its module started."""
        failed_at = self.fail_over_mgr()
        new_ip = self.active_mgr_ip()
        self.poll('every agent pointed at the new mgr',
                  lambda: all(self.endpoint(h)[0] == new_ip for h in self.host_names),
                  timeout=self.report_window())
        reports = self.wait_reports(reset=False)
        self.assert_new_mgr_stats(failed_at)
        return reports

    def assert_agents_known(self, reports: Dict[str, Any]) -> None:
        self.assertEqual(reports['first_contact'], 0,
                         f'the new mgr did not load every agent\'s state: {reports}')
        self.assert_reports_clean(reports)

    def test_failover(self) -> None:
        """After a failover every agent reports to the new mgr, which knows
        every one of them, and none is redeployed or reported down."""
        deployed = self.deployed_marks()
        self.assert_agents_known(self.fail_over())
        self.assertEqual(self.deployed_marks(), deployed)
        threshold = self.down_threshold(self.show_config())
        self.hold('no agent reported down',
                  lambda: 'CEPHADM_AGENT_DOWN' not in self.health_checks(),
                  seconds=threshold + 30, period=15, kick=False)
        # nothing went wrong later either
        self.assert_agents_known(self.reports())

    def test_failover_back_and_forth(self) -> None:
        """Two failovers in a row bring the agents back to the first mgr
        (restarted by the failover, so it loads the state again)."""
        first = self.active_mgr_ip()
        self.assert_agents_known(self.fail_over())
        self.assert_agents_known(self.fail_over())
        self.assertEqual(self.active_mgr_ip(), first)

    def test_state_of_redeployed_agent_survives_failover(self) -> None:
        """An agent removed and redeployed on its host is still known to the
        next active mgr: its reports are accepted and it is not redeployed
        again because the mgr had no keyring for it."""
        host = self.host_names[-1]
        before = self.deployed_marks()[host]
        self.orch('daemon', 'rm', self.agents()[host]['daemon_name'], '--force')
        self.poll(f'agent on {host} redeployed',
                  lambda: self.deployed_marks().get(host, before) != before,
                  timeout=600, period=15, kick=True)
        self.wait_agents()
        self.wait_reports()
        redeployed = self.deployed_marks()[host]
        self.assert_agents_known(self.fail_over())
        self.hold(f'agent on {host} not redeployed again',
                  lambda: self.deployed_marks().get(host) == redeployed, seconds=120)
        self.assert_agents_known(self.reports())
