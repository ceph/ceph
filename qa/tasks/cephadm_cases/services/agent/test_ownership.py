"""
The agent service is owned by mgr/cephadm/use_agent: turning it on stores
the one agent spec cephadm supports (every host, cephadm-signed listener
certificate), turning it off removes it. 'orch apply' and 'orch rm' on the
agent service must not fight that setting: they are refused when they
would be undone by the serve loop, and an applied spec is replaced by the
default one.

Run by the orch/cephadm/services/agent suite (ownership facet); shared
helpers live in common.py.
"""

import logging

from tasks.cephadm_cases.services.agent.common import AGENT, AgentTestCase

log = logging.getLogger(__name__)

MANAGED_BY = 'managed by the mgr/cephadm/use_agent setting'
# tries to catch the agent spec pending removal (see the test)
WINDOW_ATTEMPTS = 3


class TestAgentOwnership(AgentTestCase):

    def test_default_spec(self) -> None:
        """use_agent stores the default agent spec."""
        self.assert_default_spec()

    def test_apply_refused_while_use_agent_off(self) -> None:
        """With use_agent off, 'orch apply agent' is refused with the command
        that does deploy agents, and nothing is stored or deployed."""
        self.use_agent(False)
        self.wait_no_agents()
        res = self.apply_agent({'service_type': AGENT, 'placement': {'host_pattern': '*'}})
        text = res.err + res.out
        self.assertNotIn('Traceback', text, res)
        self.assertIn(MANAGED_BY, text, res)
        self.assertIn('ceph config set mgr mgr/cephadm/use_agent true', text, res)
        self.hold('no agent service or daemon',
                  lambda: not self.orch_ls(AGENT) and not self.daemons_of_type(AGENT),
                  seconds=60)

    def test_apply_other_spec_is_replaced(self) -> None:
        """An applied agent spec that differs from the default is saved as
        the default one, and the output says so. Agents stay on every host."""
        res = self.apply_agent({'service_type': AGENT, 'placement': {'count': 1}})
        text = res.err + res.out
        self.assertNotIn('Traceback', text, res)
        self.assertIn('WARNING', text, res)
        self.assertIn(MANAGED_BY, text, res)
        self.assert_default_spec()
        self.hold_checks('an agent on every host', self.agents_checks, seconds=90)

    def test_apply_default_spec_is_a_noop(self) -> None:
        """Applying the spec that is already stored changes nothing: the
        output says so and no agent is redeployed."""
        before = self.started_marks()
        res = self.apply_agent({'service_type': AGENT,
                                'placement': {'host_pattern': '*'},
                                'spec': {'ssl': True,
                                         'certificate_source': 'cephadm-signed'}})
        self.assertIn('already up to date; nothing to do', res.err + res.out, res)
        self.hold('no agent redeployed', lambda: self.started_marks() == before, seconds=90)

    def test_rm_refused_while_use_agent_on(self) -> None:
        """With use_agent on, 'orch rm agent' is refused with the command
        that does remove agents; the service and its daemons stay."""
        res = self.orch('rm', AGENT, check=False)
        text = res.err + res.out
        self.assertNotIn('Traceback', text, res)
        self.assertIn(MANAGED_BY, text, res)
        self.assertIn('ceph config set mgr mgr/cephadm/use_agent false', text, res)
        self.assert_default_spec()
        self.hold_checks('an agent on every host', self.agents_checks, seconds=90)

    def test_use_agent_back_on_while_removal_pending(self) -> None:
        """Turning use_agent back on while the agent spec is pending removal
        (marked deleted, its agents being removed one host at a time)
        brings the agents back on every host. Before the fix the spec
        stayed deleted: the agents went away and never came back.

        use_agent is only turned back on once cephadm has removed at least
        one agent, and while some are left: flipping it straight back
        usually happens before the serve loop sees it off at all, and then
        nothing is tested. If every agent is gone before the poll sees one
        go (a missed window, not a cephadm bug), the cluster is put back and
        it is tried again, up to WINDOW_ATTEMPTS times."""
        n = len(self.host_names)
        for attempt in range(1, WINDOW_ATTEMPTS + 1):
            self.use_agent(False)
            self.poll('agent removal under way', lambda: len(self.daemons_of_type(AGENT)) < n,
                      timeout=300, period=2, kick=False)
            left = len(self.daemons_of_type(AGENT))
            self.use_agent(True)
            if left > 0:
                break
            log.info('attempt %d: every agent was removed before use_agent was turned back '
                     'on (pending-removal window missed), retrying', attempt)
            self.wait_agents()
            self.wait_reports()
        self.assertGreater(left, 0, f'pending-removal window missed {WINDOW_ATTEMPTS} times')
        self.wait_agents()
        self.assert_default_spec()
        self.hold_checks('an agent on every host', self.agents_checks, seconds=120)
        self.wait_reports()
