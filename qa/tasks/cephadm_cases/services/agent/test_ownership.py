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

from tasks.cephadm_cases.services.agent.common import AGENT, AgentTestCase

MANAGED_BY = 'managed by the mgr/cephadm/use_agent setting'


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
        before = self.deployed_marks()
        res = self.apply_agent({'service_type': AGENT,
                                'placement': {'host_pattern': '*'},
                                'spec': {'ssl': True,
                                         'certificate_source': 'cephadm-signed'}})
        self.assertIn('already up to date; nothing to do', res.err + res.out, res)
        self.hold('no agent redeployed', lambda: self.deployed_marks() == before, seconds=90)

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
        """Turning use_agent back on right after turning it off, while the
        agent spec is still pending removal, keeps (or brings back) the
        agents on every host. Before the fix the spec stayed deleted: the
        agents went away and never came back."""
        self.use_agent(False)
        self.use_agent(True)
        self.wait_agents()
        self.assert_default_spec()
        self.hold_checks('an agent on every host', self.agents_checks, seconds=120)
        self.wait_reports()
