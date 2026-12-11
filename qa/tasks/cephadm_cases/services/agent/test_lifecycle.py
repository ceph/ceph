"""
Agent daemons over their life: what cephadm deploys on each host, a
redeploy, an agent removed with 'orch daemon rm', and use_agent turned off
and on again. Each change must end with every agent reporting and no
report rejected, and must not leave state behind: cephadm keeps per-host
agent state (keyring, counter, listener port) in memory and in the mon
store, and a stale entry makes the mgr reject or keep messaging the agent
that replaces it.

Run by the orch/cephadm/services/agent suite (lifecycle facet); shared
helpers live in common.py.
"""

from tasks.cephadm_cases.services.agent.common import AGENT, AgentTestCase

AGENT_STORE_PREFIX = 'mgr/cephadm/agent.'
AGENT_FILES = ('agent.json', 'keyring', 'root_cert.pem', 'listener.crt', 'listener.key')


class TestAgentLifecycle(AgentTestCase):

    def test_agent_on_every_host(self) -> None:
        """One running agent per host, with its files, its configuration
        pointing at the active mgr, and its state in the mon store."""
        self.assertEqual(sorted(self.agents()), self.host_names)
        mgr_ip = self.active_mgr_ip()
        for host in self.host_names:
            files = self.remote_for(host).sh(['sudo', 'ls', self.agent_dir(host)]).split()
            for name in AGENT_FILES:
                self.assertIn(name, files, f'{name} missing for the agent on {host}: {files}')
            cfg = self.agent_json(host)
            self.assertEqual(cfg['host'], host, cfg)
            self.assertEqual(cfg['target_ip'], mgr_ip, cfg)
            self.assertEqual(self.systemctl(host, 'is-active', self.agent_unit(host),
                                            check=False).stdout.getvalue().strip(),
                             'active')
        self.assertEqual(self.store_keys(AGENT_STORE_PREFIX),
                         sorted(AGENT_STORE_PREFIX + h for h in self.host_names))

    def test_redeploy(self) -> None:
        """'orch redeploy agent' redeploys every agent; all report afterwards."""
        before = self.deployed_marks()
        self.orch('redeploy', AGENT)
        self.wait_checks('every agent redeployed', lambda: [
            (f'agent on {h} redeployed', self.deployed_marks().get(h, before[h]) != before[h])
            for h in self.host_names], timeout=600, period=15)
        self.wait_agents()
        self.assert_reports_clean(self.wait_reports())

    def test_daemon_rm_redeploys_with_fresh_state(self) -> None:
        """An agent removed with 'orch daemon rm' comes back, and its
        reports are accepted: the old keyring, counter and port were
        dropped with it, in memory and in the mon store."""
        host = self.host_names[-1]
        before = self.deployed_marks()[host]
        name = self.agents()[host]['daemon_name']
        self.orch('daemon', 'rm', name, '--force')
        self.poll(f'agent on {host} redeployed',
                  lambda: self.deployed_marks().get(host, before) != before,
                  timeout=600, period=15, kick=True)
        self.wait_agents()
        self.assert_reports_clean(self.wait_reports())
        self.poll(f'agent state for {host} stored again',
                  lambda: AGENT_STORE_PREFIX + host in self.store_keys(AGENT_STORE_PREFIX),
                  timeout=self.report_window(), period=10)

    def test_use_agent_off_and_on(self) -> None:
        """use_agent off removes every agent, its files and its stored state,
        and none comes back across a mgr failover. Back on, the agents are
        deployed again and their reports are accepted."""
        dirs = {h: self.agent_dir(h) for h in self.host_names}
        self.use_agent(False)
        self.wait_no_agents()
        self.poll('agent state dropped from the mon store',
                  lambda: not self.store_keys(AGENT_STORE_PREFIX), timeout=300)
        for host, path in dirs.items():
            self.poll(f'agent directory removed on {host}',
                      lambda: self.remote_for(host).run(
                          args=['sudo', 'test', '-e', path], check_status=False
                      ).exitstatus != 0, timeout=300)
        self.fail_mgr_and_wait()
        self.hold('still no agent after a mgr failover',
                  lambda: not self.daemons_of_type(AGENT) and not self.orch_ls(AGENT)
                  and not self.store_keys(AGENT_STORE_PREFIX), seconds=90)
        self.use_agent(True)
        self.wait_agents()
        self.assert_default_spec()
        # no reset: the stats of the mgr that took over cover every report
        # of the new agents, the first ones included
        self.assert_reports_clean(self.wait_reports(reset=False))
