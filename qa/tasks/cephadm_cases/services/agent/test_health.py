"""
Health as the agents make cephadm see it:

  - an agent that stops reporting raises CEPHADM_AGENT_DOWN after the
    threshold 'orch agent show-config' implies, which the health detail
    states, and it clears once the agent reports again
  - a failed daemon is reported by the agent of its own host, and the
    reports of the other hosts' agents do not clear it
  - a host that cannot be added does not mark any existing host offline
  - an agent whose listener cannot start (empty certificate) exits, rather
    than going on reporting while the mgr cannot reach it, and a redeploy
    brings it back

Run by the orch/cephadm/services/agent suite (health facet, which ignores
the health checks raised here on purpose); shared helpers live in common.py.
"""

from tasks.cephadm_cases.services.agent.common import AgentTestCase

FAILING = 'container.qa-failing'
# TEST-NET-1 (RFC 5737): never routed, so the SSH connection cannot succeed
UNREACHABLE_ADDR = '192.0.2.1'
UNREACHABLE_HOST = 'qa-unreachable'


class TestAgentHealth(AgentTestCase):

    def tearDown(self) -> None:
        agents = self.agents()
        for host, agent in agents.items():
            self.systemctl(host, 'start', f'ceph-{self.fsid}@{agent["daemon_name"]}.service',
                           check=False)
        self.rm_service(FAILING)
        self.orch('host', 'rm', UNREACHABLE_HOST, '--force', '--offline', check=False)
        super().tearDown()

    def test_agent_down_and_back(self) -> None:
        """A stopped agent is reported down, with the threshold the check
        actually uses, and is no longer once it is started again."""
        host = self.host_names[-1]
        threshold = self.down_threshold(self.show_config())
        self.systemctl(host, 'stop', self.agent_unit(host))
        self.wait_health('CEPHADM_AGENT_DOWN', timeout=threshold + 300,
                         detail=f'Cephadm agent on host {host} has not reported in '
                                f'{threshold} seconds')
        checks = self.health_checks()['CEPHADM_AGENT_DOWN']
        self.assertEqual(checks['summary']['count'], 1, checks)
        self.systemctl(host, 'start', self.agent_unit(host))
        self.wait_health('CEPHADM_AGENT_DOWN', present=False, timeout=self.report_window())
        self.wait_reports()

    def test_failed_daemon_reported_by_its_host(self) -> None:
        """A daemon that keeps failing on one host is reported as failed
        from that host's agent reports, and stays reported while the agents
        of the other hosts report: they only clear their own host's."""
        host = self.host_names[1]
        self.apply(FAILING, {
            'service_type': 'container',
            'service_id': FAILING.split('.', 1)[1],
            'placement': {'hosts': [host]},
            'spec': {
                'image': self.job_ctx().ceph['ceph'].image,
                'entrypoint': '/bin/sh',
            },
            # exit with an error a few seconds after each start; systemd's
            # restart limit then leaves the unit failed
            'extra_entrypoint_args': ['-c', 'sleep 5; exit 1'],
        })

        def reported() -> bool:
            details = self.health_checks().get('CEPHADM_FAILED_DAEMON', {}).get('detail', [])
            return any(f'daemon {FAILING}.' in d['message']
                       and f' on {host} is in error state' in d['message'] for d in details)
        self.poll(f'{FAILING} on {host} reported failed', reported, timeout=900, kick=True)
        cfg = self.show_config()
        self.hold('the failed daemon stays reported', reported,
                  seconds=2 * (cfg['agent_refresh_rate'] + cfg['agent_jitter_seconds']),
                  period=10, kick=False)
        self.rm_service(FAILING)
        self.wait_health('CEPHADM_FAILED_DAEMON', present=False, timeout=self.report_window())

    def test_agent_without_listener_certificate_exits(self) -> None:
        """With an empty listener certificate the agent cannot start its
        listener: it exits (systemd restarts it, and it exits again) and
        says why, instead of running on with no listener. A redeploy writes
        the certificate again and the agent reports again."""
        host = self.host_names[-1]
        unit = self.agent_unit(host)
        remote = self.remote_for(host)
        name = self.agents()[host]['daemon_name']
        since = remote.sh(['date', '+%Y-%m-%d %H:%M:%S']).strip()
        remote.run(args=['sudo', 'truncate', '-s', '0', f'{self.agent_dir(host)}/listener.crt'])
        try:
            self.systemctl(host, 'restart', unit, check=False)

            def restarts() -> int:
                out = self.systemctl(host, 'show', '-p', 'NRestarts', '--value', unit,
                                     check=False).stdout.getvalue().strip()
                return int(out or 0)
            self.poll(f'agent on {host} exits and is restarted', lambda: restarts() >= 1,
                      timeout=120, period=5)
            journal = remote.sh(['sudo', 'journalctl', '-u', unit, '--since', since,
                                 '--no-pager'])
            self.assertIn('Failed to start agent listener', journal, journal[-3000:])
        finally:
            # whatever failed above: only a redeploy writes the certificate
            # again (starting the agent, as tearDown does, would not)
            self.orch('daemon', 'redeploy', name)
        self.poll(f'listener certificate written again on {host}',
                  lambda: bool(self.agent_file(host, 'listener.crt').strip()),
                  timeout=300, period=10)
        self.wait_agents()
        self.wait_health('CEPHADM_AGENT_DOWN', present=False, timeout=self.report_window())
        self.wait_reports()

    def test_failed_host_add_marks_no_host_offline(self) -> None:
        """Adding a host that cannot be reached fails, and leaves every
        existing host online (it used to update the offline hosts)."""
        res = self.orch('host', 'add', UNREACHABLE_HOST, UNREACHABLE_ADDR, check=False)
        self.assertNotEqual(res.rc, 0, f'adding an unreachable host succeeded: {res}')
        self.assertNotIn('Traceback', res.err, res)
        self.assertNotIn(UNREACHABLE_HOST, self._host_addrs(), res)

        def all_online() -> bool:
            hosts = self.ceph_json('orch', 'host', 'ls') or []
            offline = [h['hostname'] for h in hosts if h.get('status', '').lower() == 'offline']
            self.assertEqual(offline, [], f'hosts marked offline: {hosts}')
            return True
        self.hold('every host online', all_online, seconds=120)
        self.assertNotIn('CEPHADM_HOST_CHECK_FAILED', self.health_checks())
        self.assertNotIn('CEPHADM_AGENT_DOWN', self.health_checks())
