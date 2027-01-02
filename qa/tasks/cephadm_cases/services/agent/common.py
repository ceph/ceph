"""
Shared setup and checks for the cephadm agent tests.

Run by the orch/cephadm/services/agent suite, which starts the cluster with
mgr/cephadm/use_agent=true. cephadm then deploys an agent on every host. The
agents send host metadata (daemons, devices, networks, facts) to an HTTPS
endpoint served by the active mgr, instead of the mgr pulling it over SSH,
and the mgr messages them back on a TLS listener each agent runs.

Each facet is a test module in this package:

  test_stats.py         TestAgentStats: 'cephadm agent-stats'
  test_ownership.py     TestAgentOwnership: use_agent owns the agent service
  test_lifecycle.py     TestAgentLifecycle: deploy, redeploy, daemon rm,
                        use_agent off and on again
  test_health.py        TestAgentHealth: CEPHADM_AGENT_DOWN, failed daemons
                        reported by their host's agent, a failed host add
  test_tls.py           TestAgentTLS: listener and endpoint certificates
  test_failover.py      TestAgentFailover: mgr failover
  test_pacing.py        TestAgentPacing: report pacing options and
                        'orch agent show-config'
  test_handshake.py     TestAgentHandshake: stalled clients at the endpoint
  test_open_issues.py   TestAgentOpenIssues: reproducers for bugs not fixed
                        yet, marked as expected failures

The checks look at what the mgr and the agents actually do: the reports
the active mgr receives (counted by 'cephadm agent-stats'), the files
cephadm writes for the agents (agent.json, listener certificate), what
their TLS listeners serve, and health checks. tls_probe.py does the TLS
side with the host's python3, the interpreter the agent itself runs on.

Every test starts from a settled cluster (setUp): use_agent on, one running
agent per host, every agent reporting, CEPHADM_AGENT_DOWN clear. Every test
ends by checking that the active mgr rejected no report and had no handler
error since the stats were last reset (tearDown). Options a test sets are
undone by the 'config reset' of CephTestCase.tearDown(); the next setUp()
waits for the agents to settle again.
"""

import datetime
import hashlib
import json
import logging
import ssl
import time
from io import StringIO
from typing import Any, Dict, List, Optional, Tuple

from tasks.cephadm_cases.base import CephadmTestCase, CommandResult

log = logging.getLogger(__name__)

WORKDIR = '/tmp/cephadm-agent-qa'
TLS_PROBE = f'{WORKDIR}/tls_probe.py'

AGENT = 'agent'
# the cephadm-signed certificate of the agent listeners (one per host) and
# of the mgr agent endpoint (one per mgr host)
AGENT_CERT = 'cephadm-signed_agent_cert'

# the only agent spec cephadm stores with use_agent on, whatever was
# applied: every host, listener certificate signed by the cephadm root CA
DEFAULT_PLACEMENT: Dict[str, Any] = {'host_pattern': '*'}
DEFAULT_TLS: Dict[str, Any] = {'ssl': True, 'certificate_source': 'cephadm-signed'}

Check = Tuple[str, bool]


class AgentTestCase(CephadmTestCase):
    """Agent helpers. Not collected on its own (no test_ methods)."""

    WORKDIR = WORKDIR
    MGRS_REQUIRED = 2  # failover facets, and the endpoint moves with the mgr

    fsid: str = ''

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        cls.fsid = cls.job_ctx().ceph['ceph'].fsid
        cls.install_file(cls.local_file(__file__, 'tls_probe.py'), 'tls_probe.py')

    def setUp(self) -> None:
        super().setUp()
        self.ensure_baseline()

    def tearDown(self) -> None:
        try:
            self.assert_reports_clean()
        finally:
            super().tearDown()

    # ------------------------------------------------------------------
    # baseline
    # ------------------------------------------------------------------
    def ensure_baseline(self) -> None:
        """use_agent on, a running agent on every host, all of them reporting."""
        if self.mgr_option('cephadm', 'use_agent') != 'true':
            self.set_opt('use_agent', True)
        self.wait_agents()
        self.wait_reports(check=False)
        self.wait_health('CEPHADM_AGENT_DOWN', present=False,
                         timeout=self.report_window())

    # ------------------------------------------------------------------
    # agent daemons
    # ------------------------------------------------------------------
    @classmethod
    def agents(cls) -> Dict[str, Dict[str, Any]]:
        """Agent daemons by host name."""
        return {d['hostname']: d for d in cls.daemons_of_type(AGENT)}

    def agents_checks(self) -> List[Check]:
        agents = self.agents()
        checks = [(f'agent on {h}', h in agents) for h in self.host_names]
        checks += [(f'agent on {h} running', agents.get(h, {}).get('status_desc') == 'running')
                   for h in self.host_names]
        checks.append(('no agent on unknown hosts', set(agents) <= set(self.host_names)))
        return checks

    def wait_agents(self, timeout: int = 900) -> None:
        self.wait_checks('an agent running on every host', self.agents_checks,
                         timeout=timeout, period=15)

    def wait_no_agents(self, timeout: int = 600) -> None:
        self.poll('no agent daemon and no agent service',
                  lambda: not self.daemons_of_type(AGENT) and not self.orch_ls(AGENT),
                  timeout=timeout, period=15, kick=True)

    def started_marks(self) -> Dict[str, str]:
        """Per host with an agent, the systemd invocation ID of its unit,
        which changes every time the agent process is started (deploy,
        redeploy, restart). 'orch ps' cannot tell: for agents, which do not
        run in a container, last_deployed, last_configured and started are
        empty, and 'created' only changes when the agent's directory is
        created again."""
        marks: Dict[str, str] = {}
        for host, agent in self.agents().items():
            unit = f'ceph-{self.fsid}@{agent["daemon_name"]}.service'
            marks[host] = self.systemctl(host, 'show', '-p', 'InvocationID', '--value', unit,
                                         check=False).stdout.getvalue().strip()
        return marks

    def wait_started_again(self, before: Dict[str, str], timeout: int = 600) -> None:
        """Wait until the agent on each host of before runs in a new
        process (a new invocation of its unit, not just a removed one)."""
        def checks() -> List[Check]:
            now = self.started_marks()
            return [(f'agent on {h} started again', now.get(h, '') not in ('', mark))
                    for h, mark in before.items()]
        self.wait_checks('agents started again', checks, timeout=timeout, period=15)

    def config_marks(self) -> Dict[str, str]:
        """Per host, the mtimes of the files cephadm rewrites when it gives
        an agent a new config, over HTTP (agent.json) or over SSH
        (unit.configured as well)."""
        marks: Dict[str, str] = {}
        for host in self.agents():
            res = self.remote_for(host).run(
                args=['sudo', 'stat', '-c', '%n %Y', f'{self.agent_dir(host)}/agent.json',
                      f'{self.agent_dir(host)}/unit.configured'],
                check_status=False, stdout=StringIO(), stderr=StringIO())
            marks[host] = res.stdout.getvalue().strip()
        return marks

    def use_agent(self, enabled: bool) -> None:
        self.set_opt('use_agent', enabled)

    # ------------------------------------------------------------------
    # files and units on the hosts
    # ------------------------------------------------------------------
    def agent_dir(self, host: str) -> str:
        return f'/var/lib/ceph/{self.fsid}/agent.{self.agents()[host]["daemon_id"]}'

    def agent_file(self, host: str, name: str) -> str:
        return str(self.remote_for(host).sh(['sudo', 'cat', f'{self.agent_dir(host)}/{name}']))

    def agent_json(self, host: str) -> Dict[str, Any]:
        return json.loads(self.agent_file(host, 'agent.json'))

    def agent_unit(self, host: str) -> str:
        return f'ceph-{self.fsid}@agent.{self.agents()[host]["daemon_id"]}.service'

    def systemctl(self, host: str, *args: str, check: bool = True) -> Any:
        return self.remote_for(host).run(args=['sudo', 'systemctl'] + list(args),
                                         check_status=check, stdout=StringIO(),
                                         stderr=StringIO())

    def listener(self, host: str) -> Tuple[str, int]:
        """Address and port the agent on host listens on for the mgr."""
        ports = self.agents()[host].get('ports') or [self.agent_json(host)['listener_port']]
        return self.hosts[host], int(ports[0])

    def endpoint(self, host: Optional[str] = None) -> Tuple[str, int]:
        """Address and port of the mgr endpoint, as the agent on host has it."""
        cfg = self.agent_json(host or self.host_names[0])
        return str(cfg['target_ip']), int(cfg['target_port'])

    def active_mgr_ip(self) -> str:
        addr = self._mgr().get_mgr_map().get('active_addr', '')
        return str(addr.split(':')[0])

    # ------------------------------------------------------------------
    # 'cephadm agent-stats' and 'orch agent show-config'
    # ------------------------------------------------------------------
    def stats(self) -> Dict[str, Any]:
        return self.ceph_json('cephadm', 'agent-stats') or {}

    def reset_stats(self, check: bool = True) -> None:
        """Reset the agent stats on the active mgr. By default, first check
        that no report was rejected and no handler failed since the last
        reset: a reset must not hide errors from the tearDown() check. Only
        the baseline wait in setUp() skips it (what happens between tests
        is not any test's)."""
        if check:
            self.assert_reports_clean()
        self.ceph('cephadm', 'agent-stats', 'reset')

    def reports(self) -> Dict[str, Any]:
        return dict(self.stats().get('reports', {}))

    def assert_reports_clean(self, reports: Optional[Dict[str, Any]] = None) -> None:
        """No report rejected and no handler error on the active mgr."""
        reports = reports if reports is not None else self.reports()
        self.assertEqual(reports.get('bad_metadata'), 0, f'rejected agent reports: {reports}')
        self.assertEqual(reports.get('handler_errors'), 0, f'agent handler errors: {reports}')

    def wait_reports(self, timeout: Optional[int] = None, reset: bool = True,
                     check: bool = True) -> Dict[str, Any]:
        """Wait until every host's agent has reported to the active mgr.
        Returns the report counters.

        By default the stats are reset first, so only reports from now on
        count. After a mgr failover, pass reset=False: the new mgr's stats
        start with its cephadm module, and resetting them would throw away
        what happened in the first seconds (first contacts, rejected
        reports), which is what a failover test looks at. See
        assert_new_mgr_stats(). check is passed to reset_stats()."""
        if reset:
            self.reset_stats(check=check)
        want = len(self.host_names)
        seen: Dict[str, Any] = {}

        def all_reported() -> bool:
            seen.clear()
            seen.update(self.reports())
            return int(seen.get('unique_hosts', 0)) >= want
        self.poll(f'reports from {want} agents', all_reported,
                  timeout=timeout or self.report_window(), period=5)
        return seen

    def assert_new_mgr_stats(self, failed_at: float) -> None:
        """The stats come from the mgr that took over at failed_at (a time
        returned by fail_over_mgr()), not from one that served earlier, so
        they cover everything since that mgr's module started."""
        stats = self.stats()
        self.assertEqual(stats['mgr'], f'mgr.{self._mgr().get_active_id()}', stats['mgr'])
        since = datetime.datetime.fromisoformat(stats['since']).timestamp()
        # 'since' is set when the new mgr's module starts, after the failover
        # (allowing for clock skew between the test node and the mgr host)
        self.assertGreaterEqual(since, failed_at - 30, stats["since"])

    def fail_over_mgr(self) -> float:
        """Fail the active mgr and wait for the next one. Returns the time
        of the failover, for assert_new_mgr_stats(). The failed mgr's stats
        are lost with it, so they are checked first."""
        self.assert_reports_clean()
        failed_at = time.time()
        self.fail_mgr_and_wait()
        return failed_at

    def show_config(self) -> Dict[str, Any]:
        raw = json.loads(self.ceph('orch', 'agent', 'show-config').out)
        return {k: float(v) if k == 'agent_down_multiplier' else int(v)
                for k, v in raw.items()}

    @staticmethod
    def down_threshold(cfg: Dict[str, Any]) -> int:
        """Seconds without a report before an agent is reported down: the
        multiplier (at least 1.5) times the longest wait between reports."""
        mult = max(float(cfg['agent_down_multiplier']), 1.5)
        return int(mult * (cfg['agent_refresh_rate'] + cfg['agent_jitter_seconds']))

    def report_window(self) -> int:
        """Time in which every running agent reports at least once: start-up
        delay, a full period with its jitter, the reply wait, and a margin
        for the serve loop and the cephadm shell calls."""
        try:
            cfg = self.show_config()
        except Exception as e:  # orch not ready yet (failover, use_agent change)
            log.info('show-config not available (%s), using a fixed window', e)
            return 600
        return (cfg['agent_initial_startup_delay_max'] + cfg['agent_refresh_rate']
                + cfg['agent_jitter_seconds'] + cfg['agent_report_timeout'] + 120)

    # ------------------------------------------------------------------
    # TLS
    # ------------------------------------------------------------------
    def tls_peer(self, addr: str, port: int, client_auth: bool = False) -> Dict[str, Any]:
        args = ['sudo', 'python3', TLS_PROBE, 'peer', addr, str(port),
                '--cacert', self.root_ca_file()]
        if client_auth:
            args.append('--client-auth')
        return json.loads(self.remote.sh(args))

    def stored_agent_cert(self, host: str) -> str:
        res = self.ceph('orch', 'certmgr', 'cert', 'get', AGENT_CERT, '--hostname', host,
                        '--no-exception-when-missing')
        return res.out.strip()

    @staticmethod
    def fingerprint(pem: str) -> str:
        return hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest()

    # ------------------------------------------------------------------
    # mon config-key store
    # ------------------------------------------------------------------
    def store_keys(self, prefix: str) -> List[str]:
        keys = json.loads(self.ceph('config-key', 'ls').out)
        return sorted(k for k in keys if k.startswith(prefix))

    def store_get(self, key: str) -> str:
        return self.ceph('config-key', 'get', key).out

    # ------------------------------------------------------------------
    # spec apply / rm
    # ------------------------------------------------------------------
    def apply_agent(self, spec: Dict[str, Any]) -> CommandResult:
        """'orch apply' an agent spec. The exit code is not checked (see
        CephadmTestCase.apply()): the tests check the output and the result."""
        path = self.write(f'{WORKDIR}/agent.json', json.dumps(spec))
        return self.orch('apply', '-i', path, check=False)

    def assert_default_spec(self) -> None:
        stored = self.stored_spec(AGENT)
        self.assertEqual(stored.get('placement'), DEFAULT_PLACEMENT, stored)
        for field, want in DEFAULT_TLS.items():
            self.assertEqual(stored.get('spec', {}).get(field), want,
                             f'stored agent spec {field}: {stored}')
        self.assertFalse(stored.get('unmanaged', False), stored)
