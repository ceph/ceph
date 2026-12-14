"""
How often the agents report, and how the mgr spreads their reports:

  agent_refresh_rate               seconds between two reports (min 20)
  agent_jitter_seconds             random delay added before each report
  agent_initial_startup_delay_max  random delay before the first report
  agent_avg_concurrency            agents per second the automatic values
                                   aim for
  agent_metadata_compresion_enabled  gzip the reports

-1 (the default) means automatic, derived from the number of hosts.
'orch agent show-config' shows the values in effect. The agents get them in
agent.json and, for the automatic ones, with every reply to a report, so a
change in the number of hosts does not push a new config to every agent.
Options a user sets are part of the agents' dependencies: changing one
reconfigures each agent once, and then nothing more happens.

Run by the orch/cephadm/services/agent suite (pacing facet); shared helpers
live in common.py.
"""

import logging
import re
from typing import Any, Dict, List, Tuple

from tasks.cephadm_cases.services.agent.common import AgentTestCase, Check

log = logging.getLogger(__name__)

MIN_REFRESH = 20
# agent.json key for each show-config value it carries
AGENT_JSON_KEYS = {
    'agent_refresh_rate': 'refresh_period',
    'agent_jitter_seconds': 'jitter_seconds',
    'agent_initial_startup_delay_max': 'initial_startup_delay_max',
    'agent_report_timeout': 'report_timeout',
    'agent_starting_port': 'listener_port',
}
EXPLICIT = {
    'agent_refresh_rate': 30,
    'agent_jitter_seconds': 3,
    'agent_initial_startup_delay_max': 4,
}


class TestAgentPacing(AgentTestCase):

    def agent_json_checks(self, want: Dict[str, Any]) -> List[Check]:
        checks: List[Check] = []
        for host in self.host_names:
            cfg = self.agent_json(host)
            for opt, key in AGENT_JSON_KEYS.items():
                if opt in want:
                    checks.append((f'{host} {key}={want[opt]} (has {cfg.get(key)})',
                                   int(cfg.get(key, -1)) == want[opt]))
        return checks

    def config_pushes(self) -> int:
        return int(self.stats()['ack_fanout']['config_push_events'])

    def test_automatic_values(self) -> None:
        """The automatic values for this cluster, as the code documents
        them, and every agent runs with them."""
        cfg = self.show_config()
        refresh = cfg['agent_refresh_rate']
        self.assertGreaterEqual(refresh, MIN_REFRESH, cfg)
        self.assertGreaterEqual(cfg['agent_avg_concurrency'], 2, cfg)
        self.assertEqual(cfg['agent_jitter_seconds'], max(2, int(refresh * 0.5)), cfg)
        self.assertGreaterEqual(cfg['agent_initial_startup_delay_max'], 10, cfg)
        self.assertEqual(cfg['agent_report_timeout'], min(refresh, 120), cfg)
        self.assertEqual(cfg['agent_starting_port'],
                         int(self.mgr_option('cephadm', 'agent_starting_port')), cfg)
        self.wait_checks('agent.json matches show-config', lambda: self.agent_json_checks(cfg),
                         timeout=self.report_window())

    def test_refresh_rate_floor(self) -> None:
        """A refresh rate below the minimum is raised to it."""
        self.set_opt('agent_refresh_rate', 5)
        self.assertEqual(self.show_config()['agent_refresh_rate'], MIN_REFRESH)

    def test_explicit_values_reach_agents_once(self) -> None:
        """Values a user sets are shown, reach every agent's agent.json (one
        config push per agent and option change), and then settle: no agent
        is restarted, and the
        mgr neither keeps pushing configs nor rewrites the agents' config
        files (over HTTP or SSH) afterwards."""
        started = self.started_marks()
        for opt, value in EXPLICIT.items():
            self.set_opt(opt, value)
        cfg = self.show_config()
        for opt, value in EXPLICIT.items():
            self.assertEqual(cfg[opt], value, cfg)
        self.assertEqual(cfg['agent_report_timeout'], EXPLICIT['agent_refresh_rate'], cfg)
        self.wait_checks('agent.json has the new values',
                         lambda: self.agent_json_checks(cfg), timeout=self.report_window())
        self.assertEqual(self.started_marks(), started, 'agents were restarted')
        self.wait_reports()
        pushes = self.config_pushes()
        configured = self.config_marks()
        self.hold('no further config push or reconfig',
                  lambda: self.config_pushes() == pushes
                  and self.config_marks() == configured,
                  seconds=3 * (cfg['agent_refresh_rate'] + cfg['agent_jitter_seconds']),
                  period=15, kick=False)
        # and back to automatic
        for opt in EXPLICIT:
            self.set_opt(opt, -1)
        auto = self.show_config()
        self.assertGreaterEqual(auto['agent_refresh_rate'], MIN_REFRESH, auto)
        self.wait_checks('agent.json back to the automatic values',
                         lambda: self.agent_json_checks(auto), timeout=self.report_window())

    def agent_wchar(self, host: str) -> Tuple[str, int]:
        """PID of the agent on host, and the bytes it has written so far
        ('wchar' in /proc/PID/io: every write, socket ones included)."""
        pid = self.systemctl(host, 'show', '-p', 'MainPID', '--value', self.agent_unit(host)
                             ).stdout.getvalue().strip()
        io = self.remote_for(host).sh(['sudo', 'cat', f'/proc/{pid}/io'])
        m = re.search(r'^wchar:\s*(\d+)', io, re.M)
        self.assertIsNotNone(m, io)
        return pid, int(m.group(1))  # type: ignore[union-attr]

    def bytes_per_report(self) -> float:
        """Bytes the agents write per report the mgr counts as valid, over
        at least three reports per agent. Report bodies dominate: the rest
        is a TLS handshake per report and a few log lines."""
        start = {h: self.agent_wchar(h) for h in self.host_names}
        self.reset_stats()
        want = 3 * len(self.host_names)
        self.poll(f'{want} reports', lambda: self.reports()['valid'] >= want,
                  timeout=4 * self.report_window(), period=15)
        valid = self.reports()['valid']
        end = {h: self.agent_wchar(h) for h in self.host_names}
        for h in self.host_names:
            self.assertEqual(end[h][0], start[h][0], f'the agent on {h} was restarted')
        return sum(end[h][1] - start[h][1] for h in self.host_names) / valid

    def test_compressed_reports(self) -> None:
        """With compression on, the agents send gzip-compressed reports,
        which the mgr accepts: the agents write well under the bytes per
        report they write with it off. Host metadata is JSON, which gzip
        shrinks several times; the bound leaves room for what compression
        does not shrink (a TLS handshake per report, about 1.6 KB)."""
        plain = self.bytes_per_report()
        self.set_opt('agent_metadata_compresion_enabled', True)
        self.wait_checks('compression enabled in agent.json', lambda: [
            (host, self.agent_json(host).get('metadata_compresion_enabled') is True)
            for host in self.host_names], timeout=self.report_window())
        self.wait_reports()  # one round with the new setting in use
        compressed = self.bytes_per_report()
        log.info('agent bytes per report: %.0f plain, %.0f compressed', plain, compressed)
        self.assertLess(compressed, 0.6 * plain,
                        f'reports not compressed: {compressed:.0f} bytes per report with '
                        f'compression, {plain:.0f} without')
        reports = self.reports()
        self.assertGreater(reports['with_nonempty_ls'], 0, reports)
        self.assert_reports_clean(reports)
        # and every agent keeps reporting once it is turned off again
        self.set_opt('agent_metadata_compresion_enabled', False)
        self.wait_checks('compression disabled in agent.json', lambda: [
            (host, self.agent_json(host).get('metadata_compresion_enabled') is False)
            for host in self.host_names], timeout=self.report_window())
        self.assert_reports_clean(self.wait_reports())
