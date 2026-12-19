"""
'cephadm agent-stats': the in-memory diagnostics the active mgr keeps about
agent reports, the store writes they cause and the endpoint's HTTP pool.
The other facets rely on its report counters, so this one checks they count
what the agents send. It also checks, with the store counters, that steady
reports do not write to the mon store: only agent or device state that
changed is written back.

Run by the orch/cephadm/services/agent suite (stats facet); shared helpers
live in common.py.
"""

from typing import Any, Dict

from tasks.cephadm_cases.services.agent.common import AgentTestCase

SECTIONS = ('mgr', 'since', 'reports', 'pacing', 'request_latency', 'persistence',
            'http_pool', 'ack_fanout')
REPORT_COUNTERS = ('total', 'valid', 'unique_hosts', 'bad_metadata', 'handler_errors',
                   'stale_dropped', 'first_contact', 'stale_ack', 'sent_timestamped')


class TestAgentStats(AgentTestCase):

    def test_json_layout(self) -> None:
        """The JSON output has every section, and names the active mgr."""
        stats = self.stats()
        for section in SECTIONS:
            self.assertIn(section, stats, f'{section} missing: {sorted(stats)}')
        for counter in REPORT_COUNTERS:
            self.assertIn(counter, stats['reports'], f'{counter} missing: {stats["reports"]}')
        self.assertEqual(stats['mgr'], f'mgr.{self._mgr().get_active_id()}')

    def test_counts_reports_from_every_agent(self) -> None:
        """After a reset, every agent's reports are counted as valid, and
        each carries the time the agent sent it."""
        reports = self.wait_reports()
        n = len(self.host_names)
        self.assertEqual(reports['unique_hosts'], n, reports)
        self.assertGreaterEqual(reports['valid'], n, reports)
        self.assertGreaterEqual(reports['total'], reports['valid'], reports)
        self.assertEqual(reports['sent_timestamped'], reports['valid'],
                         f'agents must timestamp every report: {reports}')
        self.assertGreater(reports['with_nonempty_ls'], 0,
                           f'no report listed any daemon: {reports}')
        self.assert_reports_clean(reports)

    def test_pacing_matches_show_config(self) -> None:
        """The pacing the mgr hands to the agents with each reply is the one
        'orch agent show-config' shows."""
        self.wait_reports()
        pacing = self.stats()['pacing']
        cfg = self.show_config()
        self.assertEqual(pacing.get('host_count'), len(self.host_names), pacing)
        self.assertEqual(pacing.get('refresh_period_s'), cfg['agent_refresh_rate'], pacing)
        self.assertEqual(pacing.get('jitter_seconds'), cfg['agent_jitter_seconds'], pacing)
        self.assertEqual(pacing.get('avg_concurrency'), cfg['agent_avg_concurrency'], pacing)
        self.assertEqual(pacing.get('initial_startup_delay_max_s'),
                         cfg['agent_initial_startup_delay_max'], pacing)

    def test_steady_reports_skip_store_writes(self) -> None:
        """While nothing changes, a report does not write the agent's state
        or the host's devices to the mon store again: the writes are
        counted as skipped. At most one write per agent is allowed in the
        window, for a counter bump the serve loop may cause meanwhile."""
        self.wait_reports()
        n = len(self.host_names)
        self.reset_stats()
        # several reports from every agent, and no 'orch ps --refresh' (it
        # makes cephadm ask every agent for fresh metadata)
        self.poll(f'{3 * n} reports', lambda: self.reports()['valid'] >= 3 * n,
                  timeout=4 * self.report_window(), period=15)
        stats = self.stats()
        valid = stats['reports']['valid']
        stores: Dict[str, Any] = stats['persistence']
        agent = stores['agent_request']['agent']
        self.assertLessEqual(agent['count'], n, f'agent state written on steady reports: {stores}')
        self.assertGreaterEqual(agent['skipped'], valid - n,
                                f'unchanged agent state not skipped: {stores}')
        for scope in ('agent_request', 'background'):
            devices = stores[scope]['devices']
            self.assertLessEqual(devices['count'], n,
                                 f'unchanged devices written ({scope}): {stores}')

    def test_reset(self) -> None:
        """'reset' starts the counters over."""
        before = self.stats()
        self.reset_stats()
        after = self.stats()
        self.assertNotEqual(after['since'], before['since'])
        # a report may arrive between the reset and the read, not a whole cycle
        self.assertLessEqual(after['reports']['valid'], len(self.host_names), after['reports'])

    def test_plain_format(self) -> None:
        out = self.ceph('cephadm', 'agent-stats').out
        self.assertTrue(out.startswith('Agent metadata statistics'), out[:200])
        self.assertIn(f'mgr: mgr.{self._mgr().get_active_id()}', out)

    def test_unsupported_format(self) -> None:
        """An unsupported format is refused with a message, not a traceback.
        The exit code is not checked: the command returns a positive error
        code, which the ceph CLI does not treat as a failure."""
        res = self.ceph('cephadm', 'agent-stats', '--format', 'yaml', check=False)
        self.assertNotIn('Traceback', res.err, res)
        self.assertIn('not supported', (res.err + res.out).lower(), res)
