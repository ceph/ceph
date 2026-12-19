"""
The mgr endpoint under clients that stall, and under a backlog.

Every agent opens a new TLS connection for each report. The endpoint used
to do the TLS handshake on the one thread accepting connections, so a
client that connected and then sent nothing (or half a ClientHello) held up
every agent behind it until the handshake timed out, and a few such
clients kept doing so. Handshakes now run on the endpoint's worker threads
(30), so stalled clients only take the workers serving them.

The stall tests keep STALLED (fewer than the workers) stalled connections
open at the endpoint for longer than the agent-down threshold, replacing
each one the endpoint times out, and check every agent keeps reporting.
With the handshake back on the accepting thread, the agents would starve.

The backlog test covers dropping stale reports: a report older than the
agent report timeout (plus a margin for clock skew) is not processed while
other requests are queued, since its agent stopped waiting for the reply
and sends a fresh one on its next cycle. It POSTs a report stamped as old,
queued behind and in front of stalled connections, and expects a 503
without the report being parsed.

Run by the orch/cephadm/services/agent suite (handshake facet); shared
helpers live in common.py.
"""

import json
import logging
from io import StringIO

from tasks.cephadm_cases.services.agent.common import AgentTestCase, TLS_PROBE

log = logging.getLogger(__name__)

# fewer than the endpoint's 30 worker threads: the workers left serve the agents
STALLED = 20
# more than the workers, twice (before and after the stale report): the
# report waits in the queue, and requests are still queued when it is served
BACKLOG = 64
# clock-skew margin the endpoint adds to the report timeout (agent.py)
STALE_MARGIN = 5


class TestAgentHandshake(AgentTestCase):

    def cycle(self) -> int:
        """Time for every agent to report once."""
        cfg = self.show_config()
        return (cfg['agent_refresh_rate'] + cfg['agent_jitter_seconds']
                + cfg['agent_report_timeout'] + 60)

    def agents_keep_reporting(self, partial: bool) -> None:
        threshold = self.down_threshold(self.show_config())
        cycle = self.cycle()
        addr, port = self.endpoint()
        # stall for the whole test: two report cycles and the down threshold
        seconds = 2 * cycle + threshold + 60
        args = ['python3', TLS_PROBE, 'hold', addr, str(port), '--sustain',
                '--count', str(STALLED), '--seconds', str(seconds)]
        if partial:
            args.append('--partial')
        out = StringIO()
        proc = self.remote.run(args=args, wait=False, stdout=out)
        try:
            self.wait_reports(timeout=cycle)
            self.hold('no agent reported down while clients stall',
                      lambda: 'CEPHADM_AGENT_DOWN' not in self.health_checks(),
                      seconds=threshold, period=15, kick=False)
            self.wait_reports(timeout=cycle)
        finally:
            proc.wait()
        res = json.loads(out.getvalue())
        log.info('stalled connections: %s', res)
        # the pressure was there the whole time, not just at the start: the
        # endpoint timed stalled clients out (replaced > 0), and after each
        # replacement round all STALLED were held again
        self.assertEqual(res['opened'], STALLED, f'not every stalled connection was opened: {res}')
        self.assertGreater(res['samples'], 0, res)
        self.assertGreater(res['replaced'], 0, f'no stalled connection timed out: {res}')
        self.assertEqual(res['failed'], 0, f'stalled connections could not be reopened: {res}')
        self.assertEqual(res['short'], 0, f'fewer than {STALLED} stalled at times: {res}')
        self.assertEqual(res['min_held'], STALLED, res)

    def test_idle_connections(self) -> None:
        """Connections that never start a TLS handshake."""
        self.agents_keep_reporting(partial=False)

    def test_partial_client_hello(self) -> None:
        """Connections that send part of a ClientHello and stop."""
        self.agents_keep_reporting(partial=True)

    def test_stale_report_dropped_under_backlog(self) -> None:
        """A report older than the report timeout, served while requests
        are queued, is dropped with a 503 and counted, without being
        parsed (it would otherwise count as bad metadata, since it carries
        no host or keyring). The agents keep reporting."""
        cfg = self.show_config()
        age = cfg['agent_report_timeout'] + STALE_MARGIN + 60
        addr, port = self.endpoint()
        self.reset_stats()
        res = json.loads(self.remote.sh([
            'sudo', 'python3', TLS_PROBE, 'stale', addr, str(port),
            '--cacert', self.root_ca_file(), '--age', str(age),
            '--stalled', str(BACKLOG)]))
        self.assertEqual(res['stalled'], 2 * BACKLOG, f'backlog not built: {res}')
        self.assertEqual(res['status'], 503, f'stale report not dropped: {res}')
        self.assertIn('stale', res['body'].lower(), res)
        reports = self.reports()
        self.assertGreaterEqual(reports['stale_dropped'], 1, reports)
        self.assertGreaterEqual(reports['stale_drop_max_age_s'], age - STALE_MARGIN, reports)
        self.assert_reports_clean(reports)
        self.wait_reports(timeout=self.cycle())
