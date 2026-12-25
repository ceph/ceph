"""
TLS between the mgr and the agents:

  - each agent's listener serves its own cephadm-signed certificate, the
    one certmgr stores for that host, with the host's address in its SANs,
    and refuses clients that present no certificate
  - the mgr endpoint serves a cephadm-signed certificate for the mgr
    address
  - certmgr stores each host's agent certificate in its own mon store entry
    (a single entry for every host outgrew mon_config_key_max_entry_size on
    large clusters), and the certificates stay the same across a mgr
    failover

Run by the orch/cephadm/services/agent suite (tls facet); shared helpers
live in common.py.
"""

import json
from typing import Dict

from tasks.cephadm_cases.services.agent.common import AGENT_CERT, AgentTestCase

STORE = 'mgr/cephadm/cert_store.'
TARGET_PREFIX = f'{STORE}target.cert.{AGENT_CERT}/'
NAME_KEY = f'{STORE}cert.{AGENT_CERT}'


class TestAgentTLS(AgentTestCase):

    def served(self) -> Dict[str, str]:
        """Fingerprint each agent listener serves, by host."""
        out: Dict[str, str] = {}
        for host in self.host_names:
            res = self.tls_peer(*self.listener(host))
            self.assertTrue(res['ok'], f'agent listener on {host}: {res}')
            out[host] = res['fingerprint']
        return out

    def test_listener_certificates(self) -> None:
        """Each listener serves the certificate certmgr stores for its host,
        signed by the cephadm root CA and naming the host's address."""
        fingerprints = set()
        for host in self.host_names:
            addr, port = self.listener(host)
            res = self.tls_peer(addr, port)
            self.assertTrue(res['ok'], f'agent listener on {host}: {res}')
            self.assertIn(addr, res['ips'], res)
            stored = self.stored_agent_cert(host)
            self.assertTrue(stored, f'no {AGENT_CERT} stored for {host}')
            self.assertEqual(res['fingerprint'], self.fingerprint(stored),
                             f'the agent on {host} does not serve the stored certificate')
            self.assertEqual(self.fingerprint(self.agent_file(host, 'listener.crt')),
                             res['fingerprint'], host)
            fingerprints.add(res['fingerprint'])
        self.assertEqual(len(fingerprints), len(self.host_names),
                         'hosts must not share a certificate')
        ls = self.ceph_json('orch', 'certmgr', 'cert', 'ls', '--include-cephadm-signed',
                            '--filter-by', f'name={AGENT_CERT}') or {}
        targets = ls.get(AGENT_CERT, {}).get('certificates', {})
        self.assertLessEqual(set(self.host_names), set(targets), ls)

    def test_listener_requires_client_certificate(self) -> None:
        """Only the mgr, which presents a certificate signed by the root CA,
        may talk to an agent. The listener must first be reachable and
        verified (a completed TLS 1.3 handshake), and then refuse the
        client with the TLS alert for a missing certificate, so no other
        failure can pass for the refusal."""
        for host in self.host_names:
            res = self.tls_peer(*self.listener(host), client_auth=True)
            self.assertTrue(res['ok'], f'agent listener on {host} not reachable or not '
                                       f'verified: {res}')
            self.assertIn('CERTIFICATE_REQUIRED', res['refusal'] or '',
                          f'the agent on {host} did not refuse a client without a '
                          f'certificate: {res}')

    def test_endpoint_certificate(self) -> None:
        """The mgr endpoint the agents report to serves a certificate
        signed by the cephadm root CA for the address the agents use."""
        addr, port = self.endpoint()
        self.assertEqual(addr, self.active_mgr_ip())
        res = self.tls_peer(addr, port)
        self.assertTrue(res['ok'], f'mgr agent endpoint {addr}:{port}: {res}')
        self.assertIn(addr, res['ips'], res)

    def test_one_store_entry_per_host(self) -> None:
        """Each host's agent certificate has its own mon store entry; the
        entry under the certificate name is kept, as an empty map."""
        targets = self.store_keys(TARGET_PREFIX)
        hosts = {k[len(TARGET_PREFIX):] for k in targets}
        self.assertLessEqual(set(self.host_names), hosts, targets)
        for key in targets:
            entry = json.loads(self.store_get(key))
            self.assertTrue(entry, f'{key} is empty')
        self.assertEqual(json.loads(self.store_get(NAME_KEY)), {},
                         f'{NAME_KEY} must not hold the per-host certificates')

    def test_certificates_survive_failover(self) -> None:
        """A mgr failover keeps every agent's certificate, reloaded from the
        per-host entries, and restarts no agent."""
        before = self.served()
        started = self.started_marks()
        failed_at = self.fail_over_mgr()
        # reports to the new mgr since it started, none rejected
        self.assert_reports_clean(self.wait_reports(reset=False))
        self.assert_new_mgr_stats(failed_at)
        self.assertEqual(self.served(), before)
        for host in self.host_names:
            self.assertEqual(self.fingerprint(self.stored_agent_cert(host)), before[host], host)
        self.assertEqual(self.started_marks(), started, 'agents were restarted')
        self.poll('agents pointed at the new mgr',
                  lambda: self.endpoint()[0] == self.active_mgr_ip(),
                  timeout=self.report_window())
        addr, port = self.endpoint()
        res = self.tls_peer(addr, port)
        self.assertTrue(res['ok'], f'new mgr agent endpoint {addr}:{port}: {res}')
        self.assertIn(addr, res['ips'], res)
