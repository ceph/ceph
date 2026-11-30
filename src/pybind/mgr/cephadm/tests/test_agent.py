from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock, patch

import pytest

from orchestrator import DaemonDescription, HostSpec

from cephadm.agent import AgentEndpoint, HostData
from cephadm.serve import CephadmServe
from .fixtures import with_cephadm_module


class FakeCache:
    def __init__(self, num_hosts):
        self._hosts = ['host{}'.format(i) for i in range(num_hosts)]

    def get_hosts(self):
        return self._hosts


class FakeMgr:
    def __init__(self, num_hosts=10):
        self.agent_avg_concurrency = -1
        self.agent_refresh_rate = -1
        self.agent_initial_startup_delay_max = -1
        self.agent_jitter_seconds = -1
        self.agent_down_multiplier = 3.0
        self.cache = FakeCache(num_hosts)

    def get_mgr_ip(self):
        return ''


class TestAgentEndpoint:

    def test_concurrency_auto_small(self):
        # Test that even for very small clusters (1 host),
        # the minimum concurrency of 2 is enforced
        mgr = FakeMgr(num_hosts=1)
        config = AgentEndpoint(mgr)
        assert config.compute_agents_avg_concurrency() == 2

    def test_concurrency_auto_exact_boundary(self):
        # Test that concurrency is capped at 20 even when sqrt(N)/2 exceeds 20
        mgr = FakeMgr(num_hosts=1600)
        config = AgentEndpoint(mgr)
        assert config.compute_agents_avg_concurrency() == 20

    def test_refresh_auto_typical(self):
        # Test refresh rate computed dynamically in auto mode for a typical cluster size
        # 100 agents → concurrency = 5 and refresh_rate = (100*2)//5 = 40
        mgr = FakeMgr(num_hosts=100)
        config = AgentEndpoint(mgr)
        assert config.compute_agents_refrsh_rate() == 40

    def test_refresh_auto_zero_agents(self):
        # Test refresh rate fallback for 0 agents (should enforce minimum of 20s)
        mgr = FakeMgr(num_hosts=0)
        config = AgentEndpoint(mgr)
        assert config.compute_agents_refrsh_rate() == 20

    def test_refresh_auto_with_manual_concurrency(self):
        # Test refresh rate in auto mode with manually overridden high concurrency
        # Should still honor the lower bound of 20s
        mgr = FakeMgr(num_hosts=1000)
        mgr.agent_avg_concurrency = 100
        config = AgentEndpoint(mgr)
        assert config.compute_agents_refrsh_rate() == 20

    def test_min_refresh_rate(self):
        # Test that manually specified refresh rates below the lower bound are clamped to 20s
        mgr = FakeMgr()
        mgr.agent_refresh_rate = 5
        config = AgentEndpoint(mgr)
        assert config.compute_agents_refrsh_rate() == 20

    def test_refresh_manual_valid(self):
        # Test that manually specified valid refresh rate is used as-is
        mgr = FakeMgr()
        mgr.agent_refresh_rate = 60
        config = AgentEndpoint(mgr)
        assert config.compute_agents_refrsh_rate() == 60

    def test_initial_delay_auto_small(self):
        # Test auto delay with a small number of agents returns minimum 10s
        mgr = FakeMgr(num_hosts=2)
        config = AgentEndpoint(mgr)
        assert config.get_initial_delay() == 10

    def test_initial_delay_auto_zero_agents(self):
        # Test auto delay with 0 agents still enforces the minimum 10s delay
        mgr = FakeMgr(num_hosts=0)
        config = AgentEndpoint(mgr)
        assert config.get_initial_delay() == 10

    def test_initial_delay_manual_below_min(self):
        # Test that manual delay below the minimum is respected (no clamping here)
        mgr = FakeMgr()
        mgr.agent_initial_startup_delay_max = 5
        config = AgentEndpoint(mgr)
        assert config.get_initial_delay() == 5

    def test_initial_delay_manual_valid(self):
        # Test that a valid manual delay value is used directly
        mgr = FakeMgr()
        mgr.agent_initial_startup_delay_max = 30
        config = AgentEndpoint(mgr)
        assert config.get_initial_delay() == 30

    def test_jitter_auto_zero_refresh(self):
        # Test jitter in auto mode with 0 agents; fallback refresh_rate is 20 and jitter = 10
        mgr = FakeMgr(num_hosts=0)
        config = AgentEndpoint(mgr)
        assert config.get_jitter() == 10

    def test_jitter_auto_typical(self):
        # Test jitter in auto mode for a typical cluster (100 agents)
        # refresh_rate = 40 an jitter = 20
        mgr = FakeMgr(num_hosts=100)
        config = AgentEndpoint(mgr)
        jitter = config.get_jitter()
        assert jitter == 20

    def test_jitter_manual(self):
        # Test that manual jitter override is respected (even if < 2)
        mgr = FakeMgr()
        mgr.agent_jitter_seconds = 1
        config = AgentEndpoint(mgr)
        assert config.get_jitter() == 1

    def test_jitter_manual_high(self):
        # Test that a high manual jitter value is used as-is
        mgr = FakeMgr()
        mgr.agent_jitter_seconds = 60
        config = AgentEndpoint(mgr)
        assert config.get_jitter() == 60


class TestAgentEndpointAuto:

    def test_auto_minimum_values(self):
        # Test system behavior with 0 agents in full auto mode.
        # All computed values should fall back to their enforced minimums.
        mgr = FakeMgr(num_hosts=0)
        config = AgentEndpoint(mgr)
        assert config.compute_agents_avg_concurrency() == 2  # Enforced minimum
        assert config.compute_agents_refrsh_rate() == 20     # Enforced minimum
        assert config.get_initial_delay() == 10              # Enforced minimum
        assert config.get_jitter() == 10                     # 50% of refresh rate (20)

    def test_auto_4_hosts(self):
        # Test computed values for a very small cluster (4 agents).
        # sqrt(4)/2 = 1 -> clamped to 2 concurrency
        # Refresh rate = (4*2)//2 = 4 -> clamped to 20
        mgr = FakeMgr(num_hosts=4)
        config = AgentEndpoint(mgr)
        assert config.compute_agents_avg_concurrency() == 2
        assert config.compute_agents_refrsh_rate() == 20
        assert config.get_initial_delay() == 10              # 4//2 = 2 -> clamped to 10
        assert config.get_jitter() == 10                     # 50% of refresh rate

    def test_auto_16_hosts(self):
        # Test computed values for 16 agents.
        # sqrt(16)/2 = 2 → meets minimum concurrency
        # Refresh rate = (16*2)//2 = 16 → clamped to 20
        mgr = FakeMgr(num_hosts=16)
        config = AgentEndpoint(mgr)
        assert config.compute_agents_avg_concurrency() == 2
        assert config.compute_agents_refrsh_rate() == 20
        assert config.get_initial_delay() == 10              # 16//2 = 8 → clamped to 10
        assert config.get_jitter() == 10                     # 50% of refresh rate

    def test_auto_100_hosts(self):
        # Test computed values for 100 agents.
        # sqrt(100)/2 = 5 -> concurrency = 5
        # Refresh rate = (100*2)//5 = 40
        # Initial delay = 100//5 = 20
        mgr = FakeMgr(num_hosts=100)
        config = AgentEndpoint(mgr)
        assert config.compute_agents_avg_concurrency() == 5
        assert config.compute_agents_refrsh_rate() == 40
        assert config.get_initial_delay() == 20
        assert config.get_jitter() == 20  # 50% of refresh rate

    def test_auto_200_hosts(self):
        # Test computed values for 200 agents.
        # sqrt(200)/2 ≈ 7.07 -> concurrency = 7
        # Refresh rate = (200*2)//7 = ~57
        # Initial delay = 200//7 ~ 28
        mgr = FakeMgr(num_hosts=200)
        config = AgentEndpoint(mgr)
        assert config.compute_agents_avg_concurrency() == 7
        assert config.compute_agents_refrsh_rate() == 57
        assert config.get_jitter() == 28  # 50% of refresh rate

    def test_auto_1000_hosts(self):
        # Test computed values for 1000 agents.
        # sqrt(1000)/2 ≈ 15.81 → concurrency = 15
        # Refresh rate = (1000*2)//15 ~ 133
        # Initial delay = 1000//15 ~ 66
        mgr = FakeMgr(num_hosts=1000)
        config = AgentEndpoint(mgr)
        assert config.compute_agents_avg_concurrency() == 15
        assert config.compute_agents_refrsh_rate() == 133
        assert config.get_initial_delay() == 66
        assert config.get_jitter() == 66  # 50% of refresh rate

    def test_report_timeout_follows_refresh_rate(self):
        # The agent waits up to one refresh period for the reply
        assert AgentEndpoint(FakeMgr(num_hosts=10)).get_report_timeout() == 20
        assert AgentEndpoint(FakeMgr(num_hosts=305)).get_report_timeout() == 76
        mgr = FakeMgr(num_hosts=10)
        mgr.agent_refresh_rate = 45
        assert AgentEndpoint(mgr).get_report_timeout() == 45

    def test_report_timeout_is_capped(self):
        # 1000 hosts: refresh rate 133 s, timeout capped
        mgr = FakeMgr(num_hosts=1000)
        assert AgentEndpoint(mgr).get_report_timeout() == AgentEndpoint.MAX_REPORT_TIMEOUT_SECONDS

    def test_agent_down_threshold(self):
        # 3 * (R + J): 3 * (20 + 10) at 3 hosts, 3 * (76 + 38) at 305 hosts
        assert AgentEndpoint(FakeMgr(num_hosts=3)).get_agent_down_threshold() == 90
        assert AgentEndpoint(FakeMgr(num_hosts=305)).get_agent_down_threshold() == 342
        mgr = FakeMgr(num_hosts=305)
        mgr.agent_down_multiplier = 1.0  # floored at 1.5
        assert AgentEndpoint(mgr).get_agent_down_threshold() == 171


class TestServeSleepWithAgent:

    def _sleep_interval(self, num_hosts, refresh_rate=-1, down_mult=3.0):
        mgr = MagicMock()
        fake = FakeMgr(num_hosts=num_hosts)
        fake.agent_refresh_rate = refresh_rate
        mgr.http_server.agent = AgentEndpoint(fake)
        mgr.use_agent = True
        mgr.agent_refresh_rate = refresh_rate
        mgr.agent_down_multiplier = down_mult
        mgr.host_check_interval = 600
        mgr.facts_cache_timeout = 600
        mgr.daemon_cache_timeout = 600
        mgr.device_cache_timeout = 1800
        mgr.stray_daemon_check_interval = 1800
        CephadmServe(mgr)._serve_sleep()
        mgr.event.wait.assert_called_once()
        return mgr.event.wait.call_args[0][0]

    def test_auto_refresh_rate_is_not_the_floor(self):
        # auto mode (-1) must use the computed refresh rate, not -1
        assert self._sleep_interval(num_hosts=3) == 60       # 3 * 20 s
        assert self._sleep_interval(num_hosts=305) == 228    # 3 * 76 s

    def test_auto_refresh_rate_capped_by_other_intervals(self):
        # 1000 hosts: 3 * 133 s = 399 s; 5000 hosts: capped at 600 s
        assert self._sleep_interval(num_hosts=1000) == 399
        assert self._sleep_interval(num_hosts=5000) == 600

    def test_manual_refresh_rate(self):
        assert self._sleep_interval(num_hosts=305, refresh_rate=40) == 120


class TestAgentMetadataFailedHealthCheck:

    HEALTH_CHECK = 'CEPHADM_AGENT_METADATA_FAILED'
    VOLUME_ERR = ('Failed to extract uid/gid for path /var/lib/ceph: Failed command: '
                  '/usr/bin/podman run --rm --ipc=host --net=host --entrypoint stat')

    @pytest.fixture()
    def mgr(self):
        with with_cephadm_module() as m:
            m.use_agent = True
            yield m

    def _add_agent_host(self, mgr: Any, host: str, with_agent: bool = True) -> None:
        mgr.inventory.add_host(HostSpec(hostname=host, addr=host))
        mgr.cache.prime_empty_host(host)
        mgr.agent_cache.agent_keys[host] = 'key'
        mgr.agent_cache.agent_counter[host] = 1
        if with_agent:
            mgr.cache.update_host_daemons(host, {
                f'agent.{host}': DaemonDescription(daemon_type='agent', daemon_id=host,
                                                   hostname=host),
            })

    def _report(self, mgr: Any, host: str, gatherer_errors: Any = None,
                include_field: bool = True) -> str:
        data: Dict[str, Any] = {
            'host': host,
            'keyring': 'key',
            'port': 1234,
            'ack': '1',
            'ls': [],
            'networks': {},
            'facts': '',
            'volume': '',
        }
        if include_field:
            data['gatherer_errors'] = {} if gatherer_errors is None else gatherer_errors
        with patch.object(mgr, '_kick_serve_loop'):
            return HostData(mgr).handle_metadata(data)

    def _health(self, mgr: Any,
                agents_down: Optional[List[str]] = None) -> Optional[Dict[str, Any]]:
        # handle_metadata() only kicks the serve loop; run its health refresh
        mgr.agent_helpers._update_agent_metadata_failed_healthcheck(agents_down or [])
        return mgr.health_checks.get(self.HEALTH_CHECK)

    def test_handle_metadata_leaves_health_to_serve_loop(self, mgr):
        # handle_metadata() runs in the http server thread: it must not touch
        # mgr.health_checks (owned by the serve loop), only kick the serve
        # loop when the reported failures change
        self._add_agent_host(mgr, 'host1')
        data: Dict[str, Any] = {
            'host': 'host1', 'keyring': 'key', 'port': 1234, 'ack': '1',
            'ls': [], 'networks': {}, 'facts': '', 'volume': '',
            'gatherer_errors': {'Volume': self.VOLUME_ERR},
        }
        with patch.object(mgr, '_kick_serve_loop') as _kick, \
                patch.object(mgr.agent_helpers,
                             '_update_agent_metadata_failed_healthcheck') as _update:
            HostData(mgr).handle_metadata(data)
            assert mgr.agent_cache.gatherer_errors == {'host1': {'Volume': self.VOLUME_ERR}}
            _kick.assert_called()
            _update.assert_not_called()
            assert self.HEALTH_CHECK not in mgr.health_checks

            # unchanged failures: no kick from the gatherer errors
            _kick.reset_mock()
            HostData(mgr)._update_gatherer_errors('host1', data)
            _kick.assert_not_called()

            # recovery kicks again
            HostData(mgr)._update_gatherer_errors('host1', {'gatherer_errors': {}})
            _kick.assert_called_once()
            assert mgr.agent_cache.gatherer_errors == {}

    def test_gatherer_failure_raises_and_clears_health_warning(self, mgr):
        volume_err = self.VOLUME_ERR
        self._add_agent_host(mgr, 'host1')
        self._add_agent_host(mgr, 'host2')

        assert self._report(mgr, 'host1') == 'Successfully processed metadata.'
        assert self._health(mgr) is None

        self._report(mgr, 'host1', {'Volume': volume_err, 'Ls': 'ls failed'})
        self._report(mgr, 'host2', {'Volume': volume_err})
        check = self._health(mgr)
        assert check is not None
        assert check['severity'] == 'warning'
        assert check['count'] == 2
        assert check['summary'] == '2 Cephadm agent(s) failed gathering host metadata'
        assert check['detail'] == [
            'agent.host1 on host host1 failed gathering Ls metadata: ls failed',
            f'agent.host1 on host host1 failed gathering Volume metadata: {volume_err}',
            f'agent.host2 on host host2 failed gathering Volume metadata: {volume_err}',
        ]

        # one gatherer recovers on host1
        self._report(mgr, 'host1', {'Volume': volume_err})
        check = self._health(mgr)
        assert check is not None
        assert check['count'] == 2
        assert len(check['detail']) == 2

        # host1 fully recovers
        self._report(mgr, 'host1', {})
        check = self._health(mgr)
        assert check is not None
        assert check['count'] == 1
        assert check['detail'] == [
            f'agent.host2 on host host2 failed gathering Volume metadata: {volume_err}',
        ]
        assert 'host1' not in mgr.agent_cache.gatherer_errors

        # an older agent that does not send the field is treated as healthy
        self._report(mgr, 'host2', include_field=False)
        assert self._health(mgr) is None
        assert mgr.agent_cache.gatherer_errors == {}

    def test_gatherer_failure_detail_shows_full_error(self, mgr):
        self._add_agent_host(mgr, 'host1')
        image = '192.168.100.254:5000/ceph/ceph@sha256:' + 'a' * 64
        error = ('Failed to extract uid/gid for path /var/lib/ceph: Failed command: '
                 '/usr/bin/podman run --rm --ipc=host --stop-signal=SIGTERM --net=host '
                 f'--entrypoint stat --init -e CONTAINER_IMAGE={image} '
                 f'-e NODE_NAME=host1 {image} -c %u %g /var/lib/ceph')
        self._report(mgr, 'host1', {'Volume': error, 'Ls': 'ls\n  failed\n'})
        check = self._health(mgr)
        assert check is not None
        assert check['detail'] == [
            # multi-line errors are joined onto the detail line
            'agent.host1 on host host1 failed gathering Ls metadata: ls failed',
            # long errors are shown in full, not shortened
            f'agent.host1 on host host1 failed gathering Volume metadata: {error}',
        ]
        assert mgr.agent_cache.gatherer_errors['host1']['Volume'] == error

    def test_malformed_gatherer_errors_are_ignored(self, mgr):
        self._add_agent_host(mgr, 'host1')
        assert self._report(mgr, 'host1', 'not a dict') == 'Successfully processed metadata.'
        assert self._health(mgr) is None
        assert mgr.agent_cache.gatherer_errors == {}

    def test_metadata_failed_excludes_down_maintenance_and_agentless_hosts(self, mgr):
        volume_err = self.VOLUME_ERR
        for host in ('up', 'down', 'maint', 'noagent'):
            self._add_agent_host(mgr, host, with_agent=(host != 'noagent'))
            self._report(mgr, host, {'Volume': volume_err})
        mgr.inventory._inventory['maint']['status'] = 'maintenance'

        # the serve loop passes the agents it found down (CEPHADM_AGENT_DOWN)
        check = self._health(mgr, agents_down=['down'])
        assert check is not None
        assert check['count'] == 1
        assert check['detail'] == [
            f'agent.up on host up failed gathering Volume metadata: {volume_err}',
        ]

        # a new report is reflected on the next serve loop refresh
        self._report(mgr, 'up', {'Ls': 'ls failed'})
        check = self._health(mgr, agents_down=['down'])
        assert check is not None
        assert check['detail'] == [
            'agent.up on host up failed gathering Ls metadata: ls failed',
        ]

        # the down agent is up again: its failures are shown
        self._report(mgr, 'down', {'Ls': 'ls failed'})
        check = self._health(mgr)
        assert check is not None
        assert check['count'] == 2
        assert check['detail'] == [
            'agent.down on host down failed gathering Ls metadata: ls failed',
            'agent.up on host up failed gathering Ls metadata: ls failed',
        ]

    def test_metadata_failed_prunes_removed_hosts_and_clears_without_agent(self, mgr):
        self._add_agent_host(mgr, 'host1')
        self._add_agent_host(mgr, 'host2')
        self._report(mgr, 'host1', {'Volume': self.VOLUME_ERR})
        self._report(mgr, 'host2', {'Volume': self.VOLUME_ERR})
        assert self._health(mgr)['count'] == 2

        # host removed from the inventory
        del mgr.inventory._inventory['host2']
        assert self._health(mgr)['count'] == 1
        assert 'host2' not in mgr.agent_cache.gatherer_errors

        # agent disabled
        mgr.use_agent = False
        assert self._health(mgr) is None
        assert mgr.agent_cache.gatherer_errors == {}
