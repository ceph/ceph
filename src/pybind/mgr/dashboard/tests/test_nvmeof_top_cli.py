# -*- coding: utf-8 -*-
# pylint: disable=too-many-lines
import errno
import json
import time
from unittest.mock import MagicMock, patch

import pytest
from ceph_argparse import (
    Flag,
    collapse_shell_globbed_star,
    parse_funcsig,
    validate_command,
)

from ..services.nvmeof_top_cli import GRPC_TIMEOUT, MAX_SESSION_TTL, \
    ConnectionBucketStats, Counter, NvmeofTopCollector, NVMeoFTopConnection, \
    NVMeoFTopCPU, NVMeoFTopIO, PerformanceStats, ReactorStats, \
    get_lbg_gws_map
from ..tests import CLICommandTestMixin, CmdException


@pytest.fixture(name='cpu_collector')
def fixture_cpu_collector():
    collector = MagicMock()
    collector.get_reactor_data.return_value = []
    collector.delay = 1.5
    collector.timestamp = time.time()
    return collector


@pytest.fixture(name='io_collector')
def fixture_io_collector():
    collector = MagicMock()
    collector.get_sorted_namespaces.return_value = []
    collector.get_subsystem_summary_data.return_value = []
    collector.get_overall_summary_data.return_value = []
    collector.get_gateway_summary_data.return_value = []
    collector.delay = 2.0
    collector.timestamp = time.time()
    return collector


@pytest.fixture(name='connection_collector')
def fixture_connection_collector():
    collector = MagicMock()
    collector.get_connection_data.return_value = []
    collector.delay = 1.0
    collector.timestamp = time.time()
    return collector


class TestCounter:
    def test_initial_values(self):
        c = Counter()
        assert c.current is None
        assert c.last is None
        assert not c.has_previous

    def test_update_tracks_last(self):
        c = Counter()
        c.update(10.0)
        assert c.current == 10.0
        assert c.last is None
        c.update(20.0)
        assert c.current == 20.0
        assert c.last == 10.0

    def test_has_previous_after_second_sample(self):
        c = Counter()
        c.update(10.0)
        assert not c.has_previous
        c.update(20.0)
        assert c.has_previous

    def test_first_sample_has_no_rate(self):
        c = Counter()
        c.update(1000000.0)
        assert c.delta() == 0.0
        assert c.rate(1.0) == 0.0

    def test_delta(self):
        c = Counter()
        c.update(100.0)
        c.update(150.0)
        assert c.delta() == 50.0

    def test_rate(self):
        c = Counter()
        c.update(100.0)
        c.update(150.0)
        assert c.rate(5.0) == 10.0

    def test_rate_zero_interval_returns_zero(self):
        c = Counter()
        c.update(100.0)
        assert c.rate(0) == 0.0


class TestNVMeoFTopCPUFormat:
    default_args = {
        'sort_by': 'Thread Name',
        'sort_descending': False,
        'with_timestamp': False,
        'no_header': False,
        'server_address': '',
        'server_port': None,
        'gw_group': '',
        'period': 1,
        'session_id': None,
    }

    def test_headers(self, cpu_collector):
        tool = NVMeoFTopCPU(self.default_args)
        tool.collector = cpu_collector
        output = tool.format_output()
        assert 'Gateway' in output
        assert 'Thread Name' in output
        assert 'Busy Rate%' in output
        assert 'Idle Rate%' in output

    def test_no_header(self, cpu_collector):
        tool = NVMeoFTopCPU({**self.default_args, 'no_header': True})
        tool.collector = cpu_collector
        output = tool.format_output()
        assert 'Gateway' not in output

    def test_with_timestamp(self, cpu_collector):
        tool = NVMeoFTopCPU({**self.default_args, 'with_timestamp': True})
        tool.collector = cpu_collector
        output = tool.format_output()
        assert 'delay:' in output
        assert '1.50s' in output

    def test_reactor_data(self, cpu_collector):
        cpu_collector.get_reactor_data.return_value = [
            ('192.168.1.1:5500', 'reactor_0', 72.50, 27.50),
            ('192.168.1.1:5500', 'reactor_1', 45.00, 55.00),
        ]
        tool = NVMeoFTopCPU(self.default_args)
        tool.collector = cpu_collector
        output = tool.format_output()
        assert '192.168.1.1:5500' in output
        assert 'reactor_0' in output
        assert 'reactor_1' in output

    def test_reactor_data_first_sample_shows_empty(self, cpu_collector):
        cpu_collector.get_reactor_data.return_value = [
            ('192.168.1.1:5500', 'reactor_0', None, None),
        ]
        tool = NVMeoFTopCPU({**self.default_args, 'no_header': True})
        tool.collector = cpu_collector
        output = tool.format_output()
        assert output.split() == ['192.168.1.1:5500', 'reactor_0', '-', '-']

    def test_invalid_sort_key(self, cpu_collector):
        tool = NVMeoFTopCPU({**self.default_args, 'sort_by': 'NonExistent'})
        tool.collector = cpu_collector
        with pytest.raises(ValueError, match="Invalid sort key"):
            tool.format_output()


class TestNVMeoFTopIOFormat:
    default_args = {
        'sort_by': 'NSID',
        'sort_descending': False,
        'with_timestamp': False,
        'no_header': False,
        'summary': False,
        'nqn': 'nqn.2024-01.io.spdk:cnode1',
        'server_address': '',
        'server_port': None,
        'gw_group': '',
        'period': 1,
        'session_id': None,
    }

    def test_no_namespaces(self, io_collector):
        tool = NVMeoFTopIO(self.default_args)
        tool.collector = io_collector
        output = tool.format_output()
        assert '<no namespaces defined>' in output

    def test_headers_present(self, io_collector):
        tool = NVMeoFTopIO(self.default_args)
        tool.collector = io_collector
        output = tool.format_output()
        assert 'NSID' in output
        assert 'RBD Image' in output

    def test_no_header(self, io_collector):
        tool = NVMeoFTopIO({**self.default_args, 'no_header': True})
        tool.collector = io_collector
        output = tool.format_output()
        assert 'NSID' not in output

    def test_namespace_data(self, io_collector):
        io_collector.get_sorted_namespaces.return_value = [
            (1, 'pool/image1', 100, 50, 1.0, 0.5, 4.0,
             50, 1.0, 0.5, 4.0, '1', 'No'),
            (2, 'pool/image2', 200, 100, 2.0, 1.0, 8.0,
             100, 2.0, 1.0, 8.0, '2', 'Yes'),
        ]
        tool = NVMeoFTopIO(self.default_args)
        tool.collector = io_collector
        output = tool.format_output()
        assert 'pool/image1' in output
        assert 'pool/image2' in output

    def test_namespace_data_first_sample_shows_empty(self, io_collector):
        io_collector.get_sorted_namespaces.return_value = [
            (1, 'pool/image1', None, None, None, None, None,
             None, None, None, None, '1', 'No'),
        ]
        tool = NVMeoFTopIO({**self.default_args, 'no_header': True})
        tool.collector = io_collector
        output = tool.format_output()
        assert output.split() == ['1', 'pool/image1'] + ['-'] * 9 + ['1', 'No']

    def test_with_timestamp(self, io_collector):
        tool = NVMeoFTopIO({**self.default_args, 'with_timestamp': True})
        tool.collector = io_collector
        output = tool.format_output()
        assert 'delay:' in output

    def test_invalid_sort_key(self, io_collector):
        tool = NVMeoFTopIO({**self.default_args, 'sort_by': 'BadKey'})
        tool.collector = io_collector
        with pytest.raises(ValueError, match="Invalid sort key"):
            tool.format_output()


class TestNVMeoFTopConnectionFormat:
    default_args = {
        'sort_by': 'Gateway',
        'sort_descending': False,
        'with_timestamp': False,
        'no_header': False,
        'nqn': 'nqn.2024-01.io.spdk:cnode1',
        'host_nqn': 'nqn.2014-08.org.nvmexpress:uuid:host1',
        'server_address': '',
        'server_port': None,
        'gw_group': '',
        'period': 1,
        'session_id': None,
    }

    def test_no_connection_data(self, connection_collector):
        tool = NVMeoFTopConnection(self.default_args)
        tool.collector = connection_collector
        output = tool.format_output()
        assert '<no IO statistics available>' in output

    def test_headers_present(self, connection_collector):
        tool = NVMeoFTopConnection(self.default_args)
        tool.collector = connection_collector
        output = tool.format_output()
        assert 'Gateway' in output
        assert 'rBDEV µs' in output
        assert 'wTotal µs' in output

    def test_no_header(self, connection_collector):
        tool = NVMeoFTopConnection({**self.default_args, 'no_header': True})
        tool.collector = connection_collector
        output = tool.format_output()
        assert 'Gateway' not in output

    def test_connection_data(self, connection_collector):
        connection_collector.get_connection_data.return_value = [
            ('192.168.1.1:5500', 4, 100, 50, 10.0, 20.0, 5.0, 35.0,
             50, 10.0, 20.0, 5.0, 35.0),
        ]
        tool = NVMeoFTopConnection(self.default_args)
        tool.collector = connection_collector
        output = tool.format_output()
        assert '192.168.1.1:5500' in output
        assert '4' in output

    def test_connection_data_with_none_values(self, connection_collector):
        connection_collector.get_connection_data.return_value = [
            ('192.168.1.1:5500', 4, 100, 50, None, None, None, None,
             50, None, None, None, None),
        ]
        tool = NVMeoFTopConnection(self.default_args)
        tool.collector = connection_collector
        output = tool.format_output()
        assert '-' in output

    def test_with_timestamp(self, connection_collector):
        tool = NVMeoFTopConnection({**self.default_args, 'with_timestamp': True})
        tool.collector = connection_collector
        output = tool.format_output()
        assert 'delay:' in output
        assert '1.00s' in output

    def test_invalid_sort_key(self, connection_collector):
        tool = NVMeoFTopConnection({**self.default_args, 'sort_by': 'BadKey'})
        tool.collector = connection_collector
        with pytest.raises(ValueError, match="Invalid sort key"):
            tool.format_output()


class TestNvmeofTopCollector:  # pylint: disable=too-many-public-methods
    @pytest.fixture
    def collector(self):
        c = NvmeofTopCollector()
        c.client = MagicMock()
        c.service = 'myservice'
        c.group = 'mygroup'
        c.tool = MagicMock()
        c.tool.args = {'gw_group': '', 'server_address': ''}
        return c

    def test_grpc_call_failure(self, collector):
        collector.client.gateway_addr = '192.168.1.1:5500'
        collector.client.stub.get_gateway_info.side_effect = Exception('connection refused')
        collector._call_grpc(  # pylint: disable=protected-access
            'get_gateway_info', MagicMock(), collector.client)
        assert collector.health.rc == -errno.ECONNREFUSED
        assert collector.health.msg == 'RPC endpoint unavailable at 192.168.1.1:5500'

    def test_set_gateways_no_services(self, collector):
        collector.service = ''
        collector.group = ''
        with patch('dashboard.services.nvmeof_top_cli.NvmeofGatewaysConfig.get_gateways_config',
                   return_value={'gateways': {}}):
            collector._set_gateways('', '')  # pylint: disable=protected-access
        assert collector.health.rc == -errno.ENOENT
        assert collector.health.msg == 'No NVMeoF gateways configured'

    def test_set_gateways_multiple_groups_no_filter(self, collector):
        collector.service = ''
        collector.group = ''
        config = {'gateways': {
            'nvmeof.pool.group1': [{'service_url': '1.1.1.1:5500', 'group': 'group1'}],
            'nvmeof.pool.group2': [{'service_url': '2.2.2.2:5500', 'group': 'group2'}],
        }}
        with patch('dashboard.services.nvmeof_top_cli.NvmeofGatewaysConfig.get_gateways_config',
                   return_value=config):
            collector._set_gateways('', '')  # pylint: disable=protected-access
        assert collector.health.rc == -errno.EINVAL
        assert 'Multiple gateway groups found' in collector.health.msg

    def test_set_gateways_address_not_found(self, collector):
        collector.service = ''
        collector.group = ''
        config = {'gateways': {
            'nvmeof.pool.group1': [{'service_url': '1.1.1.1:5500', 'group': 'group1'}],
        }}
        with patch('dashboard.services.nvmeof_top_cli.NvmeofGatewaysConfig.get_gateways_config',
                   return_value=config):
            collector._set_gateways('', '9.9.9.9')  # pylint: disable=protected-access
        assert collector.health.rc == -errno.ENOENT
        assert 'No gateway found matching address' in collector.health.msg

    def test_set_gateways_group_not_found(self, collector):
        collector.service = ''
        collector.group = ''
        config = {'gateways': {
            'nvmeof.pool.group1': [{'service_url': '1.1.1.1:5500', 'group': 'group1'}],
        }}
        with patch('dashboard.services.nvmeof_top_cli.NvmeofGatewaysConfig.get_gateways_config',
                   return_value=config):
            collector._set_gateways('nonexistent', '')  # pylint: disable=protected-access
        assert collector.health.rc == -errno.ENOENT
        assert "Gateway group 'nonexistent' not found" in collector.health.msg

    def test_set_gateways_address_group_mismatch(self, collector):
        collector.service = ''
        collector.group = ''
        config = {'gateways': {
            'nvmeof.pool.group1': [{'service_url': '1.1.1.1:5500', 'group': 'group1'}],
        }}
        with patch('dashboard.services.nvmeof_top_cli.NvmeofGatewaysConfig.get_gateways_config',
                   return_value=config):
            collector._set_gateways('group2', '1.1.1.1')  # pylint: disable=protected-access
        assert collector.health.rc == -errno.EINVAL
        assert "Address '1.1.1.1' belongs to group 'group1', not 'group2'" in collector.health.msg

    def test_set_gateways_single_service_auto_detect(self, collector):
        collector.service = ''
        collector.group = ''
        config = {'gateways': {
            'nvmeof.pool.group1': [{'service_url': '1.1.1.1:5500', 'group': 'group1'}],
        }}
        with patch('dashboard.services.nvmeof_top_cli.NvmeofGatewaysConfig.get_gateways_config',
                   return_value=config), \
             patch.object(collector, '_get_client'):
            collector._set_gateways('', '')  # pylint: disable=protected-access
        assert collector.service == 'nvmeof.pool.group1'
        assert collector.group == 'group1'

    def test_set_gateways_by_group(self, collector):
        collector.service = ''
        collector.group = ''
        config = {'gateways': {
            'nvmeof.pool.group1': [{'service_url': '1.1.1.1:5500', 'group': 'group1'}],
            'nvmeof.pool.group2': [{'service_url': '2.2.2.2:5500', 'group': 'group2'}],
        }}
        with patch('dashboard.services.nvmeof_top_cli.NvmeofGatewaysConfig.get_gateways_config',
                   return_value=config), \
             patch.object(collector, '_get_client'):
            collector._set_gateways('group1', '')  # pylint: disable=protected-access
        assert collector.service == 'nvmeof.pool.group1'
        assert collector.group == 'group1'

    def test_set_gateways_by_address(self, collector):
        collector.service = ''
        collector.group = ''
        config = {'gateways': {
            'nvmeof.pool.group1': [{'service_url': '1.1.1.1:5500', 'group': 'group1'}],
        }}
        with patch('dashboard.services.nvmeof_top_cli.NvmeofGatewaysConfig.get_gateways_config',
                   return_value=config), \
             patch.object(collector, '_get_client'):
            collector._set_gateways('', '1.1.1.1')  # pylint: disable=protected-access
        assert collector.service == 'nvmeof.pool.group1'
        assert collector.group == 'group1'

    def test_set_gateways_by_address_no_substring_match(self, collector):
        collector.service = ''
        collector.group = ''
        config = {'gateways': {
            'nvmeof.pool.group1': [{'service_url': '1.1.1.11:5500', 'group': 'group1'}],
        }}
        with patch('dashboard.services.nvmeof_top_cli.NvmeofGatewaysConfig.get_gateways_config',
                   return_value=config):
            collector._set_gateways('', '1.1.1.1')  # pylint: disable=protected-access
        assert collector.health.rc == -errno.ENOENT

    def test_set_gateways_by_address_and_port(self, collector):
        collector.service = ''
        collector.group = ''
        config = {'gateways': {
            'nvmeof.pool.group1': [{'service_url': '1.1.1.1:5500', 'group': 'group1'}],
        }}
        with patch('dashboard.services.nvmeof_top_cli.NvmeofGatewaysConfig.get_gateways_config',
                   return_value=config), \
             patch.object(collector, '_get_client'):
            collector._set_gateways('', '1.1.1.1', 5500)  # pylint: disable=protected-access
        assert collector.service == 'nvmeof.pool.group1'

    def test_set_gateways_port_mismatch(self, collector):
        collector.service = ''
        collector.group = ''
        config = {'gateways': {
            'nvmeof.pool.group1': [{'service_url': '1.1.1.1:5500', 'group': 'group1'}],
        }}
        with patch('dashboard.services.nvmeof_top_cli.NvmeofGatewaysConfig.get_gateways_config',
                   return_value=config):
            collector._set_gateways('', '1.1.1.1', 9999)  # pylint: disable=protected-access
        assert collector.health.rc == -errno.ENOENT

    def test_set_gateways_ipv6_address(self, collector):
        collector.service = ''
        collector.group = ''
        config = {'gateways': {
            'nvmeof.pool.group1': [{'service_url': '[::1]:5500', 'group': 'group1'}],
        }}
        with patch('dashboard.services.nvmeof_top_cli.NvmeofGatewaysConfig.get_gateways_config',
                   return_value=config), \
             patch.object(collector, '_get_client'):
            collector._set_gateways('', '::1')  # pylint: disable=protected-access
        assert collector.service == 'nvmeof.pool.group1'

    def test_collect_io_data_subsystems_unavailable(self, collector):
        collector.tool.subsystem_nqn = 'nqn.test'
        with patch.object(collector, '_fetch_subsystems', return_value=None):
            collector.collect_io_data()
        assert collector.health.rc == -errno.ECONNREFUSED
        assert collector.health.msg == 'Unable to retrieve a list of subsystems'

    def test_collect_io_data_no_subsystems(self, collector):
        collector.tool.subsystem_nqn = ''
        mock_subsystems = MagicMock()
        mock_subsystems.status = 0
        mock_subsystems.subsystems = []
        with patch.object(collector, '_fetch_subsystems', return_value=mock_subsystems):
            collector.collect_io_data()
        assert collector.health.rc == -errno.ENOENT
        assert collector.health.msg == 'No subsystems found'

    def test_collect_io_data_nqn_not_found(self, collector):
        collector.tool.subsystem_nqn = 'nqn.test'
        mock_subsystems = MagicMock()
        mock_subsystems.status = 0
        mock_sub = MagicMock()
        mock_sub.nqn = 'nqn.other'
        mock_subsystems.subsystems = [mock_sub]
        with patch.object(collector, '_fetch_subsystems', return_value=mock_subsystems):
            collector.collect_io_data()
        assert collector.health.rc == -errno.ENOENT
        assert collector.health.msg == 'Subsystem NQN provided not found'

    def test_collect_io_data_lbg_mapping_failed(self, collector):
        collector.tool.subsystem_nqn = 'nqn.test'
        mock_subsystems = MagicMock()
        mock_subsystems.status = 0
        mock_sub = MagicMock()
        mock_sub.nqn = 'nqn.test'
        mock_subsystems.subsystems = [mock_sub]
        mock_namespace_info = MagicMock()
        mock_namespace_info.namespaces = []
        with patch.object(collector, '_fetch_subsystems', return_value=mock_subsystems), \
             patch.object(collector, '_fetch_namespaces', return_value=mock_namespace_info), \
             patch('dashboard.services.nvmeof_top_cli.get_lbg_gws_map', return_value={}):
            collector.collect_io_data()
        assert collector.health.rc == -errno.ENOENT
        assert collector.health.msg == \
            'Failed to retrieve load balancing group mapping for service myservice'

    def test_initialise_falls_back_to_reachable_gateway(self, collector):
        collector.gw_info = None
        collector.client = None
        down = MagicMock(gateway_addr='1.1.1.1:5500')
        up = MagicMock(gateway_addr='2.2.2.2:5500')
        collector.clients = {
            ('mygroup', '1.1.1.1:5500'): down,
            ('mygroup', '2.2.2.2:5500'): up,
        }

        def fetch(client):
            if client is down:
                collector.health.rc = -errno.ECONNREFUSED
                return None
            return MagicMock()

        with patch.object(collector, '_set_gateways'), \
             patch.object(collector, '_fetch_gateway_info', side_effect=fetch):
            collector.initialise(collector.tool)
        assert collector.ready
        assert collector.client is up

    def test_initialise_all_gateways_down(self, collector):
        collector.gw_info = None
        collector.client = None
        collector.clients = {
            ('mygroup', '1.1.1.1:5500'): MagicMock(gateway_addr='1.1.1.1:5500'),
            ('mygroup', '2.2.2.2:5500'): MagicMock(gateway_addr='2.2.2.2:5500'),
        }

        def fetch(_client):
            collector.health.rc = -errno.ECONNREFUSED

        with patch.object(collector, '_set_gateways'), \
             patch.object(collector, '_fetch_gateway_info', side_effect=fetch):
            collector.initialise(collector.tool)
        assert collector.health.rc == -errno.ECONNREFUSED
        assert 'Unable to connect to any gateway in the group' in collector.health.msg
        assert '1.1.1.1:5500' in collector.health.msg
        assert '2.2.2.2:5500' in collector.health.msg

    def test_collect_cpu_data_skips_down_gateway(self, collector):
        down = MagicMock(gateway_addr='1.1.1.1:5500')
        up = MagicMock(gateway_addr='2.2.2.2:5500')
        collector.clients = {
            ('mygroup', '1.1.1.1:5500'): down,
            ('mygroup', '2.2.2.2:5500'): up,
        }
        collector.reactor_stats = {'1.1.1.1:5500': {}}  # stale stats from the down gw

        def call_grpc(_method, _req, client):
            if client is down:
                collector.health.rc = -errno.ECONNREFUSED
                return None
            return MagicMock(tick_rate=1, threads=[])

        with patch.object(collector, '_call_grpc', side_effect=call_grpc):
            collector.collect_cpu_data()
        assert collector.ready
        assert '1.1.1.1:5500' not in collector.reactor_stats

    def test_collect_cpu_data_all_gateways_down(self, collector):
        collector.clients = {
            ('mygroup', '1.1.1.1:5500'): MagicMock(gateway_addr='1.1.1.1:5500'),
            ('mygroup', '2.2.2.2:5500'): MagicMock(gateway_addr='2.2.2.2:5500'),
        }
        with patch.object(collector, '_fetch_thread_stats', return_value=False):
            collector.collect_cpu_data()
        assert collector.health.rc == -errno.ECONNREFUSED
        assert collector.health.msg == 'Unable to connect to any gateway in the group'

    def test_collect_io_data_skips_down_gateway(self, collector):
        collector.tool.subsystem_nqn = 'nqn.test'
        down = MagicMock(gateway_addr='1.1.1.1:5500', daemon_name='gw.down')
        up = MagicMock(gateway_addr='2.2.2.2:5500', daemon_name='gw.up')
        collector.clients = {
            ('mygroup', '1.1.1.1:5500'): down,
            ('mygroup', '2.2.2.2:5500'): up,
        }
        collector.iostats = {'gw.down': {}}  # stale stats from the down gw

        def call_grpc(_method, _req, client):
            if client is down:
                collector.health.rc = -errno.ECONNREFUSED
                return None
            return MagicMock(tick_rate=1, namespaces=[])

        with patch.object(collector, '_set_subsystem_and_namespaces'), \
             patch.object(collector, '_call_grpc', side_effect=call_grpc), \
             patch('dashboard.services.nvmeof_top_cli.get_lbg_gws_map',
                   return_value={1: 'gw.up'}):
            collector.collect_io_data()
        assert collector.ready
        assert 'gw.down' not in collector.iostats

    def test_collect_io_data_all_gateways_down(self, collector):
        collector.tool.subsystem_nqn = 'nqn.test'
        collector.clients = {
            ('mygroup', '1.1.1.1:5500'): MagicMock(gateway_addr='1.1.1.1:5500',
                                                   daemon_name='gw.down1'),
            ('mygroup', '2.2.2.2:5500'): MagicMock(gateway_addr='2.2.2.2:5500',
                                                   daemon_name='gw.down2'),
        }
        with patch.object(collector, '_set_subsystem_and_namespaces'), \
             patch.object(collector, '_fetch_namespace_iostats', return_value=False), \
             patch('dashboard.services.nvmeof_top_cli.get_lbg_gws_map',
                   return_value={1: 'gw.down1'}):
            collector.collect_io_data()
        assert collector.health.rc == -errno.ECONNREFUSED
        assert collector.health.msg == 'Unable to connect to any gateway in the group'

    def test_collect_connection_data_skips_down_gateway(self, collector):
        collector.tool.subsystem_nqn = 'nqn.test'
        collector.tool.host_nqn = 'nqn.host'
        down = MagicMock(gateway_addr='1.1.1.1:5500')
        up = MagicMock(gateway_addr='2.2.2.2:5500')
        collector.clients = {
            ('mygroup', '1.1.1.1:5500'): down,
            ('mygroup', '2.2.2.2:5500'): up,
        }
        collector.connection_stats = {('1.1.1.1:5500', 4): {}}  # stale stats from down gw
        ok = MagicMock(status=0, buckets=[])

        def call_grpc(_method, _req, client):
            if client is down:
                collector.health.rc = -errno.ECONNREFUSED
                return None
            return ok

        with patch.object(collector, '_call_grpc', side_effect=call_grpc):
            collector.collect_connection_data()
        assert collector.ready
        assert ('1.1.1.1:5500', 4) not in collector.connection_stats

    def test_collect_connection_data_all_gateways_down(self, collector):
        collector.tool.subsystem_nqn = 'nqn.test'
        collector.tool.host_nqn = 'nqn.host'
        collector.clients = {
            ('mygroup', '1.1.1.1:5500'): MagicMock(gateway_addr='1.1.1.1:5500'),
            ('mygroup', '2.2.2.2:5500'): MagicMock(gateway_addr='2.2.2.2:5500'),
        }

        def call_grpc(_method, _req, _client):
            collector.health.rc = -errno.ECONNREFUSED

        with patch.object(collector, '_call_grpc', side_effect=call_grpc):
            collector.collect_connection_data()
        assert collector.health.rc == -errno.ECONNREFUSED
        assert collector.health.msg == 'Unable to connect to any gateway in the group'

    def test_grpc_call_passes_timeout(self, collector):
        req = MagicMock()
        collector._call_grpc('get_gateway_info', req)  # pylint: disable=protected-access
        collector.client.stub.get_gateway_info.assert_called_once_with(
            req, timeout=GRPC_TIMEOUT)

    def test_grpc_failure_on_pinned_client_clears_gw_info(self, collector):
        collector.gw_info = MagicMock()
        collector.client.stub.list_subsystems.side_effect = Exception('connection refused')
        assert collector._fetch_subsystems() is None  # pylint: disable=protected-access
        assert collector.gw_info is None

    def test_grpc_failure_on_other_client_keeps_gw_info(self, collector):
        gw_info = MagicMock()
        collector.gw_info = gw_info
        other = MagicMock(gateway_addr='2.2.2.2:5500')
        other.stub.get_thread_stats.side_effect = Exception('connection refused')
        assert not collector._fetch_thread_stats(other)  # pylint: disable=protected-access
        assert collector.gw_info is gw_info

    def test_initialise_repicks_after_pinned_gateway_dies(self, collector):
        down = MagicMock(gateway_addr='1.1.1.1:5500')
        down.stub.list_subsystems.side_effect = Exception('connection refused')
        down.stub.get_gateway_info.side_effect = Exception('connection refused')
        up = MagicMock(gateway_addr='2.2.2.2:5500')
        collector.clients = {
            ('mygroup', '1.1.1.1:5500'): down,
            ('mygroup', '2.2.2.2:5500'): up,
        }
        collector.client = down
        collector.gw_info = MagicMock()

        collector._fetch_subsystems()  # pylint: disable=protected-access
        with patch.object(collector, '_set_gateways'):
            collector.initialise(collector.tool)
        assert collector.ready
        assert collector.client is up
        assert collector.gw_info is up.stub.get_gateway_info.return_value

    # --- per-gateway client init in _set_gateways ---

    two_gw_config = {'gateways': {'nvmeof.pool.group1': [
        {'service_url': '1.1.1.1:5500', 'group': 'group1'},
        {'service_url': '2.2.2.2:5500', 'group': 'group1'},
    ]}}

    def _set_gateways_with(self, collector, make_client):
        with patch('dashboard.services.nvmeof_top_cli.NvmeofGatewaysConfig.get_gateways_config',
                   return_value=self.two_gw_config), \
             patch('dashboard.services.nvmeof_top_cli.NVMeoFClient',
                   side_effect=make_client):
            collector._set_gateways('group1', '')  # pylint: disable=protected-access

    def test_set_gateways_client_init_failure_skips_gateway(self, collector):
        def first_gw_fails(_group, addr):
            if addr == '1.1.1.1:5500':
                raise RuntimeError('TLS error')
            return MagicMock(gateway_addr=addr)

        self._set_gateways_with(collector, first_gw_fails)
        assert collector.ready
        assert list(collector.clients) == [('group1', '2.2.2.2:5500')]

    def test_set_gateways_all_client_init_fail(self, collector):
        def all_gws_fail(_group, _addr):
            raise RuntimeError('TLS error')

        self._set_gateways_with(collector, all_gws_fail)
        assert collector.health.rc == -errno.ECONNREFUSED
        assert collector.health.msg == \
            'Unable to initialise a client for any gateway in the group'

    def test_set_gateways_retries_failed_client_next_poll(self, collector):
        attempts = {'1.1.1.1:5500': 0}

        def first_gw_fails_once(_group, addr):
            if addr == '1.1.1.1:5500':
                attempts[addr] += 1
                if attempts[addr] == 1:
                    raise RuntimeError('TLS error')
            return MagicMock(gateway_addr=addr)

        self._set_gateways_with(collector, first_gw_fails_once)
        assert ('group1', '1.1.1.1:5500') not in collector.clients
        self._set_gateways_with(collector, first_gw_fails_once)
        assert ('group1', '1.1.1.1:5500') in collector.clients
        assert ('group1', '2.2.2.2:5500') in collector.clients

    def test_reactor_data_first_sample_is_none(self, collector):
        stats = ReactorStats('reactor_0')
        stats.busy_secs.update(5.0)
        stats.idle_secs.update(5.0)
        collector.reactor_stats = {'1.1.1.1:5500': {'reactor_0': stats}}
        assert collector.get_reactor_data(sort_pos=2, reverse_sort=False) == [
            ('1.1.1.1:5500', 'reactor_0', None, None)
        ]

    def test_reactor_data_second_sample_has_rate(self, collector):
        stats = ReactorStats('reactor_0')
        for busy, idle in ((5.0, 5.0), (5.5, 5.5)):
            stats.busy_secs.update(busy)
            stats.idle_secs.update(idle)
        stats.calculate(1.0)
        collector.reactor_stats = {'1.1.1.1:5500': {'reactor_0': stats}}
        assert collector.get_reactor_data(sort_pos=2, reverse_sort=False) == [
            ('1.1.1.1:5500', 'reactor_0', 50.0, 50.0)
        ]

    def test_sorted_namespaces_first_sample_is_none(self, collector):
        collector.subsystem_nqn = 'nqn.test'
        ns_old = MagicMock(nsid=1, bdev_name='bdev1', load_balancing_group=1,
                           rados_namespace_name='', rbd_pool_name='pool',
                           rbd_image_name='img1')
        ns_new = MagicMock(nsid=2, bdev_name='bdev2', load_balancing_group=1,
                           rados_namespace_name='', rbd_pool_name='pool',
                           rbd_image_name='img2')
        collector.namespaces = {'nqn.test': [ns_old, ns_new]}
        collector.lbg_to_gateway = {1: 'gw1'}
        old = PerformanceStats('bdev1')
        old.read_ops.update(100)
        old.read_ops.update(200)
        new = PerformanceStats('bdev2')
        new.read_ops.update(100)
        collector.iostats = {'gw1': {'bdev1': old, 'bdev2': new}}

        rows = collector.get_sorted_namespaces(sort_pos=2, reverse_sort=True)
        assert [r[0] for r in rows] == [1, 2]
        assert rows[1][2:11] == (None,) * 9

    def test_sorted_namespaces_server_address_shows_failed_over_lbg(self, collector):
        # gw1 owns LBG 1 and is ACTIVE for LBG 2 (gw2 failed); gw3 serves LBG 3
        collector.tool.args = {'server_address': '1.1.1.1'}
        collector.client = MagicMock(daemon_name='gw1')
        collector.subsystem_nqn = 'nqn.test'
        namespaces = [
            MagicMock(nsid=lbg, bdev_name=f'bdev{lbg}', load_balancing_group=lbg,
                      rados_namespace_name='', rbd_pool_name='pool',
                      rbd_image_name=f'img{lbg}')
            for lbg in (1, 2, 3)
        ]
        collector.namespaces = {'nqn.test': namespaces}
        collector.lbg_to_gateway = {1: 'gw1', 2: 'gw1', 3: 'gw3'}
        collector.iostats = {
            'gw1': {'bdev1': PerformanceStats('bdev1'), 'bdev2': PerformanceStats('bdev2')},
            'gw3': {'bdev3': PerformanceStats('bdev3')},
        }

        rows = collector.get_sorted_namespaces(sort_pos=0, reverse_sort=False)
        assert [r[0] for r in rows] == [1, 2]

    def test_connection_data_first_sample_is_none(self, collector):
        both_new = {'read': ConnectionBucketStats(), 'write': ConnectionBucketStats()}
        for bucket in both_new.values():
            bucket.update(10, 1.0, 1.0, 1.0, 3.0)
        read_old = {'read': ConnectionBucketStats(), 'write': ConnectionBucketStats()}
        read_old['read'].update(10, 1.0, 1.0, 1.0, 3.0)
        read_old['read'].update(20, 1.0, 1.0, 1.0, 3.0)
        read_old['read'].calculate(1.0)
        read_old['write'].update(10, 1.0, 1.0, 1.0, 3.0)
        collector.connection_stats = {
            ('1.1.1.1:5500', 4): both_new,
            ('1.1.1.1:5500', 8): read_old,
        }

        rows = collector.get_connection_data(sort_pos=2, reverse_sort=True)
        assert rows[0][:4] == ('1.1.1.1:5500', 8, 10.0, 10.0)
        assert rows[0][8:] == (None,) * 5  # write side is new
        assert rows[1] == ('1.1.1.1:5500', 4) + (None,) * 11


class TestGetLbgGwsMap:
    @staticmethod
    def _gw(gw_id, anagrp, availability, ana_states):
        return {'gw-id': f'client.{gw_id}', 'anagrp-id': anagrp,
                'Availability': availability, 'ana states': ana_states}

    def _map(self, gws):
        out = json.dumps({'Created Gateways:': gws})
        with patch('dashboard.services.nvmeof_top_cli.get_pool_group_name',
                   return_value=('pool', 'group')), \
             patch('dashboard.services.nvmeof_top_cli.mgr') as mgr:
            mgr.mon_command.return_value = (0, out, '')
            return get_lbg_gws_map('nvmeof.pool.group')

    def test_each_gateway_owns_its_lbg(self):
        assert self._map([
            self._gw('gw1', 1, 'AVAILABLE', ' 1: ACTIVE ,  2: STANDBY '),
            self._gw('gw2', 2, 'AVAILABLE', ' 1: STANDBY ,  2: ACTIVE '),
        ]) == {1: 'gw1', 2: 'gw2'}

    def test_failed_over_lbg_maps_to_active_gateway(self):
        assert self._map([
            self._gw('gw1', 1, 'AVAILABLE', ' 1: ACTIVE ,  2: ACTIVE '),
            self._gw('gw2', 2, 'UNAVAILABLE', ' 1: STANDBY ,  2: STANDBY '),
        ]) == {1: 'gw1', 2: 'gw1'}

    def test_lbg_without_active_gateway_falls_back_to_owner(self):
        assert self._map([
            self._gw('gw1', 1, 'AVAILABLE', ' 1: ACTIVE ,  2: WAIT_FAILBACK_PREPARED '),
            self._gw('gw2', 2, 'UNAVAILABLE', ' 1: STANDBY ,  2: STANDBY '),
        ]) == {1: 'gw1', 2: 'gw2'}

    def test_unparsable_ana_states_falls_back_to_owner(self):
        assert self._map([
            self._gw('gw1', 1, 'AVAILABLE', 'garbage'),
            self._gw('gw2', 2, 'AVAILABLE', ''),
        ]) == {1: 'gw1', 2: 'gw2'}


class TestNvmeofTopValidateArgs:
    base_args = {
        'sort_by': 'Thread Name',
        'sort_descending': False,
        'with_timestamp': False,
        'no_header': False,
        'server_address': '',
        'server_port': None,
        'gw_group': '',
        'period': 1,
        'session_id': 'sess1',
    }

    def _validate(self, **overrides):
        args = {**self.base_args, **overrides}
        return NVMeoFTopCPU(args)._validate_args()  # pylint: disable=protected-access

    def test_missing_session_id(self):
        rc, msg = self._validate(session_id=None)
        assert rc == -errno.EINVAL
        assert msg == "Missing session-id: auto-generated by CLI polling, do not set manually"

    def test_empty_session_id(self):
        rc, msg = self._validate(session_id='')
        assert rc == -errno.EINVAL
        assert msg == "Missing session-id: auto-generated by CLI polling, do not set manually"

    def test_valid_period(self):
        assert self._validate(period=5) is None

    def test_invalid_period_too_low(self):
        rc, msg = self._validate(period=0)
        assert rc == -errno.EINVAL
        assert msg == f"Invalid period '0': must be between 1 and {MAX_SESSION_TTL}"

    def test_invalid_period_too_high(self):
        rc, msg = self._validate(period=999999)
        assert rc == -errno.EINVAL
        assert msg == f"Invalid period '999999': must be between 1 and {MAX_SESSION_TTL}"

    def test_valid_server_address(self):
        assert self._validate(server_address='1.2.3.4') is None

    def test_invalid_server_address(self):
        rc, msg = self._validate(server_address='not-an-ip')
        assert rc == -errno.EINVAL
        assert msg == "Invalid server-address 'not-an-ip': must be a valid IP address"

    def test_valid_server_address_ipv6(self):
        assert self._validate(server_address='::1') is None

    def test_valid_server_port(self):
        assert self._validate(server_address='1.2.3.4', server_port=5500) is None

    def test_invalid_server_port_zero(self):
        rc, msg = self._validate(server_address='1.2.3.4', server_port=0)
        assert rc == -errno.EINVAL
        assert msg == "Invalid server-port '0': must be between 1 and 65535"

    def test_invalid_server_port_too_high(self):
        rc, msg = self._validate(server_address='1.2.3.4', server_port=65536)
        assert rc == -errno.EINVAL
        assert msg == "Invalid server-port '65536': must be between 1 and 65535"

    def test_port_without_address_is_valid(self):
        assert self._validate(server_port=5500) is None


class TestNvmeofTopCommands(CLICommandTestMixin):
    @classmethod
    def exec_nvmeof_cmd(cls, cmd, **kwargs):
        return cls.exec_cmd('', prefix=cmd, **kwargs)

    def test_top_io_missing_nqn_returns_einval(self):
        with pytest.raises(CmdException) as exc_info:
            self.exec_nvmeof_cmd('nvmeof top io', nqn='', session_id='sess1')
        assert exc_info.value.retcode == -errno.EINVAL
        assert str(exc_info.value) == "Required argument '--nqn' missing"

    def test_top_cpu_success(self):
        with patch.object(NVMeoFTopCPU, 'run', return_value=(0, 'cpu output\n')):
            result = self.exec_nvmeof_cmd('nvmeof top cpu', session_id='sess1')
            assert 'cpu output' in result

    def test_top_cpu_run_fail(self):
        with patch.object(NVMeoFTopCPU, 'run',
                          return_value=(-errno.ENOENT, 'error')):
            with pytest.raises(CmdException) as exc_info:
                self.exec_nvmeof_cmd('nvmeof top cpu', session_id='sess1')
            assert exc_info.value.retcode == -errno.ENOENT
            assert str(exc_info.value) == 'error'

    def test_top_io_success(self):
        with patch.object(NVMeoFTopIO, 'run', return_value=(0, 'io output\n')):
            result = self.exec_nvmeof_cmd(
                'nvmeof top io',
                nqn='nqn.test',
                session_id='sess2'
            )
            assert 'io output' in result

    def test_top_cpu_get_collector_fail(self):
        with patch('dashboard.services.nvmeof_top_cli.get_collector',
                   side_effect=RuntimeError("boom")):
            with pytest.raises(CmdException) as exc_info:
                self.exec_nvmeof_cmd('nvmeof top cpu', session_id='sess1')
            assert exc_info.value.retcode == -errno.EINVAL
            assert str(exc_info.value) == 'boom'

    def test_top_io_get_collector_fail(self):
        with patch('dashboard.services.nvmeof_top_cli.get_collector',
                   side_effect=RuntimeError("boom")):
            with pytest.raises(CmdException) as exc_info:
                self.exec_nvmeof_cmd(
                    'nvmeof top io',
                    nqn='nqn.test',
                    session_id='sess2'
                )
            assert exc_info.value.retcode == -errno.EINVAL
            assert str(exc_info.value) == 'boom'

    def test_top_connection_missing_nqn_returns_einval(self):
        with pytest.raises(CmdException) as exc_info:
            self.exec_nvmeof_cmd(
                'nvmeof top connection',
                nqn='',
                host_nqn='nqn.2014-08.org.nvmexpress:uuid:host1',
                session_id='sess3'
            )
        assert exc_info.value.retcode == -errno.EINVAL
        assert str(exc_info.value) == "Required argument '--nqn' missing"

    def test_top_connection_missing_host_nqn_returns_einval(self):
        with pytest.raises(CmdException) as exc_info:
            self.exec_nvmeof_cmd(
                'nvmeof top connection',
                nqn='nqn.2024-01.io.spdk:cnode1',
                host_nqn='',
                session_id='sess3'
            )
        assert exc_info.value.retcode == -errno.EINVAL
        assert str(exc_info.value) == "Required argument '--host-nqn' missing"

    def test_top_connection_invalid_sort_by_returns_einval(self):
        with pytest.raises(CmdException) as exc_info:
            self.exec_nvmeof_cmd(
                'nvmeof top connection',
                nqn='nqn.2024-01.io.spdk:cnode1',
                host_nqn='nqn.2014-08.org.nvmexpress:uuid:host1',
                sort_by='BadKey',
                session_id='sess3'
            )
        assert exc_info.value.retcode == -errno.EINVAL
        assert "Invalid sort-by 'BadKey'" in str(exc_info.value)

    def test_top_connection_success(self):
        with patch.object(NVMeoFTopConnection, 'run',
                          return_value=(0, 'connection output\n')):
            result = self.exec_nvmeof_cmd(
                'nvmeof top connection',
                nqn='nqn.2024-01.io.spdk:cnode1',
                host_nqn='nqn.2014-08.org.nvmexpress:uuid:host1',
                session_id='sess3'
            )
        assert 'connection output' in result

    def test_top_connection_run_fail(self):
        with patch.object(NVMeoFTopConnection, 'run',
                          return_value=(-errno.ENOENT, 'connection error')):
            with pytest.raises(CmdException) as exc_info:
                self.exec_nvmeof_cmd(
                    'nvmeof top connection',
                    nqn='nqn.2024-01.io.spdk:cnode1',
                    host_nqn='nqn.2014-08.org.nvmexpress:uuid:host1',
                    session_id='sess3'
                )
        assert exc_info.value.retcode == -errno.ENOENT
        assert str(exc_info.value) == 'connection error'

    def test_top_connection_get_collector_fail(self):
        with patch('dashboard.services.nvmeof_top_cli.get_collector',
                   side_effect=RuntimeError("boom")):
            with pytest.raises(CmdException) as exc_info:
                self.exec_nvmeof_cmd(
                    'nvmeof top connection',
                    nqn='nqn.2024-01.io.spdk:cnode1',
                    host_nqn='nqn.2014-08.org.nvmexpress:uuid:host1',
                    session_id='sess3'
                )
        assert exc_info.value.retcode == -errno.EINVAL
        assert str(exc_info.value) == "boom"

    def test_top_connection_star_host_nqn_is_passed_through(self):
        with patch.object(NVMeoFTopConnection, 'run',
                          return_value=(0, 'connection output\n')) as run:
            result = self.exec_nvmeof_cmd(
                'nvmeof top connection',
                nqn='nqn.2016-06.io.spdk:cnode1',
                host_nqn='*',
                session_id='sess3'
            )
        assert 'connection output' in result
        assert run.call_args.args[0].host_nqn == '*'


def _signature_from_cli_command(cmd):
    """Turn a registered CLI command string into ceph_argparse descriptors."""
    sig = []
    # cmd.args is the parameter descriptors; the prefix is separate.
    for word in cmd.args.split():
        if '=' not in word:
            sig.append(word)
            continue
        desc = {}
        for kv in word.split(','):
            key, value = kv.split('=', 1)
            if key in ('req', 'positional'):
                desc[key] = value == 'true'
            else:
                desc[key] = value
        sig.append(desc)
    return parse_funcsig(cmd.prefix.split() + sig)


class TestNvmeofTopConnectionArgparse:
    """CLI parsing for ``ceph nvmeof top connection --host-nqn '*'``."""

    def _sigdict(self):
        from ..cli import DBCLICommand

        cmd = DBCLICommand.COMMANDS['nvmeof top connection']
        return {
            'nvmeof top connection': {
                'sig': _signature_from_cli_command(cmd),
                'help': cmd.desc,
                'flags': Flag.MGR | Flag.POLL,
            }
        }

    def test_quoted_star_host_nqn_is_accepted(self):
        result = validate_command(self._sigdict(), [
            'nvmeof', 'top', 'connection',
            '--nqn', 'nqn.2016-06.io.spdk:cnode1',
            '--host-nqn', '*',
        ])
        assert result.get('nqn') == 'nqn.2016-06.io.spdk:cnode1'
        assert result.get('host_nqn') == '*'

    def test_unquoted_star_expanded_to_dev_is_any_host(self, monkeypatch):
        """An unquoted '*' in '/' becomes filenames and used to fail as 'dev'."""
        # Names that sort before 'dev' fill the optional positionals, so the
        # next name the parser reports is 'dev' (tracker #81676).
        listing = ['afs', 'bin', 'boot', 'dev', 'etc', 'home', 'lib', 'usr']
        monkeypatch.setattr('ceph_argparse.os.listdir', lambda _path='.': listing)

        result = validate_command(self._sigdict(), [
            'nvmeof', 'top', 'connection',
            '--nqn', 'nqn.2016-06.io.spdk:cnode1',
            '--host-nqn', *listing,
        ])
        assert result.get('host_nqn') == '*'
        assert result.get('nqn') == 'nqn.2016-06.io.spdk:cnode1'
        assert 'server_address' not in result

    def test_positional_star_expanded_to_dev_is_any_host(self, monkeypatch):
        listing = ['afs', 'bin', 'boot', 'dev', 'etc', 'home', 'lib', 'usr']
        monkeypatch.setattr('ceph_argparse.os.listdir', lambda _path='.': listing)
        result = validate_command(self._sigdict(), [
            'nvmeof', 'top', 'connection',
            'nqn.2016-06.io.spdk:cnode1',
            *listing,
        ])
        assert result.get('nqn') == 'nqn.2016-06.io.spdk:cnode1'
        assert result.get('host_nqn') == '*'

    def test_literal_host_named_dev_is_not_rewritten(self, monkeypatch):
        monkeypatch.setattr(
            'ceph_argparse.os.listdir',
            lambda _path='.': ['afs', 'bin', 'boot', 'dev', 'etc', 'home'])
        result = validate_command(self._sigdict(), [
            'nvmeof', 'top', 'connection',
            '--nqn', 'nqn.2016-06.io.spdk:cnode1',
            '--host-nqn', 'dev',
        ])
        assert result.get('host_nqn') == 'dev'

    def test_unrelated_option_is_not_rewritten_to_star(self, monkeypatch):
        def fail_listdir(_path='.'):
            raise AssertionError('listdir must not run outside nvmeof top connection')

        monkeypatch.setattr('ceph_argparse.os.listdir', fail_listdir)
        listing = ['afs', 'bin', 'boot', 'dev', 'etc']
        args = ['osd', 'pool', 'set', '--some-opt', *listing]
        assert collapse_shell_globbed_star(args) == args

    def test_other_nvmeof_command_does_not_list_cwd(self, monkeypatch):
        def fail_listdir(_path='.'):
            raise AssertionError('listdir must not run outside nvmeof top connection')

        monkeypatch.setattr('ceph_argparse.os.listdir', fail_listdir)
        listing = ['afs', 'bin', 'boot', 'dev', 'etc']
        args = ['nvmeof', 'top', 'cpu', '--session-id', 's1', *listing]
        assert collapse_shell_globbed_star(args) == args

    def test_listdir_failure_leaves_args_unchanged(self, monkeypatch):
        def fail_listdir(_path='.'):
            raise OSError(errno.EACCES, 'Permission denied')

        monkeypatch.setattr('ceph_argparse.os.listdir', fail_listdir)
        args = [
            'nvmeof', 'top', 'connection',
            '--nqn', 'nqn.2016-06.io.spdk:cnode1',
            '--host-nqn', 'dev',
        ]
        assert collapse_shell_globbed_star(args) == args

    def test_expanded_listing_matched_without_locale_order(self, monkeypatch):
        listing = ['usr', 'lib', 'home', 'etc', 'dev', 'boot', 'bin', 'afs']
        monkeypatch.setattr('ceph_argparse.os.listdir', lambda _path='.': listing)

        result = validate_command(self._sigdict(), [
            'nvmeof', 'top', 'connection',
            '--nqn', 'nqn.2016-06.io.spdk:cnode1',
            '--host-nqn', *listing,
        ])
        assert result.get('host_nqn') == '*'

    def test_help_mentions_quoting_star(self):
        from ..cli import DBCLICommand

        desc = DBCLICommand.COMMANDS['nvmeof top connection'].desc
        assert "host-nqn '*'" in desc
        assert 'quote' in desc
