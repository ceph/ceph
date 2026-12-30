from unittest.mock import MagicMock
from typing import List
from cephadm.services.service_discovery import Root, ServiceDiscovery, SD_USERNAME_KEY, SD_PASSWORD_KEY
from cephadm.services.service_registry import service_registry


class FakeDaemonDescription:
    def __init__(self, ip, ports, hostname, service_name='', daemon_type='', daemon_id=''):
        self.ip = ip
        self.ports = ports
        self.hostname = hostname
        self._service_name = service_name
        self.daemon_type = daemon_type
        self.daemon_id = daemon_id if daemon_id else hostname

    def service_name(self):
        return self._service_name


class FakeCache:
    def get_daemons_by_service(self, service_type):
        if service_type == 'ceph-exporter':
            return [FakeDaemonDescription('1.2.3.4', [9926], 'node0'),
                    FakeDaemonDescription('1.2.3.5', [9926], 'node1')]
        if service_type == 'nvmeof':
            return [FakeDaemonDescription('1.2.3.4', [10008], 'node0'),
                    FakeDaemonDescription('1.2.3.5', [10008], 'node1')]

        if service_type == 'nfs':
            return [FakeDaemonDescription('1.2.3.4', [9587], 'node0'),
                    FakeDaemonDescription('1.2.3.5', [9587], 'node1')]

        if service_type == 'smb':
            return [FakeDaemonDescription('1.2.3.4', [9922], 'node0'),
                    FakeDaemonDescription('1.2.3.5', [9922], 'node1')]

        if service_type == 'container.custom-container':
            return [FakeDaemonDescription('1.2.3.4', [9123], 'node0'),
                    FakeDaemonDescription('1.2.3.5', [9123], 'node1')]

        if service_type == 'pushgateway':
            return [FakeDaemonDescription('1.2.3.4', [9091], 'node0'),
                    FakeDaemonDescription('1.2.3.5', [9091], 'node1')]

        if service_type == 'mgr':
            return [FakeDaemonDescription('1.2.3.4', [9922], 'node0', daemon_type='mgr', daemon_id='fake_active_mgr'),
                    FakeDaemonDescription('1.2.3.5', [9922], 'node1', daemon_type='mgr', daemon_id='fake_standby_mgr')]

        return [FakeDaemonDescription('1.2.3.4', [9100], 'node0'),
                FakeDaemonDescription('1.2.3.5', [9200], 'node1')]

    def get_daemons_by_type(self, daemon_type):
        if daemon_type == 'ingress':
            return [FakeDaemonDescription('1.2.3.4', [9100], 'node0', 'ingress', 'haproxy'),
                    FakeDaemonDescription('1.2.3.5', [9200], 'node1', 'ingress', 'haproxy')]
        else:
            return [FakeDaemonDescription('1.2.3.4', [1234], 'node0', daemon_type, daemon_type),
                    FakeDaemonDescription('1.2.3.5', [1234], 'node1', daemon_type, daemon_type)]


class FakeInventory:
    def get_addr(self, name: str):
        return '1.2.3.4'


class FakeNFSServiceSpec:
    def __init__(self, port, enable_nfs_metrics=True):
        self.monitoring_port = None
        self.monitoring_ip_addrs = None
        self.monitoring_networks = None
        self.enable_nfs_metrics = enable_nfs_metrics


class FakeIngressServiceSpec:
    def __init__(self, port):
        self.monitor_port = port
        self.monitor_ip_addrs = {}
        self.monitor_networks = {}


class FakeServiceSpec:
    def __init__(self, port):
        self.monitor_port = port

    def metrics_exporter_port(self):
        # TODO: for smb only
        return 9922


class FakeSpecDescription:
    def __init__(self, service, port):
        if service == 'ingress':
            self.spec = FakeIngressServiceSpec(port)
        elif service == 'nfs':
            self.spec = FakeNFSServiceSpec(port)
        else:
            self.spec = FakeServiceSpec(port)


class FakeSpecStore():
    def __init__(self, mgr):
        self.mgr = mgr
        self._specs = {'ingress': FakeSpecDescription('ingress', 9049), 'nfs': FakeSpecDescription('nfs', 9587), 'smb': FakeSpecDescription('smb', 9922)}

    def __contains__(self, name):
        return name in self._specs

    def __getitem__(self, name):
        return self._specs[name]


class FakeMgr:
    def __init__(self):
        self.config = ''
        self.check_mon_command = MagicMock(side_effect=self._check_mon_command)
        self.mon_command = MagicMock(side_effect=self._check_mon_command)
        self.template = MagicMock()
        self.log = MagicMock()
        self.inventory = FakeInventory()
        self.cache = FakeCache()
        self.spec_store = FakeSpecStore(self)
        service_registry.init_services(self)

    def get_mgr_id(self):
        return 'mgr-1'

    def _check_mon_command(self, cmd_dict, inbuf=None):
        prefix = cmd_dict.get('prefix')
        if prefix == 'get-cmd':
            return 0, self.config, ''
        if prefix == 'set-cmd':
            self.config = cmd_dict.get('value')
            return 0, 'value set', ''
        return -1, '', 'error'

    def get_module_option_ex(self, module, option, default_value):
        # Port value for prometheus server_port (used by prometheus_sd_config).
        if module == 'prometheus' and option == 'server_port':
            return 9283
        return default_value

    def daemon_is_self(self, d_type, d_id) -> bool:
        if d_type == 'mgr' and d_id == 'fake_active_mgr':
            return True
        return False

    def get_fqdn(self, hostname: str) -> str:
        return hostname


class TestServiceDiscovery:

    def test_get_sd_config_prometheus(self):
        mgr = FakeMgr()
        root = Root(mgr)
        cfg = root.get_sd_config('mgr-prometheus')

        # check response structure
        assert cfg
        for entry in cfg:
            assert 'labels' in entry
            assert 'targets' in entry

        # check content - should return IP address instead of hostname
        assert cfg[0]['targets'] == ['1.2.3.4:9283']

    def test_get_sd_config_prometheus_uses_ip_when_hostname_unresolvable(self, monkeypatch):
        mgr = FakeMgr()

        def _mgr_daemons_no_ip(service_type: str) -> List[FakeDaemonDescription]:
            if service_type == 'mgr':
                return [
                    FakeDaemonDescription(None, [9922], 'node0', daemon_type='mgr', daemon_id='fake_active_mgr'),
                    FakeDaemonDescription('1.2.3.5', [9922], 'node1', daemon_type='mgr', daemon_id='fake_standby_mgr'),
                ]
            return FakeCache().get_daemons_by_service(service_type)

        monkeypatch.setattr(mgr.cache, 'get_daemons_by_service', _mgr_daemons_no_ip)

        root = Root(mgr)
        cfg = root.get_sd_config('mgr-prometheus')

        # Expect fallback to inventory IP (FakeInventory returns 1.2.3.4)
        assert cfg == [{"targets": ["1.2.3.4:9283"], "labels": {}}]

    def test_get_sd_config_node_exporter(self):
        mgr = FakeMgr()
        root = Root(mgr)
        cfg = root.get_sd_config('node-exporter')

        # check response structure
        assert cfg
        for entry in cfg:
            assert 'labels' in entry
            assert 'targets' in entry

        # check content
        assert cfg[0]['targets'] == ['1.2.3.4:9100']
        assert cfg[0]['labels'] == {'instance': 'node0'}
        assert cfg[1]['targets'] == ['1.2.3.5:9200']
        assert cfg[1]['labels'] == {'instance': 'node1'}

    def test_get_sd_config_alertmgr(self):
        mgr = FakeMgr()
        root = Root(mgr)
        cfg = root.get_sd_config('alertmanager')

        # check response structure
        assert cfg
        for entry in cfg:
            assert 'labels' in entry
            assert 'targets' in entry

        # check content
        assert cfg[0]['targets'] == ['1.2.3.4:9100', '1.2.3.5:9200']

    def test_get_sd_config_haproxy(self):
        mgr = FakeMgr()
        root = Root(mgr)
        cfg = root.get_sd_config('haproxy')

        # check response structure
        assert cfg
        for entry in cfg:
            assert 'labels' in entry
            assert 'targets' in entry

        # check content
        assert cfg[0]['targets'] == ['1.2.3.4:9049']
        assert cfg[0]['labels'] == {'instance': 'node0', 'ingress': 'ingress'}
        assert cfg[1]['labels'] == {'instance': 'node1', 'ingress': 'ingress'}

    def test_get_sd_config_ceph_exporter(self):
        mgr = FakeMgr()
        root = Root(mgr)
        cfg = root.get_sd_config('ceph-exporter')

        # check response structure
        assert cfg
        for entry in cfg:
            assert 'labels' in entry
            assert 'targets' in entry

        # check content
        assert cfg[0]['targets'] == ['1.2.3.4:9926']

    def test_get_sd_config_nvmeof(self):
        mgr = FakeMgr()
        root = Root(mgr)
        cfg = root.get_sd_config('nvmeof')

        # check response structure
        assert cfg
        for entry in cfg:
            assert 'labels' in entry
            assert 'targets' in entry

        # check content
        assert cfg[0]['targets'] == ['1.2.3.4:10008']

    def test_get_sd_config_nfs(self):
        mgr = FakeMgr()
        root = Root(mgr)
        cfg = root.get_sd_config('nfs')

        # check response structure
        assert cfg
        for entry in cfg:
            assert 'labels' in entry
            assert 'targets' in entry

        # check content
        assert cfg[0]['targets'] == ['1.2.3.4:9587']
        assert cfg[0]['labels'] == {'instance': 'node0', 'service_name': 'nfs'}

    def test_get_sd_config_nfs_metrics_disabled(self):
        mgr = FakeMgr()
        mgr.spec_store._specs['nfs'].spec.enable_nfs_metrics = False
        root = Root(mgr)
        cfg = root.get_sd_config('nfs')
        assert cfg == []

    def test_get_sd_config_nfs_missing_spec(self):
        mgr = FakeMgr()
        del mgr.spec_store._specs['nfs']
        root = Root(mgr)
        cfg = root.get_sd_config('nfs')
        assert cfg == []

    def test_get_sd_config_nfs_ports_and_colocated_services(self):
        mgr = FakeMgr()
        mgr.spec_store._specs['nfs.a'] = FakeSpecDescription('nfs', 9587)
        mgr.spec_store._specs['nfs.a'].spec.monitoring_port = 9590
        mgr.spec_store._specs['nfs.b'] = FakeSpecDescription('nfs', 9587)
        mgr.spec_store._specs['nfs.c'] = FakeSpecDescription('nfs', 9587)
        mgr.spec_store._specs['nfs.c'].spec.enable_nfs_metrics = False

        mgr.cache.get_daemons_by_type = lambda daemon_type: [
            FakeDaemonDescription('1.2.3.4', [2049], 'node0', 'nfs.a', 'nfs', 'a.node0.0'),
            FakeDaemonDescription('1.2.3.4', [3049, 9588, 31312], 'node0', 'nfs.b', 'nfs', 'b.node0.0'),
            FakeDaemonDescription('1.2.3.5', [2049, 9587, 31311], 'node1', 'nfs.b', 'nfs', 'b.node1.0'),
            FakeDaemonDescription('1.2.3.4', [4049, 9589, 31313], 'node0', 'nfs.c', 'nfs', 'c.node0.0'),
        ]

        root = Root(mgr)
        cfg = root.get_sd_config('nfs')

        assert cfg == [
            {
                'targets': ['1.2.3.4:9590'],
                'labels': {'instance': 'node0', 'service_name': 'nfs.a'},
            },
            {
                'targets': ['1.2.3.4:9588'],
                'labels': {'instance': 'node0', 'service_name': 'nfs.b'},
            },
            {
                'targets': ['1.2.3.5:9587'],
                'labels': {'instance': 'node1', 'service_name': 'nfs.b'},
            },
        ]

    def test_get_sd_config_smb(self):
        mgr = FakeMgr()
        root = Root(mgr)
        cfg = root.get_sd_config('smb')

        # check response structure
        assert cfg
        for entry in cfg:
            assert 'labels' in entry
            assert 'targets' in entry

        # check content
        assert cfg[0]['targets'] == ['1.2.3.4:9922']

    def test_get_sd_config_custom_container(self):
        mgr = FakeMgr()
        root = Root(mgr)
        cfg = root.get_sd_config('container.custom-container')

        # check response structure
        assert cfg
        for entry in cfg:
            assert 'labels' in entry
            assert 'targets' in entry

        # check content
        assert cfg[0]['targets'] == ['1.2.3.4:9123']

    def test_get_sd_config_pushgateway(self):
        mgr = FakeMgr()
        root = Root(mgr)
        cfg = root.get_sd_config('pushgateway')

        assert cfg
        for entry in cfg:
            assert 'labels' in entry
            assert 'targets' in entry

        assert cfg[0]['targets'] == ['1.2.3.4:9091', '1.2.3.5:9091']

    def test_get_sd_config_invalid_service(self):
        mgr = FakeMgr()
        root = Root(mgr)
        cfg = root.get_sd_config('invalid-service')
        assert cfg == []


class FakeStoreMgr:
    def __init__(self, store=None):
        self.store = dict(store or {})

    def get_store(self, key):
        return self.store.get(key)

    def set_store(self, key, value):
        self.store[key] = value


class TestServiceDiscoveryCredentials:

    def test_credentials_created_on_init(self):
        mgr = FakeStoreMgr()
        sd = ServiceDiscovery(mgr)
        username = mgr.store[SD_USERNAME_KEY]
        password = mgr.store[SD_PASSWORD_KEY]
        assert username and password
        assert sd.get_credentials() == (username, password)
        # a later instance (mgr restart or failover) keeps them
        ServiceDiscovery(mgr)
        assert mgr.store == {SD_USERNAME_KEY: username, SD_PASSWORD_KEY: password}

    def test_credentials_from_store(self):
        stored = {SD_USERNAME_KEY: 'user', SD_PASSWORD_KEY: 'secret'}
        mgr = FakeStoreMgr(stored)
        sd = ServiceDiscovery(mgr)
        assert sd.get_credentials() == ('user', 'secret')
        assert mgr.store == stored

    def test_validate_password_uses_stored_credentials(self):
        mgr = FakeStoreMgr({SD_USERNAME_KEY: 'user', SD_PASSWORD_KEY: 'secret'})
        sd = ServiceDiscovery(mgr)
        assert sd.validate_password('localhost', 'user', 'secret')
        assert not sd.validate_password('localhost', 'user', 'wrong')
        assert not sd.validate_password('localhost', 'other', 'secret')
        # follows the store, with no cached copy to get out of date
        mgr.set_store(SD_PASSWORD_KEY, 'rotated')
        assert sd.validate_password('localhost', 'user', 'rotated')
        assert not sd.validate_password('localhost', 'user', 'secret')
