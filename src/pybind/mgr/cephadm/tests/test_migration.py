import json
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from ceph.deployment.service_spec import (
    PlacementSpec,
    ServiceSpec,
    HostPlacementSpec,
    RGWSpec,
    IngressSpec,
    IscsiServiceSpec,
    GrafanaSpec,
    CertificateSource,
    NFSServiceSpec,
    TracingSpec,
)
from ceph.utils import datetime_to_str, datetime_now
from cephadm import CephadmOrchestrator
from cephadm.inventory import HOST_CACHE_PREFIX, SPEC_STORE_PREFIX
from cephadm.migrations import LAST_MIGRATION
from cephadm.tests.fixtures import _run_cephadm, wait, with_host, receive_agent_metadata_all_hosts
from cephadm.serve import CephadmServe
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec
from cephadm.services.service_registry import service_registry
from orchestrator import DaemonDescription, OrchestratorError
from tests import mock

COMBINED_CERT_KEY = """
-----BEGIN CERTIFICATE-----
MIIDZTCCAk2gAwIBAgIUcf+7lpo2INwTIulhXOb78i4PL7gwDQYJKoZIhvcNAQEL
BQAwQjELMAkGA1UEBhMCWFgxFTATBgNVBAcMDERlZmF1bHQgQ2l0eTEcMBoGA1UE
CgwTRGVmYXVsdCBDb21wYW55IEx0ZDAeFw0yNTAxMjgxNDE0MzlaFw0yNTA1MDgx
NDE0MzlaMEIxCzAJBgNVBAYTAlhYMRUwEwYDVQQHDAxEZWZhdWx0IENpdHkxHDAa
BgNVBAoME0RlZmF1bHQgQ29tcGFueSBMdGQwggEiMA0GCSqGSIb3DQEBAQUAA4IB
DwAwggEKAoIBAQC5xpfgFsX7I19HGW2YE6vz0TNni2dM1ItQoP0WaX55bNEwLsj9
hHTZ7vgTH6ZkaNp0U73Mq+0tM8UPRrNFBKhy5cE/D+l7aV5KUr4mgPK6Tgrgk0iS
83nymladgSKRjN75HH8SMg2lLVoivfrAAMh58JA2zFUFZaZQnD1eL/+waht9qpCd
ilsY3MVKuElZ3ndxSaTuISLhPS8GO7jkCbCThfkrnk5IeCd5trN8ho55Ev5U5Axg
bUgHlJxzUr9wLTzKW0x9D5qbLTvaC9VsUN+SdQW01pTs4MLPuKsnjLGaG91sEbZl
n4Ub7bXvNey9z0heGE/NJX+Q5EkkhFV5TLvZAgMBAAGjUzBRMB0GA1UdDgQWBBSz
OgD/EZsfAuDpt4wv1qVMcNlbajAfBgNVHSMEGDAWgBSzOgD/EZsfAuDpt4wv1qVM
cNlbajAPBgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUAA4IBAQBJ/PMFQFn2
6PeHEneLnxQqggg2FulM6tYc+XHuRCUW9koNBHVn5/CTw6MZ6oxRwVtY4w9GHZSk
TvL6xAwk5exIwYJFdLe5XMNXtIy6Hz9BVVLRkL9u/yDXh0Bsi5vVwF14rL7956K4
XQQXdUCuT5GF3u+2g+nnbYz1N00XG8YMiT0a8ZKrVUFi3l12muULzrw5YsBWenGC
DdVBRQEsl2ZJYN+/01TO9fScbv9ANQFUJpvtVCQjTWj4WOIhnhm8dHXD3ppMdccT
y7jEpinQvVQxfGIshLMi4rtK5sMpS4Qx5gzyU4ccHSDgdSrIC7zjNY9YdS0X7+je
QTkccglYXmZ6
-----END CERTIFICATE-----
-----BEGIN PRIVATE KEY-----
MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC5xpfgFsX7I19H
GW2YE6vz0TNni2dM1ItQoP0WaX55bNEwLsj9hHTZ7vgTH6ZkaNp0U73Mq+0tM8UP
RrNFBKhy5cE/D+l7aV5KUr4mgPK6Tgrgk0iS83nymladgSKRjN75HH8SMg2lLVoi
vfrAAMh58JA2zFUFZaZQnD1eL/+waht9qpCdilsY3MVKuElZ3ndxSaTuISLhPS8G
O7jkCbCThfkrnk5IeCd5trN8ho55Ev5U5AxgbUgHlJxzUr9wLTzKW0x9D5qbLTva
C9VsUN+SdQW01pTs4MLPuKsnjLGaG91sEbZln4Ub7bXvNey9z0heGE/NJX+Q5Ekk
hFV5TLvZAgMBAAECggEACCGMWi871/X3YJn9mdiISSjsLcS7OEwTgOt/fyd7vhCD
7IoY0j6lwqXazzN3ksgRONAzNOTPyyH5XZyD207DmT4XHVbFGFmQbILsmtDSTuTq
IK1WLSBhjHJW4irHerKGcrNdmHC101MYH0lxHATRU8PW/Ay7c1cqVoCZRnHvFgLQ
YZHxhskDnMTaXX0lw+CCq7ajUg2Su2u7tC7LiG/n4cjBNTblB7vmyAiFo1xoYqam
GuwtkLGZW1RxvCi13HGIKAU9VnwKOyzhJp9ZBcx1Xshiaqazwhpf8PhP8mT2kLFg
ti5NVxadbD78VGMC5bfH6lZdm4/MLlaqMejb6QXCRQKBgQDcd72c4FJpXpXWMR6g
ROw60tn6qjSpH0YJ96bf19UGgNcYVUCiZrgG7ENx6SabjUJwqxi3qCxneD+J7caL
Befd2Can4vf6U3o3DV/a86Dz6Qd4n7n6MU39aOg2jsCriknfOUkWfnGgvMaPzduU
O1rFF0xpezIQkU3HjaN4aLGSswKBgQDXt3/EsRIk8xYQvcUTaWAQdaxtRewS9Tc2
m6MdU6der8C6fTydggUBdkURawFehdpNmKiymBJJFniCs/EuGmKKHjupW04Kmwin
isaA+tSwLQ01tL1G7xhydb85sbfBXzel4fztmk2OB+IpB4rvTFlP8t2z/bQQumjN
WPLUwz7NQwKBgFZ4AD5PHQOGvW3Mxh5F6gEIQcY2i4Dpaybtot2YYUyzq6k3hqor
b3IHqEw9DY9kz/IwqPkfVIsgdos6XuyX3GD+Lesa8feUVhLRhA70DuSbOPruapre
S6BgTPNY+ehNzLtoVGomHZrVb2tnaf+xZ+B1Str0Hqaw1ri1rK/FICBRAoGBALbn
T95mhQvvUPZA8ajT4DAUlm7QqqooYPhcXqGvHGqcer2lEpA6fiQPM+Dg6fhLZh4F
IoTLjDWMaAHqsMR2erbBi7S9Rh6X9W6ZrFYQV+ZJTLoM1bAfaosia1Fv7m53Xae5
Rcvw2XFkHc7MJnFgOxoewvyqUNMeO15h3QOpyMYhAoGABm6bQcIdmv3e+GVoraXA
lsmM4/lRi/HmRHGtQ7kjKvT09YBQ3/qm04QwvwQtik7ws7t8VODQSgZC6re0TU7Y
RPw+RGrt0nnmMUP2jJ6SKPCXmw55tW7FcvBJeAM4komEUoLrnKfwkaRy8SKSt8a0
HlBxebJND7cfu20WpwErmhU=
-----END PRIVATE KEY-----
"""


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_scheduler(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'host1', refresh_hosts=False):
        with with_host(cephadm_module, 'host2', refresh_hosts=False):

            # emulate the old scheduler:
            c = cephadm_module.apply_rgw(
                ServiceSpec('rgw', 'r.z', placement=PlacementSpec(host_pattern='*', count=2))
            )
            assert wait(cephadm_module, c) == 'Scheduled rgw.r.z update...'

            # with pytest.raises(OrchestratorError, match="cephadm migration still ongoing. Please wait, until the migration is complete."):
            CephadmServe(cephadm_module)._apply_all_services()

            cephadm_module.migration_current = 0
            cephadm_module.migration.migrate()
            # assert we need all daemons.
            assert cephadm_module.migration_current == 0

            CephadmServe(cephadm_module)._refresh_hosts_and_daemons()
            receive_agent_metadata_all_hosts(cephadm_module)
            cephadm_module.migration.migrate()

            CephadmServe(cephadm_module)._apply_all_services()

            out = {o.hostname for o in wait(cephadm_module, cephadm_module.list_daemons())}
            assert out == {'host1', 'host2'}

            c = cephadm_module.apply_rgw(
                ServiceSpec('rgw', 'r.z', placement=PlacementSpec(host_pattern='host1', count=2))
            )
            assert wait(cephadm_module, c) == 'Scheduled rgw.r.z update...'

            # Sorry, for this hack, but I need to make sure, Migration thinks,
            # we have updated all daemons already.
            cephadm_module.cache.last_daemon_update['host1'] = datetime_now()
            cephadm_module.cache.last_daemon_update['host2'] = datetime_now()

            cephadm_module.migration_current = 0
            cephadm_module.migration.migrate()
            assert cephadm_module.migration_current >= 2

            out = [o.spec.placement for o in wait(
                cephadm_module, cephadm_module.describe_service())]
            assert out == [PlacementSpec(count=2, hosts=[HostPlacementSpec(
                hostname='host1', network='', name=''), HostPlacementSpec(hostname='host2', network='', name='')])]


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_service_id_mon_one(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'host1'):
        cephadm_module.set_store(SPEC_STORE_PREFIX + 'mon.wrong', json.dumps({
            'spec': {
                'service_type': 'mon',
                'service_id': 'wrong',
                'placement': {
                    'hosts': ['host1']
                }
            },
            'created': datetime_to_str(datetime_now()),
        }, sort_keys=True),
        )

        cephadm_module.spec_store.load()

        assert len(cephadm_module.spec_store.all_specs) == 1
        assert cephadm_module.spec_store.all_specs['mon.wrong'].service_name() == 'mon'

        cephadm_module.migration_current = 1
        cephadm_module.migration.migrate()
        assert cephadm_module.migration_current >= 2

        assert len(cephadm_module.spec_store.all_specs) == 1
        assert cephadm_module.spec_store.all_specs['mon'] == ServiceSpec(
            service_type='mon',
            unmanaged=True,
            placement=PlacementSpec(hosts=['host1'])
        )


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_service_id_mon_two(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'host1'):
        cephadm_module.set_store(SPEC_STORE_PREFIX + 'mon', json.dumps({
            'spec': {
                'service_type': 'mon',
                'placement': {
                    'count': 5,
                }
            },
            'created': datetime_to_str(datetime_now()),
        }, sort_keys=True),
        )
        cephadm_module.set_store(SPEC_STORE_PREFIX + 'mon.wrong', json.dumps({
            'spec': {
                'service_type': 'mon',
                'service_id': 'wrong',
                'placement': {
                    'hosts': ['host1']
                }
            },
            'created': datetime_to_str(datetime_now()),
        }, sort_keys=True),
        )

        cephadm_module.spec_store.load()

        assert len(cephadm_module.spec_store.all_specs) == 2
        assert cephadm_module.spec_store.all_specs['mon.wrong'].service_name() == 'mon'
        assert cephadm_module.spec_store.all_specs['mon'].service_name() == 'mon'

        cephadm_module.migration_current = 1
        cephadm_module.migration.migrate()
        assert cephadm_module.migration_current >= 2

        assert len(cephadm_module.spec_store.all_specs) == 1
        assert cephadm_module.spec_store.all_specs['mon'] == ServiceSpec(
            service_type='mon',
            unmanaged=True,
            placement=PlacementSpec(count=5)
        )


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_service_id_mds_one(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'host1'):
        cephadm_module.set_store(SPEC_STORE_PREFIX + 'mds', json.dumps({
            'spec': {
                'service_type': 'mds',
                'placement': {
                    'hosts': ['host1']
                }
            },
            'created': datetime_to_str(datetime_now()),
        }, sort_keys=True),
        )

        cephadm_module.spec_store.load()

        # there is nothing to migrate, as the spec is gone now.
        assert len(cephadm_module.spec_store.all_specs) == 0


@mock.patch("cephadm.services.nfs.NFSService.run_grace_tool", mock.MagicMock())
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_nfs_initial(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'host1'):
        cephadm_module.set_store(
            SPEC_STORE_PREFIX + 'mds',
            json.dumps({
                'spec': {
                    'service_type': 'nfs',
                    'service_id': 'foo',
                    'placement': {
                        'hosts': ['host1']
                    },
                    'spec': {
                        'pool': 'mypool',
                        'namespace': 'foons',
                    },
                },
                'created': datetime_to_str(datetime_now()),
            }, sort_keys=True),
        )
        cephadm_module.migration_current = 1
        cephadm_module.spec_store.load()

        ls = json.loads(cephadm_module.get_store('nfs_migration_queue'))
        assert ls == [['foo', 'mypool', 'foons']]

        cephadm_module.migration.migrate(True)
        assert cephadm_module.migration_current == 2

        cephadm_module.migration.migrate()
        assert cephadm_module.migration_current == LAST_MIGRATION


@mock.patch("cephadm.services.nfs.NFSService.run_grace_tool", mock.MagicMock())
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_nfs_initial_octopus(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'host1'):
        cephadm_module.set_store(
            SPEC_STORE_PREFIX + 'mds',
            json.dumps({
                'spec': {
                    'service_type': 'nfs',
                    'service_id': 'ganesha-foo',
                    'placement': {
                        'hosts': ['host1']
                    },
                    'spec': {
                        'pool': 'mypool',
                        'namespace': 'foons',
                    },
                },
                'created': datetime_to_str(datetime_now()),
            }, sort_keys=True),
        )
        cephadm_module.migration_current = 1
        cephadm_module.spec_store.load()

        ls = json.loads(cephadm_module.get_store('nfs_migration_queue'))
        assert ls == [['ganesha-foo', 'mypool', 'foons']]

        cephadm_module.migration.migrate(True)
        assert cephadm_module.migration_current == 2

        cephadm_module.migration.migrate()
        assert cephadm_module.migration_current == LAST_MIGRATION


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_admin_client_keyring(cephadm_module: CephadmOrchestrator):
    assert 'client.admin' not in cephadm_module.keys.keys

    cephadm_module.migration_current = 3
    cephadm_module.migration.migrate()
    assert cephadm_module.migration_current == LAST_MIGRATION

    assert cephadm_module.keys.keys['client.admin'].placement.label == '_admin'


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_set_sane_value(cephadm_module: CephadmOrchestrator):
    cephadm_module.migration_current = 0
    cephadm_module.migration.set_sane_migration_current()
    assert cephadm_module.migration_current == 0

    cephadm_module.migration_current = LAST_MIGRATION
    cephadm_module.migration.set_sane_migration_current()
    assert cephadm_module.migration_current == LAST_MIGRATION

    cephadm_module.migration_current = None
    cephadm_module.migration.set_sane_migration_current()
    assert cephadm_module.migration_current == LAST_MIGRATION

    cephadm_module.migration_current = LAST_MIGRATION + 1
    cephadm_module.migration.set_sane_migration_current()
    assert cephadm_module.migration_current == 0

    cephadm_module.migration_current = None
    ongoing = cephadm_module.migration.is_migration_ongoing()
    assert not ongoing
    assert cephadm_module.migration_current == LAST_MIGRATION

    cephadm_module.migration_current = LAST_MIGRATION + 1
    ongoing = cephadm_module.migration.is_migration_ongoing()
    assert ongoing
    assert cephadm_module.migration_current == 0


@pytest.mark.parametrize(
    "rgw_spec_store_entry, should_migrate",
    [
        ({
            'spec': {
                'service_type': 'rgw',
                'service_name': 'rgw.foo',
                'service_id': 'foo',
                'placement': {
                    'hosts': ['host1']
                },
                'spec': {
                    'rgw_frontend_type': 'beast  tcp_nodelay=1    request_timeout_ms=65000   rgw_thread_pool_size=512',
                    'rgw_frontend_port': '5000',
                },
            },
            'created': datetime_to_str(datetime_now()),
        }, True),
        ({
            'spec': {
                'service_type': 'rgw',
                'service_name': 'rgw.foo',
                'service_id': 'foo',
                'placement': {
                    'hosts': ['host1']
                },
            },
            'created': datetime_to_str(datetime_now()),
        }, False),
    ]
)
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_rgw_spec(cephadm_module: CephadmOrchestrator, rgw_spec_store_entry, should_migrate):
    with with_host(cephadm_module, 'host1'):
        cephadm_module.set_store(
            SPEC_STORE_PREFIX + 'rgw',
            json.dumps(rgw_spec_store_entry, sort_keys=True),
        )

        # make sure rgw_migration_queue is populated accordingly
        cephadm_module.migration_current = 1
        cephadm_module.spec_store.load()
        ls = json.loads(cephadm_module.get_store('rgw_migration_queue'))
        assert 'rgw' == ls[0]['spec']['service_type']

        # shortcut rgw_migration_queue loading by directly assigning
        # ls output to rgw_migration_queue list
        cephadm_module.migration.rgw_migration_queue = ls

        # skip other migrations and go directly to 5_6 migration (RGW spec)
        cephadm_module.migration_current = 5
        cephadm_module.migration.migrate()
        assert cephadm_module.migration_current == LAST_MIGRATION

        if should_migrate:
            # make sure the spec has been migrated and the the param=value entries
            # that were part of the rgw_frontend_type are now in the new
            # 'rgw_frontend_extra_args' list
            assert 'rgw.foo' in cephadm_module.spec_store.all_specs
            rgw_spec = cephadm_module.spec_store.all_specs['rgw.foo']
            assert dict(rgw_spec.to_json()) == {'service_type': 'rgw',
                                                'service_id': 'foo',
                                                'service_name': 'rgw.foo',
                                                'placement': {'hosts': ['host1']},
                                                'spec': {
                                                    'rgw_frontend_extra_args': ['tcp_nodelay=1',
                                                                                'request_timeout_ms=65000',
                                                                                'rgw_thread_pool_size=512'],
                                                    'rgw_frontend_port': '5000',
                                                    'rgw_frontend_type': 'beast',
                                                    'rgw_exit_timeout_secs': 120,
                                                }}
        else:
            # in a real environment, we still expect the spec to be there,
            # just untouched by the migration. For this test specifically
            # though, the spec will only have ended up in the spec store
            # if it was migrated, so we can use this to test the spec
            # was untouched
            assert 'rgw.foo' not in cephadm_module.spec_store.all_specs


def test_migrate_nfs_old_userid_only_old_format(cephadm_module: CephadmOrchestrator):
    """migrate_10_11 should only record NFS services that still have old per-daemon auth entities."""
    old_daemon_id = 'foo.0.0.host1.abc123'
    new_daemon_id = 'bar.0.0.host1.def456'
    old_service = 'nfs.foo'
    new_service = 'nfs.bar'

    cephadm_module.spec_store._specs = {
        old_service: NFSServiceSpec(service_id='foo', placement=PlacementSpec(hosts=['host1'])),
        new_service: NFSServiceSpec(service_id='bar', placement=PlacementSpec(hosts=['host1'])),
    }
    cephadm_module.cache.daemons = {
        'host1': {
            f'nfs.{old_daemon_id}': DaemonDescription('nfs', old_daemon_id, 'host1', service_name=old_service),
            f'nfs.{new_daemon_id}': DaemonDescription('nfs', new_daemon_id, 'host1', service_name=new_service),
        }
    }

    # auth ls lists the old per-daemon entity for nfs.foo only; nfs.bar uses shared userid
    cephadm_module._mon_command_mock_auth_ls = lambda cmd: (
        f'[client.nfs.{old_daemon_id}]\n\tkey = AQFake==\n'
        f'[client.{new_service}]\n\tkey = AQFake==\n'
        f'[client.nfs.{new_daemon_id}-rgw]\n\tkey = AQFake==\n'
    )

    assert cephadm_module.migration.migrate_10_11() is True
    stored = cephadm_module.get_store('nfs_services_with_old_userid')
    assert stored == old_service
    assert new_service not in (stored or '').split(',')


def test_migrate_nfs_old_userid_skips_when_no_old_entities(cephadm_module: CephadmOrchestrator):
    """Services that already use the shared service_name userid must not be recorded."""
    daemon_id = 'foo.host1.abc123'
    service_name = 'nfs.foo'

    cephadm_module.spec_store._specs = {
        service_name: NFSServiceSpec(service_id='foo', placement=PlacementSpec(hosts=['host1'])),
    }
    cephadm_module.cache.daemons = {
        'host1': {
            f'nfs.{daemon_id}': DaemonDescription('nfs', daemon_id, 'host1'),
        }
    }
    cephadm_module._mon_command_mock_auth_ls = lambda cmd: (
        f'client.{service_name}\n'
        f'client.nfs.{daemon_id}-rgw\n'
    )

    assert cephadm_module.migration.migrate_10_11() is True
    assert cephadm_module.get_store('nfs_services_with_old_userid') is None


@mock.patch('cephadm.migrations.get_cert_issuer_info')
def test_migrate_grafana_custom_certs(mock_get_cert_issuer_info, cephadm_module: CephadmOrchestrator):
    from datetime import datetime, timezone

    grafana_spec = GrafanaSpec(service_id='grafana', ssl=True)
    cephadm_module.spec_store._specs = {
        'grafana': grafana_spec,
    }
    cephadm_module.spec_store.spec_created['grafana'] = datetime.now(timezone.utc)

    cephadm_module.set_store('host1/grafana_crt', 'grafana_cert1')
    cephadm_module.set_store('host1/grafana_key', 'grafana_key1')
    cephadm_module.set_store('host2/grafana_crt', 'grafana_cert2')
    cephadm_module.set_store('host2/grafana_key', 'grafana_key2')
    cephadm_module.cache.daemons = {'host1': {'grafana.host1': DaemonDescription('grafana', 'host1', 'host1')},
                                    'host2': {'grafana.host2': DaemonDescription('grafana', 'host2', 'host2')}}

    mock_get_cert_issuer_info.return_value = ('CustomOrg', 'MockCustomOrg')  # Force grafana certs to be custom
    cephadm_module.migration.migrate_6_7()

    assert cephadm_module.cert_mgr.get_cert('grafana_ssl_cert', host='host1')
    assert cephadm_module.cert_mgr.get_cert('grafana_ssl_cert', host='host2')
    assert cephadm_module.cert_mgr.get_key('grafana_ssl_key', host='host1')
    assert cephadm_module.cert_mgr.get_key('grafana_ssl_key', host='host2')
    assert cephadm_module.spec_store._specs['grafana'].certificate_source == CertificateSource.REFERENCE.value


def _expiring_self_signed_cert(organisation: str, common_name: str, days: int):
    """Self-signed cert expiring in `days` days (negative: already expired)."""
    from datetime import datetime, timedelta, timezone
    from cryptography import x509
    from cryptography.x509.oid import NameOID
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([
        x509.NameAttribute(NameOID.ORGANIZATION_NAME, organisation),
        x509.NameAttribute(NameOID.COMMON_NAME, common_name),
    ])
    now = datetime.now(timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=30))
        .not_valid_after(now + timedelta(days=days))
        .sign(key, hashes.SHA256())
    )
    cert_pem = cert.public_bytes(serialization.Encoding.PEM).decode()
    key_pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.TraditionalOpenSSL,
        serialization.NoEncryption(),
    ).decode()
    return cert_pem, key_pem


def _setup_tentacle_grafana(cephadm_module: CephadmOrchestrator, hosts, legacy_certs, legacy_keys):
    from datetime import datetime, timezone

    spec = GrafanaSpec(ssl=True, certificate_source=CertificateSource.CEPHADM_SIGNED.value)
    cephadm_module.spec_store._specs = {'grafana': spec}
    cephadm_module.spec_store.spec_created['grafana'] = datetime.now(timezone.utc)
    cephadm_module.cache.daemons = {
        h: {f'grafana.{h}': DaemonDescription('grafana', h, h)} for h in hosts
    }
    if legacy_certs:
        cephadm_module.set_store('cert_store.cert.grafana_cert', json.dumps(legacy_certs))
    if legacy_keys:
        cephadm_module.set_store('cert_store.key.grafana_key', json.dumps(legacy_keys))


def _grafana_source(cephadm_module: CephadmOrchestrator) -> str:
    return cephadm_module.spec_store._specs['grafana'].certificate_source


def test_migrate_12_13_tentacle_grafana_user_certs(cephadm_module: CephadmOrchestrator):
    """User-provided Tentacle Grafana certs are carried over as editable pairs and the spec uses them."""
    from mgr_util import create_self_signed_cert

    cert1, key1 = create_self_signed_cert('Acme', 'host1.example.com')
    cert2, key2 = create_self_signed_cert('Acme', 'host2.example.com')
    _setup_tentacle_grafana(
        cephadm_module, ['host1', 'host2'],
        {'host1': {'cert': cert1, 'user_made': True},
         # Squid custom certs were carried into the Tentacle store without user_made
         'host2': {'cert': cert2, 'user_made': False}},
        {'host1': {'key': key1, 'user_made': True},
         'host2': {'key': key2, 'user_made': False}},
    )

    assert cephadm_module.migration.migrate_12_13() is True

    cert_mgr = cephadm_module.cert_mgr
    assert cert_mgr.get_cert('grafana_ssl_cert', host='host1') == cert1
    assert cert_mgr.get_key('grafana_ssl_key', host='host1') == key1
    assert cert_mgr.get_cert('grafana_ssl_cert', host='host2') == cert2
    assert cert_mgr.get_key('grafana_ssl_key', host='host2') == key2
    for host in ['host1', 'host2']:
        assert cert_mgr.is_cert_editable('grafana_ssl_cert', host=host)
        assert cert_mgr.key_store.get_tlsobject('grafana_ssl_key', host=host).editable
    assert _grafana_source(cephadm_module) == CertificateSource.REFERENCE.value

    # the legacy entries are removed from the store once processed
    assert cephadm_module.get_store('cert_store.cert.grafana_cert') is None
    assert cephadm_module.get_store('cert_store.key.grafana_key') is None

    # migrated keys are kept when the service reconciles its certificates
    grafana = service_registry.get_service('grafana')
    grafana.reconcile_certificates(CephadmDaemonDeploySpec(host='host1', daemon_id='host1',
                                                           service_name='grafana', daemon_type='grafana'))
    assert cert_mgr.get_key('grafana_ssl_key', host='host1') == key1


def test_migrate_12_13_tentacle_grafana_cephadm_certs(cephadm_module: CephadmOrchestrator):
    """Cephadm-generated Tentacle and Squid Grafana certs are left for cephadm to regenerate."""
    from mgr_util import create_self_signed_cert

    root_signed = cephadm_module.cert_mgr.generate_cert(['host1'], ['10.0.0.1'])
    # since f967ac061eb the monitoring stack issued self-signed certs with
    # create_self_signed_cert('Ceph', <host fqdn>): issuer O=Ceph, CN=<fqdn>
    squid_cert, squid_key = create_self_signed_cert('Ceph', 'host2.example.com')
    _setup_tentacle_grafana(
        cephadm_module, ['host1', 'host2'],
        {'host1': {'cert': root_signed.cert, 'user_made': False},
         'host2': {'cert': squid_cert, 'user_made': False}},
        {'host1': {'key': root_signed.key, 'user_made': False},
         'host2': {'key': squid_key, 'user_made': False}},
    )

    assert cephadm_module.migration.migrate_12_13() is True

    for host in ['host1', 'host2']:
        assert not cephadm_module.cert_mgr.cert_exists('grafana_ssl_cert', host=host)
    assert _grafana_source(cephadm_module) == CertificateSource.CEPHADM_SIGNED.value
    # cephadm-generated entries are dropped from the legacy store as well
    assert cephadm_module.get_store('cert_store.cert.grafana_cert') is None
    assert cephadm_module.get_store('cert_store.key.grafana_key') is None


def test_migrate_12_13_tentacle_grafana_near_expiry_cert(cephadm_module: CephadmOrchestrator):
    """A user cert inside the renewal window is migrated; health checks report the expiry."""
    cephadm_module.certificate_renewal_threshold_days = 30
    cert1, key1 = _expiring_self_signed_cert('Acme', 'host1.example.com', days=10)
    _setup_tentacle_grafana(
        cephadm_module, ['host1'],
        {'host1': {'cert': cert1, 'user_made': True}},
        {'host1': {'key': key1, 'user_made': True}},
    )

    assert cephadm_module.migration.migrate_12_13() is True

    cert_mgr = cephadm_module.cert_mgr
    assert cert_mgr.get_cert('grafana_ssl_cert', host='host1') == cert1
    assert cert_mgr.get_key('grafana_ssl_key', host='host1') == key1
    assert cert_mgr.is_cert_editable('grafana_ssl_cert', host='host1')
    assert _grafana_source(cephadm_module) == CertificateSource.REFERENCE.value


def test_migrate_12_13_tentacle_grafana_partial_hosts(cephadm_module: CephadmOrchestrator):
    """The spec keeps cephadm-signed and a health warning fires when some hosts lack a user cert."""
    from mgr_util import create_self_signed_cert

    cephadm_module.certificate_renewal_threshold_days = 30
    cert1, key1 = create_self_signed_cert('Acme', 'host1.example.com')
    cert2, _ = create_self_signed_cert('Acme', 'host2.example.com')
    cert3, key3 = _expiring_self_signed_cert('Acme', 'host3.example.com', days=-1)
    cert4, key4 = _expiring_self_signed_cert('Acme', 'host4.example.com', days=10)
    _setup_tentacle_grafana(
        cephadm_module, ['host1', 'host2', 'host3', 'host4'],
        {'host1': {'cert': cert1, 'user_made': True},
         'host2': {'cert': cert2, 'user_made': True},
         'host3': {'cert': cert3, 'user_made': True},
         'host4': {'cert': cert4, 'user_made': True}},
        {'host1': {'key': key1, 'user_made': True},
         'host3': {'key': key3, 'user_made': True},
         'host4': {'key': key4, 'user_made': True}},
    )

    assert cephadm_module.migration.migrate_12_13() is True

    cert_mgr = cephadm_module.cert_mgr
    assert cert_mgr.get_cert('grafana_ssl_cert', host='host1') == cert1
    assert not cert_mgr.cert_exists('grafana_ssl_cert', host='host2')  # no key
    assert not cert_mgr.cert_exists('grafana_ssl_cert', host='host3')  # expired
    assert cert_mgr.get_cert('grafana_ssl_cert', host='host4') == cert4  # near expiry: migrated
    assert _grafana_source(cephadm_module) == CertificateSource.CEPHADM_SIGNED.value
    assert 'CEPHADM_MIGRATION_WARNING' in cephadm_module.health_checks

    # processed hosts are dropped from the legacy entry, unprocessed ones are kept
    remaining = json.loads(cephadm_module.get_store('cert_store.cert.grafana_cert'))
    assert set(remaining.keys()) == {'host2', 'host3'}


def test_migrate_12_13_tentacle_grafana_keeps_existing_certs(cephadm_module: CephadmOrchestrator):
    """Certs already provisioned under the new names take precedence over the Tentacle ones."""
    from mgr_util import create_self_signed_cert

    old_cert, old_key = create_self_signed_cert('Acme', 'old.example.com')
    new_cert, new_key = create_self_signed_cert('Acme', 'new.example.com')
    _setup_tentacle_grafana(
        cephadm_module, ['host1'],
        {'host1': {'cert': old_cert, 'user_made': True}},
        {'host1': {'key': old_key, 'user_made': True}},
    )
    cephadm_module.cert_mgr.save_cert('grafana_ssl_cert', new_cert, host='host1', user_made=True, editable=True)
    cephadm_module.cert_mgr.save_key('grafana_ssl_key', new_key, host='host1', user_made=True, editable=True)

    assert cephadm_module.migration.migrate_12_13() is True

    assert cephadm_module.cert_mgr.get_cert('grafana_ssl_cert', host='host1') == new_cert
    assert cephadm_module.cert_mgr.get_key('grafana_ssl_key', host='host1') == new_key
    assert _grafana_source(cephadm_module) == CertificateSource.REFERENCE.value
    # the superseded legacy entry is dropped
    assert cephadm_module.get_store('cert_store.cert.grafana_cert') is None


def test_migrate_12_13_without_tentacle_grafana_certs(cephadm_module: CephadmOrchestrator):
    """Clusters without Tentacle Grafana cert entries complete the migration unchanged."""
    _setup_tentacle_grafana(cephadm_module, ['host1'], {}, {})

    assert cephadm_module.migration.migrate_12_13() is True
    assert _grafana_source(cephadm_module) == CertificateSource.CEPHADM_SIGNED.value


def test_migrate_cert_store(cephadm_module: CephadmOrchestrator):
    rgw_spec = RGWSpec(service_id='foo', rgw_frontend_ssl_certificate=COMBINED_CERT_KEY, ssl=True)
    iscsi_spec = IscsiServiceSpec(service_id='foo', pool='foo', ssl_cert='iscsi_cert', ssl_key='iscsi_key')
    ingress_spec = IngressSpec(service_id='rgw.foo', ssl_cert='ingress_cert', ssl_key='ingress_key', ssl=True)
    cephadm_module.spec_store._specs = {
        'rgw.foo': rgw_spec,
        'iscsi.foo': iscsi_spec,
        'ingress.rgw.foo': ingress_spec
    }

    cephadm_module.set_store('cephadm_agent/root/cert', 'agent_cert')
    cephadm_module.set_store('cephadm_agent/root/key', 'agent_key')
    cephadm_module.set_store('service_discovery/root/cert', 'service_discovery_cert')
    cephadm_module.set_store('service_discovery/root/key', 'service_discovery_key')

    cephadm_module.migration.migrate_6_7()

    assert cephadm_module.cert_mgr.get_cert('rgw_ssl_cert', service_name='rgw.foo')
    assert cephadm_module.cert_mgr.get_cert('iscsi_ssl_cert', service_name='iscsi.foo')
    assert cephadm_module.cert_mgr.get_key('iscsi_ssl_key', service_name='iscsi.foo')
    assert cephadm_module.cert_mgr.get_cert('ingress_ssl_cert', service_name='ingress.rgw.foo')
    assert cephadm_module.cert_mgr.get_key('ingress_ssl_key', service_name='ingress.rgw.foo')


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_host_pattern_uppercase(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'host1'):
        cephadm_module.set_store(SPEC_STORE_PREFIX + 'mon', json.dumps({
            'spec': {
                'service_type': 'mon',
                'placement': {
                    'host_pattern': 'MYHOST-[0-2]'
                }
            },
            'created': datetime_to_str(datetime_now()),
        }, sort_keys=True))
        cephadm_module.set_store(SPEC_STORE_PREFIX + 'crash', json.dumps({
            'spec': {
                'service_type': 'crash',
                'placement': {
                    'host_pattern': 'TESTNODE-[0-5]'
                }
            },
            'created': datetime_to_str(datetime_now()),
        }, sort_keys=True))

        cephadm_module.spec_store.load()

        cephadm_module.migration_current = 9
        cephadm_module.migration.migrate()
        assert cephadm_module.migration_current == LAST_MIGRATION

        assert cephadm_module.spec_store.all_specs['mon'].placement.host_pattern.pattern == 'myhost-[0-2]'
        assert cephadm_module.spec_store.all_specs['crash'].placement.host_pattern.pattern == 'testnode-[0-5]'

        raw_mon = json.loads(cephadm_module.get_store(SPEC_STORE_PREFIX + 'mon'))
        assert raw_mon['spec']['placement']['host_pattern'] == 'myhost-[0-2]'
        raw_crash = json.loads(cephadm_module.get_store(SPEC_STORE_PREFIX + 'crash'))
        assert raw_crash['spec']['placement']['host_pattern'] == 'testnode-[0-5]'


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_host_pattern_already_lowercase(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'host1'):
        cephadm_module.set_store(SPEC_STORE_PREFIX + 'mon', json.dumps({
            'spec': {
                'service_type': 'mon',
                'placement': {
                    'host_pattern': 'myhost-[0-2]'
                }
            },
            'created': datetime_to_str(datetime_now()),
        }, sort_keys=True))

        cephadm_module.spec_store.load()

        cephadm_module.migration_current = 9
        cephadm_module.migration.migrate()
        assert cephadm_module.migration_current == LAST_MIGRATION

        assert cephadm_module.spec_store.all_specs['mon'].placement.host_pattern.pattern == 'myhost-[0-2]'

        raw = json.loads(cephadm_module.get_store(SPEC_STORE_PREFIX + 'mon'))
        assert raw['spec']['placement']['host_pattern'] == 'myhost-[0-2]'


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_host_pattern_wildcard(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'host1'):
        cephadm_module.set_store(SPEC_STORE_PREFIX + 'mon', json.dumps({
            'spec': {
                'service_type': 'mon',
                'placement': {
                    'host_pattern': '*'
                }
            },
            'created': datetime_to_str(datetime_now()),
        }, sort_keys=True))

        cephadm_module.spec_store.load()

        cephadm_module.migration_current = 9
        cephadm_module.migration.migrate()
        assert cephadm_module.migration_current == LAST_MIGRATION

        assert cephadm_module.spec_store.all_specs['mon'].placement.host_pattern.pattern == '*'

        raw = json.loads(cephadm_module.get_store(SPEC_STORE_PREFIX + 'mon'))
        assert raw['spec']['placement']['host_pattern'] == '*'


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_host_pattern_idempotent(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'host1'):
        cephadm_module.set_store(SPEC_STORE_PREFIX + 'mon', json.dumps({
            'spec': {
                'service_type': 'mon',
                'placement': {
                    'host_pattern': 'MYHOST-[0-2]'
                }
            },
            'created': datetime_to_str(datetime_now()),
        }, sort_keys=True))

        cephadm_module.spec_store.load()

        cephadm_module.migration_current = 9
        cephadm_module.migration.migrate()
        assert cephadm_module.migration_current == LAST_MIGRATION

        raw_after_first = cephadm_module.get_store(SPEC_STORE_PREFIX + 'mon')

        cephadm_module.migration_current = 9
        cephadm_module.migration.migrate()
        assert cephadm_module.migration_current == LAST_MIGRATION

        raw_after_second = cephadm_module.get_store(SPEC_STORE_PREFIX + 'mon')
        assert raw_after_first == raw_after_second

        assert cephadm_module.spec_store.all_specs['mon'].placement.host_pattern.pattern == 'myhost-[0-2]'


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_host_pattern_regex_unchanged(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'host1'):
        cephadm_module.set_store(SPEC_STORE_PREFIX + 'mon', json.dumps({
            'spec': {
                'service_type': 'mon',
                'placement': {
                    'host_pattern': {
                        'pattern': 'NODE[0-9]',
                        'pattern_type': 'regex'
                    }
                }
            },
            'created': datetime_to_str(datetime_now()),
        }, sort_keys=True))

        cephadm_module.spec_store.load()

        cephadm_module.migration_current = 9
        cephadm_module.migration.migrate()
        assert cephadm_module.migration_current == LAST_MIGRATION

        assert cephadm_module.spec_store.all_specs['mon'].placement.host_pattern.pattern == 'NODE[0-9]'

        raw = json.loads(cephadm_module.get_store(SPEC_STORE_PREFIX + 'mon'))
        assert raw['spec']['placement']['host_pattern']['pattern'] == 'NODE[0-9]'
        assert raw['spec']['placement']['host_pattern']['pattern_type'] == 'regex'


OLD_JAEGER_TYPES = ('jaeger-collector', 'jaeger-query', 'jaeger-agent')


def _store_old_jaeger_specs(cephadm_module, types=OLD_JAEGER_TYPES, **kwargs):
    """Store v1 jaeger specs as the old daemon types serialised them."""
    for stype in types:
        spec = TracingSpec(service_type='elasticsearch', **kwargs).to_json()
        spec['service_type'] = spec['service_name'] = stype
        cephadm_module.set_store(SPEC_STORE_PREFIX + stype, json.dumps({
            'spec': spec,
            'created': datetime_to_str(datetime_now()),
        }, sort_keys=True))
    cephadm_module.spec_store.load()


def _migrate_jaeger(cephadm_module):
    cephadm_module.migration_current = 11
    cephadm_module.migration.migrate()


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_jaeger_external_elasticsearch(cephadm_module: CephadmOrchestrator):
    """Settings needed for an external Elasticsearch backend are preserved."""
    with with_host(cephadm_module, 'host1'):
        _store_old_jaeger_specs(
            cephadm_module,
            es_nodes='10.0.0.5:9200,10.0.0.6:9200',
            placement=PlacementSpec(hosts=['host1']),
            networks=['10.0.0.0/24'],
            unmanaged=True,
        )
        _migrate_jaeger(cephadm_module)
        assert cephadm_module.migration_current == LAST_MIGRATION

        spec = cephadm_module.spec_store.all_specs['jaeger']
        assert spec.es_nodes == '10.0.0.5:9200,10.0.0.6:9200'
        assert spec.networks == ['10.0.0.0/24']
        assert spec.unmanaged is True
        assert spec.placement.hosts[0].hostname == 'host1'
        assert cephadm_module.get_store(SPEC_STORE_PREFIX + 'jaeger-collector') is None


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_jaeger_managed_elasticsearch(cephadm_module: CephadmOrchestrator):
    """With a cephadm-managed elasticsearch service no es_nodes is needed."""
    with with_host(cephadm_module, 'host1'):
        cephadm_module.spec_store._specs['elasticsearch'] = TracingSpec(service_type='elasticsearch')
        _store_old_jaeger_specs(cephadm_module)
        _migrate_jaeger(cephadm_module)
        assert cephadm_module.migration_current == LAST_MIGRATION
        assert 'jaeger' in cephadm_module.spec_store.all_specs


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_jaeger_drops_without_query(cephadm_module: CephadmOrchestrator):
    """A v1 spec that stored without_query still migrates to the v2 spec."""
    with with_host(cephadm_module, 'host1'):
        _store_old_jaeger_specs(cephadm_module, es_nodes='10.0.0.5:9200')
        for stype in ('jaeger-collector', 'jaeger-query', 'jaeger-agent'):
            key = SPEC_STORE_PREFIX + stype
            raw = json.loads(cephadm_module.get_store(key))
            raw['spec']['spec']['without_query'] = True
            cephadm_module.set_store(key, json.dumps(raw))
        _migrate_jaeger(cephadm_module)
        assert cephadm_module.migration_current == LAST_MIGRATION
        spec = cephadm_module.spec_store.all_specs['jaeger']
        assert spec.es_nodes == '10.0.0.5:9200'
        assert not hasattr(spec, 'without_query')


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_jaeger_no_backend_is_deferred(cephadm_module: CephadmOrchestrator):
    """An invalid migrated spec defers the migration and keeps the old specs."""
    with with_host(cephadm_module, 'host1'):
        _store_old_jaeger_specs(cephadm_module)
        _migrate_jaeger(cephadm_module)
        assert cephadm_module.migration_current == 11
        assert 'jaeger' not in cephadm_module.spec_store.all_specs
        assert cephadm_module.get_store(SPEC_STORE_PREFIX + 'jaeger-collector') is not None


def _store_old_jaeger_daemons(cephadm_module, host):
    """Add v1 jaeger daemons (plus an unrelated crash daemon) to the raw host cache."""
    key = HOST_CACHE_PREFIX + host
    raw = json.loads(cephadm_module.get_store(key) or '{}')
    daemons = raw.setdefault('daemons', {})
    deps = raw.setdefault('daemon_config_deps', {})
    for dtype in OLD_JAEGER_TYPES + ('crash',):
        dd = DaemonDescription(daemon_type=dtype, daemon_id=host, hostname=host)
        daemons[dd.name()] = dd.to_json()
        deps[dd.name()] = {'deps': [], 'last_config': datetime_to_str(datetime_now())}
    cephadm_module.set_store(key, json.dumps(raw))


def _legacy_ls(host):
    """`cephadm ls` output of a host running the v1 daemons and some bystanders."""
    ls = [{'name': f'{t}.{host}', 'fsid': 'fsid', 'systemd_unit': f'ceph-fsid@{t}.{host}.service'}
          for t in OLD_JAEGER_TYPES[:2]]
    # no systemd_unit reported: the migration has to derive it
    ls.append({'name': f'jaeger-agent.{host}', 'fsid': 'fsid'})
    ls.append({'name': f'crash.{host}', 'fsid': 'fsid', 'systemd_unit': f'ceph-fsid@crash.{host}.service'})
    # same daemon type but belonging to another cluster
    ls.append({'name': f'jaeger-query.{host}', 'fsid': 'other',
               'systemd_unit': f'ceph-other@jaeger-query.{host}.service'})
    return ls


def _legacy_units(host):
    return {f'ceph-fsid@{t}.{host}.service' for t in OLD_JAEGER_TYPES}


@contextmanager
def _legacy_hosts(ls=None, unreachable=(), fail=None):
    """
    Mock `cephadm ls` and the ssh `systemctl` calls the migration makes.

    fail maps (host, action) to a non-zero exit code or an exception to raise.
    """
    ls = ls or {}
    fail = fail or {}
    rec = SimpleNamespace(ls_calls=[], cmds=[])

    async def fake_ls(self, host, entity, command, args, **kwargs):
        rec.ls_calls.append(host)
        if host in unreachable:
            raise OrchestratorError(f'host {host} `cephadm ls` failed: unreachable')
        return ls.get(host, [])

    def fake_execute(self, host, cmd, *args, **kwargs):
        action, unit = cmd.args
        rec.cmds.append((host, action, unit))
        f = fail.get((host, action), 0)
        if isinstance(f, Exception):
            raise f
        return '', ('boom' if f else ''), f

    with mock.patch('cephadm.serve.CephadmServe._run_cephadm_json', fake_ls), \
            mock.patch('cephadm.ssh.SSHManager.execute_command', fake_execute):
        yield rec


def _legacy_kv_state(cephadm_module):
    """Raw KV entries that hold the v1 jaeger configuration."""
    state = {k: v for k, v in cephadm_module.get_store_prefix(SPEC_STORE_PREFIX).items()
             if k[len(SPEC_STORE_PREFIX):] in OLD_JAEGER_TYPES}
    state.update(cephadm_module.get_store_prefix(HOST_CACHE_PREFIX))
    return state


def _assert_migrated(cephadm_module):
    # The v1 daemons are not purged from the host cache here: the regular
    # host refresh drops them (unknown daemon type) once `cephadm ls` is run.
    assert cephadm_module.migration_current == LAST_MIGRATION
    assert 'CEPHADM_MIGRATION_FAILURE' not in cephadm_module.health_checks
    for t in OLD_JAEGER_TYPES:
        assert cephadm_module.get_store(SPEC_STORE_PREFIX + t) is None
        assert t not in cephadm_module.spec_store.all_specs


@pytest.mark.parametrize('with_legacy', [False, True])
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_jaeger_nothing_to_migrate(with_legacy, cephadm_module: CephadmOrchestrator):
    """No v1 jaeger anywhere (with or without an existing v2 jaeger): no-op."""
    with with_host(cephadm_module, 'host1'):
        if with_legacy:
            cephadm_module.spec_store._specs['jaeger'] = TracingSpec(
                service_type='jaeger', es_nodes='10.0.0.5:9200')
        before = {**cephadm_module.get_store_prefix(SPEC_STORE_PREFIX),
                  **cephadm_module.get_store_prefix(HOST_CACHE_PREFIX)}
        with _legacy_hosts() as rec, \
                mock.patch('cephadm.module.CephadmOrchestrator._apply') as apply:
            _migrate_jaeger(cephadm_module)
        assert cephadm_module.migration_current == LAST_MIGRATION
        assert not apply.called
        assert rec.ls_calls == [] and rec.cmds == []
        assert before == {**cephadm_module.get_store_prefix(SPEC_STORE_PREFIX),
                          **cephadm_module.get_store_prefix(HOST_CACHE_PREFIX)}
        assert ('jaeger' in cephadm_module.spec_store.all_specs) == with_legacy
        assert 'CEPHADM_MIGRATION_FAILURE' not in cephadm_module.health_checks


@pytest.mark.parametrize('host', ['host1', 'host1.example.com'])
@pytest.mark.parametrize('managed_es, spec_kwargs', [
    # external Elasticsearch: every setting must survive
    (False, lambda h: dict(es_nodes='10.0.0.5:9200,10.0.0.6:9200',
                           placement=PlacementSpec(hosts=[h]),
                           networks=['10.0.0.0/24'], unmanaged=True,
                           config={'foo': 'bar'})),
    (False, lambda h: dict(es_nodes='10.0.0.5:9200', placement=PlacementSpec(count=1))),
    # cephadm-managed Elasticsearch: no es_nodes
    (True, lambda h: dict(placement=PlacementSpec(host_pattern='host*'))),
], ids=['external-es-hosts', 'external-es-count', 'managed-es-pattern'])
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_jaeger_success(host, managed_es, spec_kwargs, cephadm_module: CephadmOrchestrator):
    """
    The three v1 services become one v2 'jaeger' service with the same placement
    and settings; the v1 daemons are stopped/disabled via systemctl on their
    host (short name or FQDN) and every trace of them is purged.
    """
    kwargs = spec_kwargs(host)
    with with_host(cephadm_module, host):
        if managed_es:
            cephadm_module.spec_store._specs['elasticsearch'] = TracingSpec(service_type='elasticsearch')
        _store_old_jaeger_specs(cephadm_module, **kwargs)
        _store_old_jaeger_daemons(cephadm_module, host)

        with _legacy_hosts(ls={host: _legacy_ls(host)}) as rec:
            _migrate_jaeger(cephadm_module)

        _assert_migrated(cephadm_module)
        expected = TracingSpec(service_type='jaeger', **kwargs).to_json()
        assert cephadm_module.spec_store.all_specs['jaeger'].to_json() == expected
        assert json.loads(cephadm_module.get_store(SPEC_STORE_PREFIX + 'jaeger'))['spec'] == expected

        # only the cluster's v1 jaeger units were touched, each stopped and disabled
        assert rec.ls_calls == [host]
        assert sorted(rec.cmds) == sorted(
            (host, action, unit)
            for unit in _legacy_units(host) for action in ('stop', 'disable'))


@pytest.mark.parametrize('present', [('jaeger-query',), ('jaeger-agent',)])
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_jaeger_partial_legacy_specs(present, cephadm_module: CephadmOrchestrator):
    """Settings are taken from whichever v1 spec is left when the collector one is gone."""
    with with_host(cephadm_module, 'host1'):
        _store_old_jaeger_specs(cephadm_module, types=present, es_nodes='10.0.0.5:9200',
                                placement=PlacementSpec(hosts=['host1']), networks=['10.0.0.0/24'])
        with _legacy_hosts():
            _migrate_jaeger(cephadm_module)
        assert cephadm_module.migration_current == LAST_MIGRATION
        spec = cephadm_module.spec_store.all_specs['jaeger']
        assert spec.es_nodes == '10.0.0.5:9200'
        assert spec.networks == ['10.0.0.0/24']
        assert spec.placement.hosts[0].hostname == 'host1'
        assert cephadm_module.get_store(SPEC_STORE_PREFIX + present[0]) is None


@pytest.mark.parametrize('legacy_on_down_host', [False, True])
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_jaeger_unavailable_host(legacy_on_down_host, cephadm_module: CephadmOrchestrator):
    """
    Every inventory host is checked with `cephadm ls`, since the host cache may
    already have lost the v1 daemons.  A host that is down only blocks the
    migration if the cache says it carries v1 daemons: those cannot be stopped,
    so everything is kept and the migration retried.
    """
    with with_host(cephadm_module, 'host1'), with_host(cephadm_module, 'host2'):
        _store_old_jaeger_specs(cephadm_module, es_nodes='10.0.0.5:9200')
        _store_old_jaeger_daemons(cephadm_module, 'host1')
        if legacy_on_down_host:
            _store_old_jaeger_daemons(cephadm_module, 'host2')
        legacy_before = _legacy_kv_state(cephadm_module)
        ls = {'host1': _legacy_ls('host1'), 'host2': _legacy_ls('host2')}

        with _legacy_hosts(ls=ls, unreachable=['host2']) as rec:
            _migrate_jaeger(cephadm_module)

        if not legacy_on_down_host:
            # contacted (the cache is not trusted) but only logged
            assert sorted(rec.ls_calls) == ['host1', 'host2']
            _assert_migrated(cephadm_module)
            return

        assert sorted(rec.ls_calls) == ['host1', 'host2']
        assert cephadm_module.migration_current == 11
        health = cephadm_module.health_checks['CEPHADM_MIGRATION_FAILURE']
        assert health['detail'] == ['host2']
        assert 'host2' in health['summary']
        # v1 state is untouched so that the migration can be retried
        assert _legacy_kv_state(cephadm_module) == legacy_before

        # host2 comes back: the retry completes and clears the warning
        with _legacy_hosts(ls=ls):
            _migrate_jaeger(cephadm_module)
        _assert_migrated(cephadm_module)


@pytest.mark.parametrize('fail', [
    {('host2', 'stop'): 5},
    {('host2', 'stop'): OrchestratorError('ssh connection lost')},
], ids=['stop-exit-code', 'stop-raises'])
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_jaeger_stop_failure_then_retry(fail, cephadm_module: CephadmOrchestrator):
    """
    If a daemon cannot be stopped nothing is purged and the migration stays at
    11. A retry (stopping an already stopped daemon again) then completes.
    """
    with with_host(cephadm_module, 'host1'), with_host(cephadm_module, 'host2'):
        _store_old_jaeger_specs(cephadm_module, es_nodes='10.0.0.5:9200')
        for h in ('host1', 'host2'):
            _store_old_jaeger_daemons(cephadm_module, h)
        legacy_before = _legacy_kv_state(cephadm_module)
        ls = {h: _legacy_ls(h) for h in ('host1', 'host2')}

        with _legacy_hosts(ls=ls, fail=fail):
            _migrate_jaeger(cephadm_module)

        assert cephadm_module.migration_current == 11
        health = cephadm_module.health_checks['CEPHADM_MIGRATION_FAILURE']
        assert health['detail'] == ['host2']
        assert _legacy_kv_state(cephadm_module) == legacy_before

        with _legacy_hosts(ls=ls) as rec:
            _migrate_jaeger(cephadm_module)
        _assert_migrated(cephadm_module)
        assert {h for h, _, _ in rec.cmds} == {'host1', 'host2'}


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_jaeger_apply_failure_keeps_original_config(
        monkeypatch, cephadm_module: CephadmOrchestrator):
    """
    Applying the migrated spec fails (no Elasticsearch backend, so the real
    validation rejects it): the v1 specs and daemons must stay recoverable and
    nothing may be stopped.

    handle_orch_error re-raises under UNITTEST, which would hide a migration
    that goes through the decorated orchestrator API.  Production returns an
    OrchResult carrying the exception instead, so run without UNITTEST.
    """
    monkeypatch.delenv('UNITTEST')

    with with_host(cephadm_module, 'host1'):
        _store_old_jaeger_specs(cephadm_module)
        _store_old_jaeger_daemons(cephadm_module, 'host1')
        legacy_before = _legacy_kv_state(cephadm_module)
        ls = {'host1': _legacy_ls('host1')}

        with _legacy_hosts(ls=ls) as rec:
            # the decorated API returns the error instead of raising it
            res = cephadm_module.apply_mon(TracingSpec(service_type='jaeger'))
            assert res.serialized_exception is not None
            assert 'Elasticsearch' in res.exception_str

            _migrate_jaeger(cephadm_module)

        assert cephadm_module.migration_current == 11
        assert 'jaeger' not in cephadm_module.spec_store.all_specs
        assert cephadm_module.get_store(SPEC_STORE_PREFIX + 'jaeger') is None
        assert rec.ls_calls == [] and rec.cmds == []
        assert _legacy_kv_state(cephadm_module) == legacy_before
        health = cephadm_module.health_checks['CEPHADM_MIGRATION_FAILURE']
        assert 'unable to apply migrated jaeger spec' in health['summary']
        assert health['count'] == 1

        # fix the cause and retry: the original configuration is migrated
        cephadm_module.spec_store._specs['elasticsearch'] = TracingSpec(
            service_type='elasticsearch')
        with _legacy_hosts(ls=ls):
            _migrate_jaeger(cephadm_module)
        _assert_migrated(cephadm_module)
        assert 'jaeger' in cephadm_module.spec_store.all_specs


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_jaeger_idempotent(cephadm_module: CephadmOrchestrator):
    """Running the migration again after it succeeded changes and touches nothing."""
    with with_host(cephadm_module, 'host1'):
        _store_old_jaeger_specs(cephadm_module, es_nodes='10.0.0.5:9200',
                                placement=PlacementSpec(hosts=['host1']))
        _store_old_jaeger_daemons(cephadm_module, 'host1')
        ls = {'host1': _legacy_ls('host1')}
        with _legacy_hosts(ls=ls):
            _migrate_jaeger(cephadm_module)
        _assert_migrated(cephadm_module)

        kv = {**cephadm_module.get_store_prefix(SPEC_STORE_PREFIX),
              **cephadm_module.get_store_prefix(HOST_CACHE_PREFIX)}
        with _legacy_hosts(ls=ls) as rec, \
                mock.patch('cephadm.module.CephadmOrchestrator._apply') as apply:
            assert cephadm_module.migration.migrate_11_12() is True
            _migrate_jaeger(cephadm_module)
        assert not apply.called
        assert rec.ls_calls == [] and rec.cmds == []
        assert kv == {**cephadm_module.get_store_prefix(SPEC_STORE_PREFIX),
                      **cephadm_module.get_store_prefix(HOST_CACHE_PREFIX)}
        _assert_migrated(cephadm_module)


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_jaeger_stops_daemons_missing_from_host_cache(cephadm_module: CephadmOrchestrator):
    """
    A host refresh before the migration drops the v1 daemons from the host
    cache, but they are still running and hold the ports the v2 daemon needs.
    They must still be found with `cephadm ls` and stopped.
    """
    with with_host(cephadm_module, 'host1'):
        _store_old_jaeger_specs(cephadm_module, es_nodes='10.0.0.5:9200')
        # no _store_old_jaeger_daemons(): the cache has no v1 daemons
        with _legacy_hosts(ls={'host1': _legacy_ls('host1')}) as rec:
            _migrate_jaeger(cephadm_module)
        _assert_migrated(cephadm_module)
        assert rec.ls_calls == ['host1']
        assert sorted(rec.cmds) == sorted(
            ('host1', action, unit)
            for unit in _legacy_units('host1') for action in ('stop', 'disable'))
