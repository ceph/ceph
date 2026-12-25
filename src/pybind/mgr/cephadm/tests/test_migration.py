import json
from contextlib import contextmanager
from types import SimpleNamespace

import pytest
import rados

from ceph.deployment.hostspec import SpecValidationError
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
from cephadm.migrations import LAST_MIGRATION, Migrations
from cephadm.tests.fixtures import _run_cephadm, wait, with_host, receive_agent_metadata_all_hosts
from cephadm.serve import CephadmServe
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


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
def test_migrate_jaeger_ignores_unparseable_spec(cephadm_module: CephadmOrchestrator):
    """A spec store entry that is not valid JSON is skipped, not a failure."""
    with with_host(cephadm_module, 'host1'):
        cephadm_module.set_store(SPEC_STORE_PREFIX + 'broken', 'not json')
        _migrate_jaeger(cephadm_module)
        assert cephadm_module.migration_current == LAST_MIGRATION
        assert 'CEPHADM_MIGRATION_FAILURE' not in cephadm_module.health_checks


# The tests below use a plain MagicMock as the mgr instead of a full
# CephadmOrchestrator, so that every branch of Migrations can be reached
# without building up real inventory, cache and spec store state.

ALL_MIGRATION_STEPS = [f'migrate_{i}_{i + 1}' for i in range(LAST_MIGRATION)]


def _migrations(migration_current=LAST_MIGRATION) -> Migrations:
    mgr = mock.MagicMock()
    # Migrations.__init__ already runs the startup migrations, so create it
    # in the final state and only then move to the state a test wants.
    mgr.migration_current = LAST_MIGRATION
    mgr.get_store.return_value = None
    m = Migrations(mgr)
    mgr.reset_mock()
    mgr.migration_current = migration_current
    return m


def _daemon(daemon_type: str, daemon_id: str, hostname: str = 'host1') -> DaemonDescription:
    return DaemonDescription(daemon_type, daemon_id, hostname)


class TestMigrationState:

    @pytest.mark.parametrize('current, ongoing', [
        (0, True),
        (LAST_MIGRATION - 1, True),
        (LAST_MIGRATION, False),
    ])
    def test_is_migration_ongoing(self, current, ongoing):
        m = _migrations(current)
        assert m.is_migration_ongoing() is ongoing

    def test_is_migration_ongoing_resets_too_high_value(self):
        m = _migrations()
        m.mgr.migration_current = LAST_MIGRATION + 1
        # an impossible value is set back to 0, so migrations must run again
        assert m.is_migration_ongoing() is True
        assert m.mgr.migration_current == 0

    def test_verify_no_migration_raises_while_ongoing(self):
        m = _migrations(3)
        with pytest.raises(OrchestratorError, match='migration still ongoing'):
            m.verify_no_migration()

    def test_verify_no_migration_passes_when_done(self):
        m = _migrations()
        m.verify_no_migration()

    def test_set_updates_option_and_attribute(self):
        m = _migrations()
        m.set(5)
        m.mgr.set_module_option.assert_called_with('migration_current', 5)
        assert m.mgr.migration_current == 5

    def test_init_loads_queues_from_store(self):
        mgr = mock.MagicMock()
        mgr.migration_current = LAST_MIGRATION
        stores = {
            'nfs_migration_queue': json.dumps([['foo', 'pool', 'ns']]),
            'rgw_migration_queue': json.dumps([{'spec': {}}]),
        }
        mgr.get_store.side_effect = stores.get
        m = Migrations(mgr)
        assert m.nfs_migration_queue == [['foo', 'pool', 'ns']]
        assert m.rgw_migration_queue == [{'spec': {}}]


class TestMigrateChain:

    @staticmethod
    def _patch_steps(m: Migrations, result=True):
        patchers = {
            name: mock.patch.object(m, name, return_value=result)
            for name in ALL_MIGRATION_STEPS
        }
        return {name: p.start() for name, p in patchers.items()}, list(patchers.values())

    @pytest.mark.parametrize('start, startup, expected_final', [
        (0, False, LAST_MIGRATION),
        # on startup, only the steps that do not need a running cluster are run
        (0, True, 2),
        (3, True, 8),
        (9, True, 10),
        (8, False, LAST_MIGRATION),
        (LAST_MIGRATION, False, LAST_MIGRATION),
    ])
    def test_steps_run_in_order(self, start, startup, expected_final):
        m = _migrations(start)
        steps, patchers = self._patch_steps(m)
        try:
            m.migrate(startup)
        finally:
            for p in patchers:
                p.stop()

        assert m.mgr.migration_current == expected_final
        for i, name in enumerate(ALL_MIGRATION_STEPS):
            if start <= i < expected_final:
                steps[name].assert_called_once_with()
            else:
                steps[name].assert_not_called()

    @pytest.mark.parametrize('failing', range(LAST_MIGRATION))
    def test_failed_step_stops_the_chain(self, failing):
        m = _migrations(failing)
        steps, patchers = self._patch_steps(m, result=False)
        try:
            m.migrate()
        finally:
            for p in patchers:
                p.stop()

        assert m.mgr.migration_current == failing
        steps[ALL_MIGRATION_STEPS[failing]].assert_called_once_with()
        for i, name in enumerate(ALL_MIGRATION_STEPS):
            if i != failing:
                steps[name].assert_not_called()


class TestMigrate0To1:

    @staticmethod
    def _spec(service_type='mon', **placement) -> ServiceSpec:
        return ServiceSpec(service_type, placement=PlacementSpec(**placement))

    def test_nothing_interesting_is_shortcut(self):
        m = _migrations()
        unmanaged = ServiceSpec('mgr', unmanaged=True,
                                placement=PlacementSpec(count=1, label='foo'))
        no_placement = ServiceSpec('mon')
        no_placement.placement = None
        no_count = self._spec('node-exporter', label='foo')
        no_selector = self._spec('crash', count=2)
        m.mgr.spec_store.all_specs = {
            'mgr': unmanaged,
            'mon': no_placement,
            'node-exporter': no_count,
            'crash': no_selector,
        }

        assert m.migrate_0_1() is True
        m.mgr.cache.daemon_cache_filled.assert_not_called()
        m.mgr.spec_store.save.assert_not_called()

    def test_incomplete_daemon_cache_delays_migration(self):
        m = _migrations()
        m.mgr.spec_store.all_specs = {'mon': self._spec(count=1, label='foo')}
        m.mgr.cache.daemon_cache_filled.return_value = False

        assert m.migrate_0_1() is False
        m.mgr.spec_store.save.assert_not_called()

    @mock.patch('cephadm.migrations.HostAssignment')
    def test_scheduler_would_remove_daemons_converts_to_explicit(self, host_assignment):
        m = _migrations()
        spec = self._spec(
            count=1,
            hosts=[HostPlacementSpec('host1', '10.0.0.1', 'a')],
        )
        m.mgr.spec_store.all_specs = {'mon': spec}
        m.mgr.cache.daemon_cache_filled.return_value = True
        m.mgr.cache.get_daemons_by_service.return_value = [
            _daemon('mon', 'a', 'host1'),
            _daemon('mon', 'b', 'host2'),
        ]
        # the new scheduler would only keep one of the two existing daemons
        host_assignment.return_value.place.return_value = ([mock.MagicMock()], [], [])

        assert m.migrate_0_1() is True

        m.mgr.spec_store.save.assert_called_once()
        saved = m.mgr.spec_store.save.call_args.args[0]
        assert saved.placement.count == 1
        by_host = {h.hostname: h for h in saved.placement.hosts}
        assert set(by_host) == {'host1', 'host2'}
        # a host that was already in the placement keeps its network and name
        assert by_host['host1'].network == '10.0.0.1'
        assert by_host['host1'].name == 'a'
        assert by_host['host2'].network == ''
        assert by_host['host2'].name == ''

    @mock.patch('cephadm.migrations.HostAssignment')
    def test_scheduler_keeping_all_daemons_leaves_spec_alone(self, host_assignment):
        m = _migrations()
        m.mgr.spec_store.all_specs = {'mon': self._spec(count=2, label='foo')}
        m.mgr.cache.daemon_cache_filled.return_value = True
        m.mgr.cache.get_daemons_by_service.return_value = [_daemon('mon', 'a')]
        host_assignment.return_value.place.return_value = ([mock.MagicMock()], [], [])

        assert m.migrate_0_1() is True
        m.mgr.spec_store.save.assert_not_called()


class TestMigrate2To3:

    def test_empty_queue_does_nothing(self):
        m = _migrations()
        with mock.patch('nfs.cluster.create_ganesha_pool') as create_pool, \
                mock.patch.object(m, 'migrate_nfs_spec') as migrate_spec:
            assert m.migrate_2_3() is True
        create_pool.assert_not_called()
        migrate_spec.assert_not_called()

    def test_queue_is_migrated_and_cleared(self):
        m = _migrations()
        m.nfs_migration_queue = [
            ['foo', 'legacy-pool', 'foo'],
            ['bar', '.nfs', 'bar'],  # already in the new pool: nothing to do
        ]
        with mock.patch('nfs.cluster.create_ganesha_pool') as create_pool, \
                mock.patch.object(m, 'migrate_nfs_spec') as migrate_spec:
            assert m.migrate_2_3() is True

        create_pool.assert_called_once_with(m.mgr)
        migrate_spec.assert_called_once_with('foo', 'legacy-pool', 'foo')
        assert m.nfs_migration_queue == []


class TestMigrateNfsSpec:

    EXPORT = (
        'EXPORT {\n'
        '    export_id = 1;\n'
        '        user_id = "foo";\n'
        '        secret_access_key = "secret";\n'
        '        name = "RGW";\n'
        '}\n'
    )
    FILTERED_EXPORT = (
        'EXPORT {\n'
        '    export_id = 1;\n'
        '        name = "RGW";\n'
        '}\n'
    )

    @staticmethod
    def _obj(key: str, data: bytes = b''):
        o = mock.MagicMock()
        o.key = key
        o.read.return_value = data
        return o

    def _setup(self, objects=None):
        m = _migrations()
        self.ioctx = mock.MagicMock()
        self.ioctx.list_objects.return_value = iter(
            objects if objects is not None else
            [self._obj('export-1', self.EXPORT.encode()), self._obj('conf-foo', b'ignored')]
        )
        self.new_ioctx = mock.MagicMock()
        m.mgr.rados.open_ioctx.side_effect = lambda pool: (
            self.new_ioctx if pool == '.nfs' else self.ioctx)
        m.mgr.mon_command.return_value = (0, '', '')
        m.mgr.cache.get_daemons_by_service.return_value = [_daemon('nfs', 'foo.a')]
        return m

    def test_exports_are_imported_without_credentials(self):
        m = self._setup()
        m.migrate_nfs_spec('foo', 'legacy-pool', 'foo')

        # only export-* objects are read
        self.ioctx.set_namespace.assert_called_once_with('foo')
        m.mgr.mon_command.assert_called_once_with(
            {'prefix': 'nfs export apply', 'cluster_id': 'foo'},
            inbuf=self.FILTERED_EXPORT)
        # old daemons are removed so they get redeployed, spec saved again
        m.mgr.remove_daemons.assert_called_once_with(['nfs.foo.a'])
        m.mgr.spec_store.save.assert_called_once_with(m.mgr.spec_store['nfs.foo'].spec)
        # namespace equals service id: grace file is not copied
        self.ioctx.read.assert_not_called()

    def test_no_namespace(self):
        m = self._setup(objects=[])
        m.migrate_nfs_spec('foo', 'legacy-pool', None)
        self.ioctx.set_namespace.assert_not_called()
        m.mgr.mon_command.assert_not_called()

    def test_failed_export_import_only_warns(self):
        m = self._setup()
        m.mgr.mon_command.return_value = (-22, '', 'bad export')
        m.migrate_nfs_spec('foo', 'legacy-pool', 'foo')
        m.mgr.log.warning.assert_called_once()
        assert 'bad export' in m.mgr.log.warning.call_args.args[0]

    def test_grace_file_is_copied_to_new_pool(self):
        m = self._setup(objects=[])
        self.ioctx.read.return_value = b'grace-data'

        m.migrate_nfs_spec('foo', 'legacy-pool', 'legacy-ns')

        self.ioctx.read.assert_called_once_with('grace')
        self.new_ioctx.set_namespace.assert_called_once_with('foo')
        self.new_ioctx.write_full.assert_called_once_with('grace', b'grace-data')

    def test_missing_grace_file_is_skipped(self):
        m = self._setup(objects=[])
        self.ioctx.read.side_effect = rados.ObjectNotFound('no grace')

        m.migrate_nfs_spec('foo', 'legacy-pool', 'legacy-ns')

        self.new_ioctx.write_full.assert_not_called()
        # the rest of the migration still happens
        m.mgr.remove_daemons.assert_called_once_with(['nfs.foo.a'])

    def test_ganesha_prefix_is_renamed(self):
        m = self._setup(objects=[])
        m.mgr.spec_store.__contains__.side_effect = lambda n: n == 'nfs.ganesha-foo'
        stored = mock.MagicMock()
        m.mgr.spec_store.__getitem__.side_effect = lambda n: stored

        m.migrate_nfs_spec('ganesha-foo', 'legacy-pool', 'foo')

        m.mgr.spec_store.rm.assert_called_once_with('nfs.ganesha-foo')
        assert stored.spec.service_id == 'foo'
        m.mgr.spec_store.save.assert_called_once_with(stored.spec, True)
        m.mgr.cache.get_daemons_by_service.assert_called_once_with('nfs.ganesha-foo')
        m.mgr.remove_daemons.assert_called_once_with(['nfs.foo.a'])

    def test_ganesha_prefix_without_old_spec_is_treated_as_normal(self):
        m = self._setup(objects=[])
        m.mgr.spec_store.__contains__.return_value = False

        m.migrate_nfs_spec('ganesha-foo', 'legacy-pool', 'foo')

        m.mgr.spec_store.rm.assert_not_called()
        m.mgr.cache.get_daemons_by_service.assert_called_once_with('nfs.foo')
        m.mgr.spec_store.save.assert_called_once_with(m.mgr.spec_store['nfs.foo'].spec)


class TestMigrate3To4:

    def test_client_admin_keyring_already_present(self):
        m = _migrations()
        m.mgr.keys.keys = {'client.admin': mock.MagicMock()}
        assert m.migrate_3_4() is True
        m.mgr._client_keyring_set.assert_not_called()

    def test_client_admin_keyring_is_added(self):
        m = _migrations()
        m.mgr.keys.keys = {}
        assert m.migrate_3_4() is True
        m.mgr._client_keyring_set.assert_called_once_with(
            entity='client.admin', placement='label:_admin')


class TestMigrate4To5:

    @staticmethod
    def _options(m: Migrations, **opts):
        m.mgr.get_module_option.side_effect = lambda name: opts.get(name)

    def test_credentials_are_moved_to_store(self):
        m = _migrations()
        self._options(m, registry_url='quay.io', registry_username='u',
                      registry_password='p')

        assert m.migrate_4_5() is True

        m.mgr.set_store.assert_called_once_with(
            'registry_credentials',
            json.dumps({'url': 'quay.io', 'username': 'u', 'password': 'p'}))
        assert m.mgr.set_module_option.call_args_list == [
            mock.call('registry_url', None),
            mock.call('registry_username', None),
            mock.call('registry_password', None),
        ]
        assert m.mgr.check_mon_command.call_args_list == [
            mock.call({'prefix': 'config rm', 'who': 'mgr',
                       'key': f'mgr/cephadm/registry_{k}'})
            for k in ('url', 'username', 'password')
        ]

    @pytest.mark.parametrize('missing', ['registry_url', 'registry_username',
                                         'registry_password'])
    def test_incomplete_credentials_are_left_alone(self, missing):
        m = _migrations()
        opts = {'registry_url': 'quay.io', 'registry_username': 'u',
                'registry_password': 'p'}
        del opts[missing]
        self._options(m, **opts)

        assert m.migrate_4_5() is True

        m.mgr.set_store.assert_not_called()
        m.mgr.set_module_option.assert_not_called()
        m.mgr.check_mon_command.assert_not_called()


class TestRgwSpecMigration:

    @staticmethod
    def _rgw_dict(frontend_type):
        return {
            'service_type': 'rgw',
            'service_id': 'foo',
            'placement': {'count': 1},
            'spec': {'rgw_frontend_type': frontend_type},
        }

    @pytest.mark.parametrize('spec, needed', [
        ({'service_type': 'rgw'}, False),  # no "spec" section
        ({'spec': {}}, False),
        ({'spec': {'rgw_frontend_type': None}}, False),
        ({'spec': {'rgw_frontend_type': 'beast'}}, False),
        ({'spec': {'rgw_frontend_type': ' civetweb '}}, False),
        ({'spec': {'rgw_frontend_type': 'beast port=80'}}, True),
        ({'spec': {'rgw_frontend_type': 'something else'}}, True),
    ])
    def test_rgw_spec_needs_migration(self, spec, needed):
        m = _migrations()
        assert m.rgw_spec_needs_migration(spec) is needed

    def test_migrate_beast_with_extra_args(self):
        m = _migrations()
        new = m.migrate_rgw_spec(self._rgw_dict('beast  port=80   tcp_nodelay=1'))
        assert new.rgw_frontend_type == 'beast'
        assert new.rgw_frontend_extra_args == ['port=80', 'tcp_nodelay=1']

    def test_migrate_civetweb_with_extra_args(self):
        m = _migrations()
        new = m.migrate_rgw_spec(self._rgw_dict('civetweb port=80'))
        assert new.rgw_frontend_type == 'civetweb'
        assert new.rgw_frontend_extra_args == ['port=80']

    def test_migrate_unknown_frontend_type_logs_error(self):
        m = _migrations()
        # the spec is not rewritten, so building the RGWSpec is rejected
        with pytest.raises(SpecValidationError):
            m.migrate_rgw_spec(self._rgw_dict('foo port=80'))
        m.mgr.log.error.assert_called_once()

    def test_migrate_5_6_only_saves_specs_that_need_it(self):
        m = _migrations()
        m.rgw_migration_queue = [
            {'spec': self._rgw_dict('beast')},
            {'spec': self._rgw_dict('beast port=80')},
        ]

        assert m.migrate_5_6() is True

        m.mgr.spec_store.save.assert_called_once()
        saved = m.mgr.spec_store.save.call_args.args[0]
        assert saved.rgw_frontend_type == 'beast'
        assert saved.rgw_frontend_extra_args == ['port=80']
        assert m.rgw_migration_queue == []


class TestMigrate7To8:

    @staticmethod
    def _setup(promtail_spec=None, digests=((), ())):
        m = _migrations()
        target, active = digests
        m.mgr.upgrade.upgrade_state.target_digests = list(target)
        m.mgr.get_active_mgr_digests.return_value = list(active)
        m.mgr.spec_store.active_specs = {'promtail': promtail_spec} if promtail_spec else {}
        return m

    def test_mgr_still_upgrading_delays_migration(self):
        m = self._setup(promtail_spec=mock.MagicMock(),
                        digests=(['sha-new'], ['sha-old']))
        assert m.migrate_7_8() is False
        m.mgr.apply_alloy.assert_not_called()
        m.mgr.remove_daemons.assert_not_called()

    def test_upgraded_mgr_allows_migration(self):
        m = self._setup(digests=(['sha-new'], ['sha-new']))
        # no promtail: nothing to do, but not blocked by the digest check
        assert m.migrate_7_8() is True

    def test_no_promtail_service(self):
        m = self._setup()
        assert m.migrate_7_8() is True
        m.mgr.apply_alloy.assert_not_called()
        m.mgr.remove_service.assert_not_called()

    def test_promtail_is_replaced_by_alloy(self):
        placement = PlacementSpec(host_pattern='*')
        promtail = mock.MagicMock(unmanaged=False, placement=placement)
        m = self._setup(promtail_spec=promtail)
        m.mgr.cache.get_daemons.side_effect = [
            [_daemon('promtail', 'host1'), _daemon('crash', 'host1')],
            [_daemon('crash', 'host1')],
        ]

        assert m.migrate_7_8() is True

        m.mgr.spec_store.set_unmanaged.assert_called_once_with('promtail', True)
        m.mgr.remove_daemons.assert_called_once_with(['promtail.host1'])
        m.mgr.apply_alloy.assert_called_once()
        alloy = m.mgr.apply_alloy.call_args.args[0]
        assert alloy.service_type == 'alloy'
        assert alloy.placement is placement
        m.mgr.remove_service.assert_called_once_with('promtail')

    def test_already_unmanaged_promtail_without_daemons(self):
        promtail = mock.MagicMock(unmanaged=True, placement=PlacementSpec(count=1))
        m = self._setup(promtail_spec=promtail)
        m.mgr.cache.get_daemons.return_value = []

        assert m.migrate_7_8() is True

        m.mgr.spec_store.set_unmanaged.assert_not_called()
        m.mgr.remove_daemons.assert_not_called()
        m.mgr.apply_alloy.assert_called_once()
        m.mgr.remove_service.assert_called_once_with('promtail')

    def test_promtail_daemons_still_present_delays_alloy(self):
        promtail = mock.MagicMock(unmanaged=True, placement=PlacementSpec(count=1))
        m = self._setup(promtail_spec=promtail)
        m.mgr.cache.get_daemons.return_value = [_daemon('promtail', 'host1')]

        assert m.migrate_7_8() is False

        m.mgr.remove_daemons.assert_called_once_with(['promtail.host1'])
        m.mgr.apply_alloy.assert_not_called()
        m.mgr.remove_service.assert_not_called()

    def test_error_is_caught(self):
        promtail = mock.MagicMock(unmanaged=True, placement=PlacementSpec(count=1))
        m = self._setup(promtail_spec=promtail)
        m.mgr.cache.get_daemons.return_value = []
        m.mgr.apply_alloy.side_effect = RuntimeError('boom')

        assert m.migrate_7_8() is False
        m.mgr.remove_service.assert_not_called()


class TestMigrate8To9:

    @staticmethod
    def _setup(grace_out='', specs=None):
        m = _migrations()
        m.mgr.spec_store.get_specs_by_type.return_value = (
            specs if specs is not None else {'nfs.foo': mock.MagicMock()})
        nfs_service = mock.MagicMock()
        if isinstance(grace_out, Exception):
            nfs_service.run_grace_tool.side_effect = grace_out
        else:
            nfs_service.run_grace_tool.return_value = grace_out
        return m, nfs_service

    def test_old_node_ids_are_recorded(self):
        m, nfs_service = self._setup(grace_out='cur=1 rec=0\nnfs.foo.0\n')
        with mock.patch('cephadm.migrations.service_registry') as registry:
            registry.get_service.return_value = nfs_service
            assert m.migrate_8_9() is True

        m.mgr.set_store.assert_called_once_with('nfs_services_with_old_nodeid', 'nfs.foo')
        m.mgr.remove_health_warning.assert_called_once_with('CEPHADM_MIGRATION_FAILURE')

    def test_new_node_ids_are_not_recorded(self):
        m, nfs_service = self._setup(grace_out='cur=1 rec=0\n')
        with mock.patch('cephadm.migrations.service_registry') as registry:
            registry.get_service.return_value = nfs_service
            assert m.migrate_8_9() is True

        m.mgr.set_store.assert_not_called()
        m.mgr.remove_health_warning.assert_called_once_with('CEPHADM_MIGRATION_FAILURE')

    def test_no_nfs_services(self):
        m, nfs_service = self._setup(specs={})
        with mock.patch('cephadm.migrations.service_registry') as registry:
            registry.get_service.return_value = nfs_service
            assert m.migrate_8_9() is True

        nfs_service.run_grace_tool.assert_not_called()
        m.mgr.set_store.assert_not_called()

    def test_grace_tool_failure_sets_health_warning(self):
        m, nfs_service = self._setup(grace_out=RuntimeError('grace failed'))
        with mock.patch('cephadm.migrations.service_registry') as registry:
            registry.get_service.return_value = nfs_service
            assert m.migrate_8_9() is False

        m.mgr.set_health_warning.assert_called_once_with(
            'CEPHADM_MIGRATION_FAILURE',
            'Cephadm migration failed: grace failed',
            1, ['grace failed'])
        m.mgr.set_store.assert_not_called()
        m.mgr.remove_health_warning.assert_not_called()


class TestMigrate9To10:

    @staticmethod
    def _setup(stored, pattern='X'):
        m = _migrations()
        spec = mock.MagicMock()
        spec.placement.host_pattern.pattern = pattern
        spec.service_name.return_value = 'mon'
        m.mgr.spec_store.all_specs = {'mon': spec}
        m.mgr.get_store.return_value = (
            json.dumps(stored) if stored is not None else None)
        return m

    def test_spec_without_host_pattern_is_skipped(self):
        m = _migrations()
        spec = mock.MagicMock()
        spec.placement.host_pattern = None
        empty = mock.MagicMock()
        empty.placement.host_pattern.pattern = ''
        m.mgr.spec_store.all_specs = {'a': spec, 'b': empty}

        assert m.migrate_9_10() is True
        m.mgr.get_store.assert_not_called()
        m.mgr.set_store.assert_not_called()

    def test_nothing_stored_is_skipped(self):
        m = self._setup(None)
        assert m.migrate_9_10() is True
        m.mgr.set_store.assert_not_called()

    def test_stored_spec_without_host_pattern_is_skipped(self):
        m = self._setup({'spec': {'placement': {'count': 1}}})
        assert m.migrate_9_10() is True
        m.mgr.set_store.assert_not_called()

    def test_stored_pattern_of_unexpected_type_is_skipped(self):
        m = self._setup({'spec': {'placement': {'host_pattern': 5}}})
        assert m.migrate_9_10() is True
        m.mgr.set_store.assert_not_called()

    def test_string_pattern_is_lowercased(self):
        m = self._setup({'spec': {'placement': {'host_pattern': 'MYHOST-*'}}})
        assert m.migrate_9_10() is True
        m.mgr.set_store.assert_called_once_with(
            SPEC_STORE_PREFIX + 'mon',
            json.dumps({'spec': {'placement': {'host_pattern': 'myhost-*'}}},
                       sort_keys=True))

    def test_dict_pattern_is_lowercased(self):
        stored = {'spec': {'placement': {'host_pattern': {
            'pattern': 'MYHOST-*', 'pattern_type': 'fnmatch'}}}}
        m = self._setup(stored)
        assert m.migrate_9_10() is True

        key, value = m.mgr.set_store.call_args.args
        assert key == SPEC_STORE_PREFIX + 'mon'
        assert json.loads(value)['spec']['placement']['host_pattern'] == {
            'pattern': 'myhost-*', 'pattern_type': 'fnmatch'}

    def test_dict_pattern_already_lowercase_is_untouched(self):
        stored = {'spec': {'placement': {'host_pattern': {
            'pattern': 'myhost-*', 'pattern_type': 'fnmatch'}}}}
        m = self._setup(stored)
        assert m.migrate_9_10() is True
        m.mgr.set_store.assert_not_called()


class TestMigrate10To11:

    @staticmethod
    def _setup(mon_command_result=(0, '', '')):
        m = _migrations()
        m.mgr.spec_store.get_specs_by_type.return_value = {'nfs.foo': mock.MagicMock()}
        m.mgr.cache.get_daemons_by_service.return_value = [
            DaemonDescription('nfs', 'foo.0.host1.abc', 'host1'),
        ]
        if isinstance(mon_command_result, Exception):
            m.mgr.mon_command.side_effect = mon_command_result
        else:
            m.mgr.mon_command.return_value = mon_command_result
        return m

    def test_no_nfs_services_skips_auth_ls(self):
        m = _migrations()
        m.mgr.spec_store.get_specs_by_type.return_value = {}
        assert m.migrate_10_11() is True
        m.mgr.mon_command.assert_not_called()
        m.mgr.set_store.assert_not_called()

    def test_auth_ls_failure_sets_health_warning(self):
        m = self._setup((-1, '', 'permission denied'))

        assert m.migrate_10_11() is False

        m.mgr.set_health_warning.assert_called_once()
        args = m.mgr.set_health_warning.call_args.args
        assert args[0] == 'CEPHADM_MIGRATION_FAILURE'
        assert 'auth ls failed: permission denied' in args[1]
        m.mgr.set_store.assert_not_called()
        m.mgr.remove_health_warning.assert_not_called()

    def test_mon_command_exception_sets_health_warning(self):
        m = self._setup(RuntimeError('mon down'))
        assert m.migrate_10_11() is False
        m.mgr.set_health_warning.assert_called_once()
        m.mgr.set_store.assert_not_called()

    def test_empty_auth_output_records_nothing(self):
        m = self._setup((0, None, ''))
        assert m.migrate_10_11() is True
        m.mgr.set_store.assert_not_called()
        m.mgr.remove_health_warning.assert_called_once_with('CEPHADM_MIGRATION_FAILURE')

    def test_daemon_without_id_is_ignored(self):
        m = self._setup((0, '[client.nfs.None]\n', ''))
        m.mgr.cache.get_daemons_by_service.return_value = [
            DaemonDescription('nfs', None, 'host1'),
        ]
        assert m.migrate_10_11() is True
        m.mgr.set_store.assert_not_called()
