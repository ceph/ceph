"""Tests for the locking done by the components that own shared state.

prepare_create() can run for several daemons at once during an upgrade, so
CertMgr and the mon store helpers must be safe against concurrent callers
without the callers taking any lock themselves.
"""
import contextlib
import ssl
import threading
import time
from unittest import mock
from typing import Any, Callable, List, Tuple

from ceph.deployment.tls_utils import extract_ips_and_fqdns_from_cert
from cephadm.cert_mgr import CertInfo
from cephadm.module import CephadmOrchestrator
from cephadm.services.agent import CephadmAgent
from cephadm.services.monitoring.prometheus import PrometheusService
from cephadm.tests.fixtures import async_side_effect, with_host
from cephadm.tlsobject_types import Cert, TLSCredentials, TLSObjectScope
from cephadm.inventory import NodeProxyCache

NUM_THREADS = 8


def _run_in_threads(func: Callable[[int], Any], count: int = NUM_THREADS) -> List[Any]:
    barrier = threading.Barrier(count, timeout=10)
    results: List[Any] = [None] * count
    errors: List[BaseException] = []

    def worker(i: int) -> None:
        try:
            barrier.wait()
            results[i] = func(i)
        except Exception as e:  # pragma: no cover - reported below
            errors.append(e)

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(count)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert all(not t.is_alive() for t in threads), 'worker threads did not finish'
    assert not errors, errors
    return results


def test_get_or_create_self_signed_cert_generates_once(cephadm_module: CephadmOrchestrator):
    cert_mgr = cephadm_module.cert_mgr
    cert_mgr.register_self_signed_cert_key_pair('svc')
    generated: List[int] = []

    def slow_generate(*args, **kwargs):
        generated.append(1)
        time.sleep(0.05)
        return TLSCredentials(cert=f'cert{len(generated)}', key=f'key{len(generated)}', ca_cert='ca')

    cert_mgr.generate_cert = slow_generate  # type: ignore[method-assign]
    results = _run_in_threads(
        lambda i: cert_mgr.get_or_create_self_signed_cert('svc', 'host1', None, 'host1', '1.2.3.4'))

    assert len(generated) == 1
    assert {(r.cert, r.key) for r in results} == {('cert1', 'key1')}


def test_two_services_regenerate_on_one_host_concurrently(cephadm_module: CephadmOrchestrator):
    """Two services whose certs are regenerated at the same time on one host
    take one lock each: both regenerate exactly once and neither ends up with
    the other's certificate.

    Real certificates here - the daemons of a service only settle on one pair
    if the SAN comparison accepts the pair the first of them generated.
    """
    cert_mgr = cephadm_module.cert_mgr
    services = ['svc-a', 'svc-b']
    for svc in services:
        cert_mgr.register_self_signed_cert_key_pair(svc)
        # a stale pair with no readable SANs: the first caller of each service
        # has to replace it
        cert_mgr.save_self_signed_cert_key_pair(
            svc, TLSCredentials(f'{svc}-old', f'{svc}-oldkey'), host='host1')

    real_generate = cert_mgr.generate_cert
    generated: List[str] = []
    guard = threading.Lock()

    def counting_generate(host_fqdn, ip, custom_san_list=None, duration_in_days=None):
        with guard:
            generated.append(host_fqdn)
        return real_generate(host_fqdn, ip, custom_san_list, duration_in_days)

    cert_mgr.generate_cert = counting_generate  # type: ignore[method-assign]

    def get(i: int) -> Tuple[str, TLSCredentials]:
        svc = services[i % len(services)]
        return svc, cert_mgr.get_or_create_self_signed_cert(
            svc, 'host1', None, f'{svc}.host1.ceph.com', '1.2.3.4',
            regenerate_on_san_change=True)

    results = _run_in_threads(get)

    # one generation per service, not one per caller
    assert sorted(generated) == [f'{svc}.host1.ceph.com' for svc in services]
    by_service = {svc: {creds for s, creds in results if s == svc} for svc in services}
    for svc, creds_seen in by_service.items():
        # every caller of a service got the one pair, and it is the stored one
        assert len(creds_seen) == 1
        creds = creds_seen.pop()
        assert creds == cert_mgr.get_self_signed_tls_credentials(svc, 'host1')
        # and it is this service's certificate, not the other one's
        assert extract_ips_and_fqdns_from_cert(creds.cert) == (
            ['1.2.3.4'], [f'{svc}.host1.ceph.com'])


def test_get_or_create_self_signed_cert_does_not_block_other_services(cephadm_module: CephadmOrchestrator):
    """A slow cert generation for one service must not delay another service."""
    cert_mgr = cephadm_module.cert_mgr
    cert_mgr.register_self_signed_cert_key_pair('slow')
    cert_mgr.register_self_signed_cert_key_pair('fast')
    release_slow = threading.Event()
    slow_started = threading.Event()

    def generate(host_fqdn, ip, custom_san_list=None, duration_in_days=None):
        if host_fqdn == 'slow-host':
            slow_started.set()
            assert release_slow.wait(timeout=10)
        return TLSCredentials('cert', 'key', 'ca')

    cert_mgr.generate_cert = generate  # type: ignore[method-assign]
    slow = threading.Thread(
        target=lambda: cert_mgr.get_or_create_self_signed_cert(
            'slow', 'host1', None, 'slow-host', '1.2.3.4'))
    slow.start()
    try:
        assert slow_started.wait(timeout=10)
        # returns while the slow generation is still in progress
        creds = cert_mgr.get_or_create_self_signed_cert('fast', 'host1', None, 'fast-host', '1.2.3.5')
        assert creds.cert == 'cert'
        assert slow.is_alive()
    finally:
        release_slow.set()
        slow.join(timeout=10)


def _read_pair_while(cert_mgr: Any, alive: Callable[[], bool]) -> List[Tuple[str, str]]:
    """Read the ('svc', 'host1') pair until `alive()` goes False."""
    seen: List[Tuple[str, str]] = []
    while alive():
        creds = cert_mgr.get_self_signed_tls_credentials('svc', 'host1')
        seen.append((creds.cert, creds.key))
    return seen


def test_renewal_never_exposes_a_mismatched_pair(cephadm_module: CephadmOrchestrator):
    """Renewal saves the cert and then the key; a reader must see either the
    old pair or the renewed one, never the new cert next to the old key."""
    cert_mgr = cephadm_module.cert_mgr
    cert_mgr.register_self_signed_cert_key_pair('svc')
    cert_mgr.save_self_signed_cert_key_pair('svc', TLSCredentials('cert1', 'key1'), host='host1')
    cert_name = cert_mgr.self_signed_cert('svc')
    real_set_target_store = cert_mgr.cert_store._set_target_store
    saving = threading.Event()

    def slow_save(obj_name: str, target: Any, tlsobject: Any) -> None:
        # widen the window between the cert save and the key save
        saving.set()
        time.sleep(0.2)
        real_set_target_store(obj_name, target, tlsobject)

    cert_info = CertInfo(cert_name, 'host1', is_valid=True, is_close_to_expiration=True)
    renewed: List[bool] = []
    with mock.patch.object(cert_mgr.ssl_certs, 'renew_cert', return_value=('cert2', 'key2')), \
            mock.patch.object(cert_mgr.cert_store, '_set_target_store', slow_save):
        renewal = threading.Thread(
            target=lambda: renewed.append(
                cert_mgr._renew_self_signed_certificate(cert_info, Cert('cert1', user_made=False))),
            daemon=True)
        renewal.start()
        assert saving.wait(timeout=10)
        seen = _read_pair_while(cert_mgr, renewal.is_alive)
        renewal.join(timeout=10)
        assert not renewal.is_alive()

    assert renewed == [True]
    assert seen
    assert set(seen) <= {('cert1', 'key1'), ('cert2', 'key2')}
    assert cert_mgr.get_self_signed_tls_credentials('svc', 'host1').key == 'key2'


def test_renewal_skips_a_pair_replaced_meanwhile(cephadm_module: CephadmOrchestrator):
    """The certificate to renew is read before the pair lock is taken, so a
    pair regenerated in between must not be overwritten with a renewal of the
    certificate it replaced."""
    cert_mgr = cephadm_module.cert_mgr
    cert_mgr.register_self_signed_cert_key_pair('svc')
    cert_mgr.save_self_signed_cert_key_pair('svc', TLSCredentials('fresh', 'freshkey'), host='host1')
    cert_info = CertInfo(cert_mgr.self_signed_cert('svc'), 'host1',
                         is_valid=True, is_close_to_expiration=True)

    with mock.patch.object(cert_mgr.ssl_certs, 'renew_cert', return_value=('renewed', 'renewedkey')) as renew:
        assert cert_mgr._renew_self_signed_certificate(cert_info, Cert('stale', user_made=False)) is False
    renew.assert_not_called()
    assert cert_mgr.get_self_signed_tls_credentials('svc', 'host1') == TLSCredentials(
        'fresh', 'freshkey', cert_mgr.get_root_ca())


def test_renewal_skips_a_pair_removed_meanwhile(cephadm_module: CephadmOrchestrator):
    """A pair removed after it was judged - a daemon's post_remove, a spec
    removal or `ceph orch certmgr cert rm` - must not be brought back by
    renewing the certificate that was deleted. Removal takes the same pair
    lock, so the two are ordered rather than interleaved, but renewal still
    works on the snapshot read before the lock."""
    cert_mgr = cephadm_module.cert_mgr
    cert_mgr.register_self_signed_cert_key_pair('svc')
    cert_mgr.save_self_signed_cert_key_pair('svc', TLSCredentials('expiring', 'expiringkey'), host='host1')
    cert_info = CertInfo(cert_mgr.self_signed_cert('svc'), 'host1',
                         is_valid=True, is_close_to_expiration=True)
    cert_mgr.try_rm_self_signed_cert_key_pair('svc', 'host1')

    with mock.patch.object(cert_mgr.ssl_certs, 'renew_cert', return_value=('renewed', 'renewedkey')) as renew:
        assert cert_mgr._renew_self_signed_certificate(
            cert_info, Cert('expiring', user_made=False)) is False
    renew.assert_not_called()
    assert cert_mgr.cert_store.get_tlsobject_if_exists(
        cert_mgr.self_signed_cert('svc'), None, 'host1') is None
    assert cert_mgr.key_store.get_tlsobject_if_exists(
        cert_mgr.self_signed_key('svc'), None, 'host1') is None


def test_cert_check_never_sees_a_mismatched_pair(cephadm_module: CephadmOrchestrator):
    """The health check reads a stored cert and its key; while a new pair is
    being saved it must not end up checking the new certificate against the
    key it replaces and call a healthy pair invalid."""
    cert_mgr = cephadm_module.cert_mgr
    cert_mgr.register_self_signed_cert_key_pair('svc')
    first = cert_mgr.generate_cert('host1.fqdn', '1.2.3.4')
    second = cert_mgr.generate_cert('host1.fqdn', '1.2.3.4')
    cert_mgr.save_self_signed_cert_key_pair('svc', first, host='host1')
    real_set_target_store = cert_mgr.cert_store._set_target_store
    saving = threading.Event()

    def slow_save(obj_name: str, target: Any, tlsobject: Any) -> None:
        # widen the window between the cert save and the key save
        saving.set()
        time.sleep(0.2)
        real_set_target_store(obj_name, target, tlsobject)

    problems: List[Tuple[CertInfo, Cert]] = []
    with mock.patch.object(cert_mgr.cert_store, '_set_target_store', slow_save):
        save = threading.Thread(
            target=lambda: cert_mgr.save_self_signed_cert_key_pair('svc', second, host='host1'),
            daemon=True)
        save.start()
        assert saving.wait(timeout=10)
        while save.is_alive():
            problems.extend(cert_mgr.get_problematic_certificates())
        save.join(timeout=10)
        assert not save.is_alive()

    assert [info.error_info for info, _ in problems] == []
    assert cert_mgr.get_self_signed_tls_credentials('svc', 'host1').key == second.key


def test_auto_fix_skips_a_certificate_replaced_meanwhile(cephadm_module: CephadmOrchestrator):
    """The verdict is formed before the pair lock is taken, so a certificate
    regenerated in between must not be deleted because the one it replaced
    was invalid."""
    cert_mgr = cephadm_module.cert_mgr
    cert_mgr.register_self_signed_cert_key_pair('svc')
    healthy = cert_mgr.generate_cert('host1.fqdn', '1.2.3.4')
    cert_mgr.save_self_signed_cert_key_pair('svc', healthy, host='host1')
    # the verdict about the certificate the healthy one replaced
    stale = (CertInfo(cert_mgr.self_signed_cert('svc'), 'host1', is_valid=False),
             Cert('stale', user_made=False))

    cephadm_module.certificate_automated_rotation_enabled = True
    with mock.patch.object(cert_mgr, 'get_problematic_certificates', return_value=[stale]):
        services_to_reconfig, certs_with_issues = cert_mgr.check_services_certificates(fix_issues=True)

    assert services_to_reconfig == []
    assert certs_with_issues == []
    assert cert_mgr.get_self_signed_tls_credentials('svc', 'host1').cert == healthy.cert


def test_removal_never_exposes_a_half_removed_pair(cephadm_module: CephadmOrchestrator):
    """post_remove drops the cert and then the key; a reader must see either
    the whole pair or nothing."""
    cert_mgr = cephadm_module.cert_mgr
    cert_mgr.register_self_signed_cert_key_pair('svc')
    cert_mgr.save_self_signed_cert_key_pair('svc', TLSCredentials('cert1', 'key1'), host='host1')
    real_set_target_store = cert_mgr.cert_store._set_target_store
    removing = threading.Event()

    def slow_save(obj_name: str, target: Any, tlsobject: Any) -> None:
        removing.set()
        time.sleep(0.2)
        real_set_target_store(obj_name, target, tlsobject)

    with mock.patch.object(cert_mgr.cert_store, '_set_target_store', slow_save):
        removal = threading.Thread(
            target=lambda: cert_mgr.try_rm_self_signed_cert_key_pair('svc', 'host1'), daemon=True)
        removal.start()
        assert removing.wait(timeout=10)
        seen = _read_pair_while(cert_mgr, removal.is_alive)
        removal.join(timeout=10)
        assert not removal.is_alive()

    assert seen
    assert set(seen) <= {('cert1', 'key1'), ('', '')}
    assert not cert_mgr.get_self_signed_tls_credentials('svc', 'host1')


def test_agent_certificates_generated_once(cephadm_module: CephadmOrchestrator):
    """The mgr agent endpoint generates its own credentials through the same
    per-(service, host) lock, so concurrent callers share one pair."""
    cert_mgr = cephadm_module.cert_mgr
    agent = cephadm_module.http_server.agent
    cert_mgr.register_self_signed_cert_key_pair(CephadmAgent.TYPE)
    cert_mgr.try_rm_self_signed_cert_key_pair(CephadmAgent.TYPE, cephadm_module.get_hostname())

    with mock.patch.object(cert_mgr, 'generate_cert', wraps=cert_mgr.generate_cert) as generate_cert:
        results = _run_in_threads(lambda i: agent._get_agent_certificates())

    generate_cert.assert_called_once()
    assert len({(r.cert, r.key) for r in results}) == 1
    assert results[0] == cert_mgr.get_self_signed_tls_credentials(
        CephadmAgent.TYPE, cephadm_module.get_hostname())


def test_client_ssl_context_built_once_under_concurrency(cephadm_module: CephadmOrchestrator):
    """The agent endpoint caches the TLS context it builds, so the whole
    read-the-credentials/build/publish sequence runs under _client_ssl_lock.
    Concurrent callers must end up on the one context rather than each
    building its own and overwriting the cache of the others."""
    agent = cephadm_module.http_server.agent
    # the fixture may have built one already; this test is about the build
    agent._client_ssl_ctx = None
    agent._client_ssl_ctx_key = None

    real_create = ssl.create_default_context

    def slow_create(*args: Any, **kwargs: Any) -> ssl.SSLContext:
        # widen the build so an unlocked caller really does start a second
        # one, rather than leaving it to the scheduler
        time.sleep(0.05)
        return real_create(*args, **kwargs)

    with mock.patch.object(ssl, 'create_default_context', side_effect=slow_create) as create:
        contexts = _run_in_threads(lambda i: agent.get_client_ssl_context())

    create.assert_called_once()
    assert all(ctx is contexts[0] for ctx in contexts)
    assert agent.get_client_ssl_context() is contexts[0]


def test_concurrent_saves_for_different_hosts(cephadm_module: CephadmOrchestrator):
    """Saving different hosts under one cert name must keep every entry."""
    cert_mgr = cephadm_module.cert_mgr
    cert_mgr.register_self_signed_cert_key_pair('svc')
    _run_in_threads(
        lambda i: [cert_mgr.save_self_signed_cert_key_pair(
            'svc', TLSCredentials(f'cert{i}-{n}', f'key{i}-{n}'), host=f'host{i}') for n in range(50)],
        count=NUM_THREADS)
    for i in range(NUM_THREADS):
        assert cert_mgr.get_self_signed_tls_credentials('svc', f'host{i}').cert == f'cert{i}-49'


def test_list_tlsobjects_during_concurrent_saves(cephadm_module: CephadmOrchestrator):
    """list_tlsobjects() iterates while other threads add targets, so it must
    work on a snapshot ("dictionary changed size during iteration")."""
    cert_mgr = cephadm_module.cert_mgr
    cert_mgr.register_self_signed_cert_key_pair('svc')
    stop = threading.Event()
    listed: List[int] = []
    errors: List[BaseException] = []

    def lister() -> None:
        try:
            while not stop.is_set():
                listed.append(len(cert_mgr.cert_store.list_tlsobjects()))
        except Exception as e:
            errors.append(e)

    t = threading.Thread(target=lister)
    t.start()
    try:
        _run_in_threads(
            lambda i: [cert_mgr.save_self_signed_cert_key_pair(
                'svc', TLSCredentials(f'cert{i}-{n}', f'key{i}-{n}'),
                host=f'h{i}-{n}') for n in range(50)])
    finally:
        stop.set()
        t.join(timeout=10)

    assert not errors, errors
    assert listed
    # every host added by the writers is present once the writers are done
    final = cert_mgr.cert_store.list_tlsobjects()
    targets = [target for _, _, target in final]
    assert len(targets) == len(set(targets))
    assert {f'h{i}-{n}' for i in range(NUM_THREADS) for n in range(50)} <= set(targets)


def test_saves_for_different_targets_do_not_block_each_other(cephadm_module: CephadmOrchestrator):
    """The store lock is per (name, target): a slow mon store write for one
    host must not hold up the save of another host under the same name."""
    cert_mgr = cephadm_module.cert_mgr
    cert_mgr.register_self_signed_cert_key_pair('svc')
    store = cert_mgr.cert_store
    release_slow = threading.Event()
    slow_started = threading.Event()
    real_set_target_store = store._set_target_store

    def slow_for_host1(obj_name: str, target: Any, tlsobject: Any) -> None:
        if target == 'host1':
            slow_started.set()
            assert release_slow.wait(timeout=10)
        real_set_target_store(obj_name, target, tlsobject)

    store._set_target_store = slow_for_host1  # type: ignore[method-assign]
    slow = threading.Thread(
        target=lambda: cert_mgr.save_self_signed_cert_key_pair(
            'svc', TLSCredentials('c1', 'k1'), host='host1'))
    slow.start()
    try:
        assert slow_started.wait(timeout=10)
        # completes while host1's write is still in progress
        cert_mgr.save_self_signed_cert_key_pair('svc', TLSCredentials('c2', 'k2'), host='host2')
        assert cert_mgr.get_cert(cert_mgr.self_signed_cert('svc'), host='host2') == 'c2'
        assert slow.is_alive()
    finally:
        release_slow.set()
        slow.join(timeout=10)
        store._set_target_store = real_set_target_store  # type: ignore[method-assign]


def test_named_locks_are_per_key(cephadm_module: CephadmOrchestrator):
    acquired: List[int] = []

    def take_b() -> None:
        with cephadm_module.named_lock('b'):
            acquired.append(1)

    with cephadm_module.named_lock('a'):
        t = threading.Thread(target=take_b)
        t.start()
        t.join(timeout=5)
    assert acquired == [1]


def test_credential_default_does_not_clobber_a_concurrent_set(cephadm_module: CephadmOrchestrator):
    """_get_prometheus_credentials() writes 'admin'/'admin' when the store
    has none. Reading the store and writing that default is one section
    under the same named lock as the CLI setter, so credentials set in
    between are never overwritten by the default."""
    from cephadm.services.monitoring.prometheus import PrometheusService

    assert cephadm_module.get_store(PrometheusService.USER_CFG_KEY) is None
    real_get_store = cephadm_module.get_store
    reading = threading.Event()

    def slow_get_store(key: str, default: Any = None) -> Any:
        value = real_get_store(key, default)
        if key == PrometheusService.USER_CFG_KEY:
            # widen the window between finding the store empty and writing
            # the default into it
            reading.set()
            time.sleep(0.2)
        return value

    with mock.patch.object(cephadm_module, 'get_store', slow_get_store):
        default_writer = threading.Thread(
            target=cephadm_module._get_prometheus_credentials, daemon=True)
        default_writer.start()
        assert reading.wait(timeout=10)
        cephadm_module.set_prometheus_access_info('u1', 'p1')
        default_writer.join(timeout=10)
    assert not default_writer.is_alive()

    assert cephadm_module._get_prometheus_credentials() == ('u1', 'p1')


def test_set_access_info_serializes_with_get_credentials(cephadm_module: CephadmOrchestrator):
    """The CLI setters take the same lock as the missing-credential defaults,
    so a reader never sees the user of one write with the password of another."""
    from cephadm.services.monitoring.prometheus import PrometheusService

    cephadm_module.set_store(PrometheusService.USER_CFG_KEY, 'u0')
    cephadm_module.set_store(PrometheusService.PASS_CFG_KEY, 'p0')

    stop = threading.Event()
    seen: List[Tuple[str, str]] = []

    def reader() -> None:
        while not stop.is_set():
            seen.append(cephadm_module._get_prometheus_credentials())

    t = threading.Thread(target=reader)
    t.start()
    try:
        for n in range(1, 50):
            cephadm_module.set_prometheus_access_info(f'u{n}', f'p{n}')
            cephadm_module.set_alertmanager_access_info(f'u{n}', f'p{n}')
    finally:
        stop.set()
        t.join(timeout=10)

    assert seen
    # every observation is a matched pair, never a torn one
    assert all(u[1:] == p[1:] for u, p in seen), [s for s in seen if s[0][1:] != s[1][1:]]


def test_node_proxy_update_keyring_concurrent(cephadm_module: CephadmOrchestrator):
    cache = NodeProxyCache(cephadm_module)
    _run_in_threads(lambda i: [cache.update_keyring(f'host{i}', f'key{i}') for _ in range(20)])
    assert cache.keyrings == {f'host{i}': f'key{i}' for i in range(NUM_THREADS)}


def test_register_cert_key_pair_concurrent_has_no_duplicates(cephadm_module: CephadmOrchestrator):
    cert_mgr = cephadm_module.cert_mgr
    initial_certs = len(cert_mgr.known_certs[TLSObjectScope.SERVICE])
    initial_keys = len(cert_mgr.known_keys[TLSObjectScope.SERVICE])
    initial_consumer = cert_mgr.consumers_by_scope[TLSObjectScope.SERVICE].get('smb', {'certs': [], 'keys': []})
    initial_consumer_certs = len(initial_consumer['certs'])
    initial_consumer_keys = len(initial_consumer['keys'])
    _run_in_threads(
        lambda i: [cert_mgr.register_cert_key_pair(
            'smb', f'cert{n}', f'key{n}', TLSObjectScope.SERVICE, f'ca{n}') for n in range(30)])
    certs = cert_mgr.known_certs[TLSObjectScope.SERVICE]
    keys = cert_mgr.known_keys[TLSObjectScope.SERVICE]
    assert len(certs) == len(set(certs)) == initial_certs + 60
    assert len(keys) == len(set(keys)) == initial_keys + 30
    consumer = cert_mgr.consumers_by_scope[TLSObjectScope.SERVICE]['smb']
    assert len(consumer['certs']) == len(set(consumer['certs'])) == initial_consumer_certs + 60
    assert len(consumer['keys']) == len(set(consumer['keys'])) == initial_consumer_keys + 30


def test_name_registry_has_one_owning_lock(cephadm_module: CephadmOrchestrator):
    """CertMgr.known_certs and TLSObjectStore.service_scoped_objects are the
    same list, so both registration paths must use the same lock."""
    cert_mgr = cephadm_module.cert_mgr
    assert cert_mgr.known_certs[TLSObjectScope.SERVICE] is cert_mgr.cert_store.service_scoped_objects
    assert cert_mgr.known_keys[TLSObjectScope.HOST] is cert_mgr.key_store.host_scoped_objects
    assert cert_mgr.cert_store._registry_lock is cert_mgr._registry_lock
    assert cert_mgr.key_store._registry_lock is cert_mgr._registry_lock


def test_register_via_both_paths_concurrently_has_no_duplicates(cephadm_module: CephadmOrchestrator):
    """CertMgr.register_cert() and TLSObjectStore.register_object_name() append
    to the same list; interleaving them must not duplicate a name."""
    cert_mgr = cephadm_module.cert_mgr
    names = [f'shared_cert{n}' for n in range(30)]

    def work(i: int) -> None:
        for name in names:
            if i % 2:
                cert_mgr.register_cert('svc', name, TLSObjectScope.HOST)
            else:
                cert_mgr.cert_store.register_object_name(name, TLSObjectScope.HOST)

    _run_in_threads(work)
    host_certs = cert_mgr.known_certs[TLSObjectScope.HOST]
    assert len(host_certs) == len(set(host_certs))
    assert set(names) <= set(host_certs)


def test_keyed_lock_serializes_same_key_and_drops_idle_entries():
    from cephadm.keyed_lock import KeyedLock
    locks: KeyedLock[str] = KeyedLock()
    inside: List[int] = []
    overlap: List[int] = []

    def work(i: int) -> None:
        with locks.hold('k'):
            inside.append(i)
            if len(inside) > 1:
                overlap.append(i)
            time.sleep(0.01)
            inside.remove(i)

    _run_in_threads(work)
    assert not overlap
    assert len(locks) == 0


def test_keyed_lock_different_keys_do_not_block_and_entry_kept_while_in_use():
    from cephadm.keyed_lock import KeyedLock
    locks: KeyedLock[str] = KeyedLock()
    acquired: List[int] = []

    def take_b() -> None:
        with locks.hold('b'):
            acquired.append(1)

    with locks.hold('a'):
        assert len(locks) == 1
        t = threading.Thread(target=take_b)
        t.start()
        t.join(timeout=5)
    assert acquired == [1]
    assert len(locks) == 0


def test_keyed_lock_entry_dropped_when_body_raises():
    from cephadm.keyed_lock import KeyedLock
    locks: KeyedLock[str] = KeyedLock()
    try:
        with locks.hold('a'):
            raise ValueError('boom')
    except ValueError:
        pass
    assert len(locks) == 0


def test_keyed_lock_is_reentrant():
    """Sections nest hold() on one key (see keyed_lock's module docstring),
    so re-entering the same key on the same thread must not deadlock, and the
    entry must still be dropped."""
    from cephadm.keyed_lock import KeyedLock
    locks: KeyedLock[str] = KeyedLock()
    with locks.hold('a'):
        with locks.hold('a'):
            assert len(locks) == 1
        assert len(locks) == 1
    assert len(locks) == 0


def test_self_signed_cert_helpers_nest_on_one_key(cephadm_module: CephadmOrchestrator):
    """get_or_create_self_signed_cert() calls the read and the save helpers,
    which take the pair lock it already holds - this must not deadlock (the
    tox run would kill it on the per-test timeout)."""
    cert_mgr = cephadm_module.cert_mgr
    cert_mgr.register_self_signed_cert_key_pair('svc')
    cert_mgr.generate_cert = lambda *a, **kw: TLSCredentials('c', 'k', 'ca')  # type: ignore[method-assign]

    creds = cert_mgr.get_or_create_self_signed_cert('svc', 'host1', None, 'host1', '1.2.3.4')
    assert (creds.cert, creds.key) == ('c', 'k')


def test_ingress_password_generated_once(cephadm_module: CephadmOrchestrator):
    """All ingress daemons of one service must agree on the generated
    keepalived password."""
    from cephadm.services.ingress import IngressService

    svc = IngressService(cephadm_module)
    pw_key = 'ingress.rgw.foo/keepalived_password'

    results = _run_in_threads(lambda i: svc._get_or_generate_password(pw_key, None))
    assert len(set(results)) == 1
    assert len(results[0]) == svc.MAX_KEEPALIVED_PASS_LEN
    assert cephadm_module.get_store(pw_key) == results[0]

    # a password in the spec wins and clears the generated one
    assert svc._get_or_generate_password(pw_key, 'from-spec') == 'from-spec'
    assert cephadm_module.get_store(pw_key) is None


def test_d3n_concurrent_planning_gives_unique_devices(cephadm_module: CephadmOrchestrator):
    """Each concurrently prepared RGW daemon on a host must get its own
    cache device while there are enough devices to go round. The conflict
    check and the choice run under one lock, so no two callers can both pass
    the check and then land on the same device."""
    from cephadm.services.rgw_d3n import D3NDevicePlanner

    devs = [f'/dev/sd{c}' for c in 'abcdefgh']
    planner = D3NDevicePlanner(cephadm_module)
    # no other rgw service on the host, so the conflict check finds nothing
    cephadm_module.cache.update_host_daemons('host1', {})

    # _d3n_choose_device_for_daemon() iterates devs (`free = [d for d in devs
    # if d not in used]`) between snapshotting the devices in use and writing
    # the new assignment. Slow that iteration down so an unlocked choose
    # really does hand one device to two callers, rather than leaving it to
    # the scheduler to interleave a handful of bytecodes.
    class _SlowList(list):
        def __iter__(self):  # type: ignore[no-untyped-def]
            time.sleep(0.02)
            return super().__iter__()

    devs = _SlowList(devs)

    def plan(i: int) -> str:
        return planner.plan_device_for_daemon('rgw.foo', 'host1', devs, f'daemon{i}', [])

    chosen = _run_in_threads(plan, count=len(devs))
    assert len(set(chosen)) == len(devs)
    assert set(chosen) == set(devs)
    # re-planning is stable: the same daemon keeps the device it was given
    assert [planner.plan_device_for_daemon('rgw.foo', 'host1', devs, f'daemon{i}', [])
            for i in range(len(devs))] == chosen


def test_d3n_lock_is_per_mgr_instance(cephadm_module: CephadmOrchestrator):
    """The allocation map lives on the mgr, so its locks must too - a module
    global would serialize unrelated orchestrator instances."""
    from cephadm.services import rgw_d3n

    assert not hasattr(rgw_d3n, '_D3N_ALLOC_LOCK')
    assert cephadm_module.d3n_alloc_locks is not None


def test_d3n_planning_does_not_block_other_hosts(cephadm_module: CephadmOrchestrator):
    """The conflict check issues a mon 'config get' per RGW daemon on the
    host, so planning must only serialize the host being planned."""
    from cephadm.services.rgw_d3n import D3NDevicePlanner

    planner = D3NDevicePlanner(cephadm_module)
    for h in ('slow-host', 'fast-host'):
        # no other rgw service on the host, so the conflict check finds nothing
        cephadm_module.cache.update_host_daemons(h, {})
    slow_started = threading.Event()
    fast_planned = threading.Event()
    slow_result: List[str] = []
    errors: List[BaseException] = []
    real_check = planner._d3n_fail_if_devs_used_by_other_rgw_service

    def slow_check(host: str, devs: List[str], service_name: str) -> None:
        if host == 'slow-host':
            slow_started.set()
            # the check only returns once the other host has been planned,
            # which one lock for the whole mgr would make impossible
            assert fast_planned.wait(timeout=10), 'fast-host waited for slow-host'
        real_check(host, devs, service_name)

    def plan_slow() -> None:
        try:
            slow_result.append(planner.plan_device_for_daemon(
                'rgw.foo', 'slow-host', ['/dev/sda'], 'daemon1', []))
        except BaseException as e:
            errors.append(e)

    planner._d3n_fail_if_devs_used_by_other_rgw_service = slow_check  # type: ignore[method-assign]
    slow = threading.Thread(target=plan_slow, daemon=True)
    slow.start()
    try:
        assert slow_started.wait(timeout=10)
        assert planner.plan_device_for_daemon(
            'rgw.foo', 'fast-host', ['/dev/sdb'], 'daemon2', []) == '/dev/sdb'
    finally:
        fast_planned.set()
        slow.join(timeout=10)
    assert not slow.is_alive()
    assert not errors, errors
    assert slow_result == ['/dev/sda']


def test_smb_cluster_meta_lock_is_per_cluster(cephadm_module: CephadmOrchestrator):
    """Updating the cluster metadata of one smb cluster must not block
    another cluster's update."""
    acquired: List[int] = []

    def take_other() -> None:
        with cephadm_module.named_lock('smb-cluster-meta/other'):
            acquired.append(1)

    with cephadm_module.named_lock('smb-cluster-meta/one'):
        t = threading.Thread(target=take_other)
        t.start()
        t.join(timeout=5)
    assert acquired == [1]


def test_grace_tool_entity_is_per_nodeid(cephadm_module: CephadmOrchestrator):
    """run_grace_tool() writes a temporary auth entity and removes it in a
    finally block. It runs once per daemon of one service, so a single
    entity for the whole service would let the first call to finish delete
    the keyring the others are still using: the id carries the nodeid."""
    from cephadm.services.service_registry import service_registry
    from ceph.deployment.service_spec import NFSServiceSpec

    svc = service_registry.get_service('nfs')
    spec = NFSServiceSpec(service_id='foo')
    # hold every call inside the tool until all of them are there, so the
    # entities really do have to coexist
    inside = threading.Barrier(NUM_THREADS, timeout=10)
    record = threading.Lock()
    userids: List[str] = []
    removed: List[str] = []

    def fake_run(cmd: List[str], **kwargs: Any) -> Any:
        with record:
            userids.append(cmd[cmd.index('--userid') + 1])
        inside.wait()
        return mock.Mock(returncode=0, stdout=b'')

    def fake_mon_command(cmd: dict) -> Tuple[int, str, str]:
        if cmd.get('prefix') == 'auth rm':
            with record:
                removed.append(cmd['entity'])
        return 0, '', ''

    with mock.patch.object(svc, 'get_keyring_with_caps', return_value='[client.x]\n'), \
            mock.patch.object(cephadm_module, 'check_mon_command', side_effect=fake_mon_command), \
            mock.patch('cephadm.services.nfs.subprocess.run', side_effect=fake_run):
        _run_in_threads(lambda i: svc.run_grace_tool(spec, 'add', f'node{i}'))

    assert len(set(userids)) == NUM_THREADS, f'entity shared between calls: {userids}'
    assert all(f'node{i}' in u for i, u in enumerate(sorted(userids)))
    # each call cleans up its own entity and only its own
    assert sorted(removed) == sorted(f'client.{u}' for u in userids)


def test_concurrent_prepare_create_for_one_service(cephadm_module: CephadmOrchestrator):
    """End to end: prepare_create() for several daemons of one service at
    once - the thing all of the locking above exists for. Every call must
    succeed and produce its own host's cephadm-signed cert."""
    from cephadm.services.cephadmservice import (
        CephadmDaemonDeploySpec,
        DaemonDeployContext,
    )
    from cephadm.services.service_registry import service_registry
    from ceph.deployment.service_spec import (
        CertificateSource,
        PlacementSpec,
        ServiceSpec,
    )

    hosts = [f'host{i}' for i in range(NUM_THREADS)]
    spec = ServiceSpec(service_type='grafana', placement=PlacementSpec(hosts=hosts),
                       certificate_source=CertificateSource.CEPHADM_SIGNED.value)

    with mock.patch("cephadm.serve.CephadmServe._run_cephadm") as _run_cephadm, \
            contextlib.ExitStack() as stack:
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        for h in hosts:
            stack.enter_context(with_host(cephadm_module, h, addr=f'1.2.3.{hosts.index(h) + 1}'))
        cephadm_module.spec_store.save(spec)
        svc = service_registry.get_service('grafana')

        def prepare(i: int) -> CephadmDaemonDeploySpec:
            daemon_spec = CephadmDaemonDeploySpec(
                host=hosts[i], daemon_id=hosts[i], daemon_type='grafana',
                service_name=spec.service_name(), ports=[3000])
            return svc.prepare_create(DaemonDeployContext(
                daemon_spec=daemon_spec, service_spec=spec))

        results = _run_in_threads(prepare)
        assert all(r is not None for r in results)

        # one distinct cephadm-signed cert per host, none empty
        certs = [cephadm_module.cert_mgr.get_self_signed_tls_credentials(
            spec.service_name(), h).cert for h in hosts]
        assert all(certs)
        assert len(set(certs)) == NUM_THREADS
        # the shared prometheus credentials were written exactly once
        assert cephadm_module.get_store(PrometheusService.USER_CFG_KEY) == 'admin'
