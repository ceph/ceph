from unittest import mock

import pytest

from orchestrator import DaemonDescription, OrchestratorError

from cephadm import CephadmOrchestrator
from cephadm.serve import CephadmServe
from cephadm.upgrade import UpgradeState

IMAGE = 'quay.io/ceph/ceph:v99'
DIGEST = 'quay.io/ceph/ceph@sha256:aaaa'
IMAGE_ID = 'b88b7ca25bf1' * 5 + 'abcd'

INSPECT = {'image_id': IMAGE_ID, 'repo_digests': [DIGEST], 'ceph_version': 'ceph version 99.0.0'}
NO_DIGEST = {'image_id': IMAGE_ID, 'repo_digests': [], 'ceph_version': 'ceph version 99.0.0'}


def _fake_cephadm(present):
    calls = []

    async def run(host, entity, command, args, **kwargs):
        calls.append(command)
        if command == 'inspect-image':
            return present
        if command == 'pull':
            return INSPECT
        raise AssertionError(command)
    return run, calls


@pytest.mark.parametrize('policy,use_repo_digest,present,expected_calls', [
    ('always', True, INSPECT, ['pull']),
    ('always', False, INSPECT, ['inspect-image']),
    ('always', False, None, ['inspect-image', 'pull']),
    ('if-not-present', True, INSPECT, ['inspect-image']),
    ('if-not-present', True, NO_DIGEST, ['inspect-image']),
    ('if-not-present', True, None, ['inspect-image', 'pull']),
    ('never', True, INSPECT, ['inspect-image']),
])
def test_get_container_image_info(policy, use_repo_digest, present, expected_calls,
                                  cephadm_module: CephadmOrchestrator):
    cephadm_module.image_pull_policy = policy
    cephadm_module.use_repo_digest = use_repo_digest
    run, calls = _fake_cephadm(present)
    with mock.patch.object(CephadmOrchestrator, '_any_inventory_host', return_value='test'), \
            mock.patch.object(CephadmServe, '_run_cephadm_json', side_effect=run):
        info = cephadm_module.wait_async(
            CephadmServe(cephadm_module)._get_container_image_info(IMAGE))
    assert calls == expected_calls
    assert info.image_id == IMAGE_ID


def test_never_does_not_pull_a_missing_image(cephadm_module: CephadmOrchestrator):
    cephadm_module.image_pull_policy = 'never'
    run, calls = _fake_cephadm(None)
    with mock.patch.object(CephadmOrchestrator, '_any_inventory_host', return_value='test'), \
            mock.patch.object(CephadmServe, '_run_cephadm_json', side_effect=run):
        with pytest.raises(OrchestratorError, match='image_pull_policy is never'):
            cephadm_module.wait_async(
                CephadmServe(cephadm_module)._get_container_image_info(IMAGE))
    assert calls == ['inspect-image']


def test_empty_repo_digest_is_dropped(cephadm_module: CephadmOrchestrator):
    # older cephadm binaries report [''] for an image without a repo digest
    cephadm_module.image_pull_policy = 'if-not-present'
    run, calls = _fake_cephadm(dict(NO_DIGEST, repo_digests=['']))
    with mock.patch.object(CephadmOrchestrator, '_any_inventory_host', return_value='test'), \
            mock.patch.object(CephadmServe, '_run_cephadm_json', side_effect=run):
        info = cephadm_module.wait_async(
            CephadmServe(cephadm_module)._get_container_image_info(IMAGE))
    assert info.repo_digests == []


def test_tag_kept_for_an_image_without_repo_digest(cephadm_module: CephadmOrchestrator):
    cephadm_module.image_pull_policy = 'if-not-present'
    run, calls = _fake_cephadm(NO_DIGEST)
    cephadm_module.check_mon_command({
        'prefix': 'config set', 'who': 'global',
        'name': 'container_image', 'value': IMAGE})
    with mock.patch.object(CephadmOrchestrator, '_any_inventory_host', return_value='test'), \
            mock.patch.object(CephadmServe, '_run_cephadm_json', side_effect=run):
        CephadmServe(cephadm_module).convert_tags_to_repo_digest()
    assert 'pull' not in calls
    settings = cephadm_module.upgrade.get_distinct_container_image_settings()
    assert settings['global'] == IMAGE


@pytest.mark.parametrize('target_digests,info,match', [
    ([DIGEST], INSPECT, True),
    ([DIGEST], {'image_id': IMAGE_ID, 'repo_digests': ['other@sha256:b']}, False),
    # no target digest: the image ID decides
    ([], NO_DIGEST, True),
    ([], {'image_id': 'sha256:' + IMAGE_ID, 'repo_digests': []}, True),
    ([], {'image_id': 'ffff', 'repo_digests': []}, False),
    # with a target digest, a matching ID alone is not enough
    ([DIGEST], NO_DIGEST, False),
])
def test_image_matches_target(target_digests, info, match, cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        target_name=IMAGE, progress_id='p', target_id=IMAGE_ID,
        target_digests=target_digests)
    assert cephadm_module.upgrade._image_matches_target(info, target_digests) is match


def test_daemon_matches_target_id(cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        target_name=IMAGE, progress_id='p', target_id='sha256:' + IMAGE_ID, target_digests=[])
    d = DaemonDescription('mgr', 'x', 'test', container_image_id=IMAGE_ID)
    assert cephadm_module.upgrade._daemon_matches_target_id(d)
    d = DaemonDescription('mgr', 'x', 'test', container_image_id='ffff')
    assert not cephadm_module.upgrade._daemon_matches_target_id(d)
    d = DaemonDescription('mgr', 'x', 'test')
    assert not cephadm_module.upgrade._daemon_matches_target_id(d)


def test_prepull_disabled_under_never(cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade_prepull_image = True
    assert cephadm_module.upgrade.image_prepull.enabled()
    cephadm_module.image_pull_policy = 'never'
    assert not cephadm_module.upgrade.image_prepull.enabled()


def test_target_ids(cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        target_name=IMAGE, progress_id='p', target_id='sha256:' + IMAGE_ID, target_digests=[])
    assert cephadm_module.upgrade._target_ids([]) == [IMAGE_ID]
    assert cephadm_module.upgrade._target_ids([DIGEST]) == [DIGEST]


@pytest.mark.parametrize('digests,expected', [
    ([DIGEST], [DIGEST]),
    ([''], [IMAGE_ID]),
    ([], [IMAGE_ID]),
])
def test_active_mgr_known_by_image_id(digests, expected, cephadm_module: CephadmOrchestrator):
    dd = DaemonDescription('mgr', 'x', 'test', container_image_id='sha256:' + IMAGE_ID,
                           container_image_digests=digests)
    with mock.patch.object(cephadm_module.mgr_service, 'get_active_daemon', return_value=dd):
        assert cephadm_module.get_active_mgr_digests() == expected
