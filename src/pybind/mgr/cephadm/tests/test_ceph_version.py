import re
from unittest import mock

import pytest

from ceph.deployment.service_spec import PlacementSpec, ServiceSpec
from cephadm.module import CephadmOrchestrator
from cephadm.utils import CephVersion, ContainerInspectInfo, ceph_version_image_tag
from .fixtures import _run_cephadm, wait, with_host, with_service


@pytest.mark.parametrize('text, expected', [
    ('22.0.0', (22, 0, 0, ())),
    ('22.0.0-dev', (22, 0, 0, ('dev',))),
    ('23.1.0-rc.2', (23, 1, 0, ('rc', '2'))),
    ('23.0.4-stream', (23, 0, 4, ('stream',))),
    ('23.1.0+142.gabcdef1', (23, 1, 0, ())),
    ('23.1.0-rc.1+142.gabcdef1', (23, 1, 0, ('rc', '1'))),
    # legacy git describe suffix is not a pre-release
    ('19.2.1-123-gabcdef1', (19, 2, 1, ())),
    (' 18.2.0\n', (18, 2, 0, ())),
])
def test_parse(text, expected):
    v = CephVersion.parse(text)
    assert (v.major, v.minor, v.patch, v.pre) == expected


@pytest.mark.parametrize('text', [
    '', 'v18.2.0', '18', '18.2', '18.2.x', '01.2.3', '18.2.0-', '18.2.0-a..b',
])
def test_parse_invalid(text):
    with pytest.raises(ValueError):
        CephVersion.parse(text)


def test_precedence():
    ordered = [
        '22.0.0-dev', '23.0.0-dev', '23.0.0-rc.1', '23.0.0-rc.2',
        '23.0.0-rc.10', '23.0.0-stream', '23.0.0', '23.0.1', '23.1.0',
        '23.1.1', '24.0.0-dev',
    ]
    versions = [CephVersion.parse(v) for v in ordered]
    assert versions == sorted(versions)
    for lo, hi in zip(versions, versions[1:]):
        assert lo < hi
        assert not hi < lo
        assert lo <= hi


@pytest.mark.parametrize('lo, hi', [
    # a shorter set of identifiers sorts before a longer one with the same prefix
    ('1.0.0-rc', '1.0.0-rc.1'),
    # numeric identifiers sort before alphanumeric identifiers
    ('1.0.0-rc.1', '1.0.0-rc.a'),
    # a suffix that starts with a digit is not a pre-release (Ceph rule)
    ('1.0.0-a', '1.0.0-1'),
    # numeric identifiers sort as numbers, not as text
    ('1.0.0-rc.2', '1.0.0-rc.10'),
    # alphanumeric identifiers sort as text
    ('1.0.0-alpha', '1.0.0-beta'),
    ('1.0.0-dev', '1.0.0-rc.1'),
    # a hyphen is a valid character inside an identifier
    ('1.0.0-a-b', '1.0.0-a-c'),
    # the core fields sort as numbers
    ('9.9.9', '10.0.0'),
    ('1.2.9', '1.10.0'),
])
def test_precedence_edge_cases(lo, hi):
    lo_v, hi_v = CephVersion.parse(lo), CephVersion.parse(hi)
    assert lo_v < hi_v
    assert not hi_v < lo_v
    assert lo_v <= hi_v
    assert not hi_v <= lo_v


def test_equal_versions():
    a = CephVersion.parse('23.1.0-rc.1')
    # Build metadata does not change the identity of a version.
    b = CephVersion.parse('23.1.0-rc.1+142.gabcdef1')
    assert a == b
    assert hash(a) == hash(b)
    assert a <= b and b <= a
    assert not a < b and not b < a
    assert a != CephVersion.parse('23.1.0-rc.2')


def test_str_and_prerelease():
    assert str(CephVersion.parse('23.1.0-rc.1+build.5')) == '23.1.0-rc.1'
    assert CephVersion.parse('23.1.0-rc.1').is_prerelease
    assert not CephVersion.parse('23.1.0').is_prerelease


@pytest.mark.parametrize('current, target, error', [
    # a "-dev" main build can upgrade to and from nearby releases
    ('22.0.0-dev', '22.0.0-dev', None),
    ('22.0.0-dev', '23.0.0-rc.1', None),
    ('22.0.0-dev', '23.1.0', None),
    ('22.0.0-dev', '25.0.0-dev', 'too big a jump'),
    # bumping VERSION on main must not break the N-2 span check
    ('23.0.0-dev', '21.2.0', 'cannot downgrade major'),
    ('23.0.0-dev', '23.0.0-stream', None),
    ('23.1.0', '23.0.0-stream', 'cannot downgrade'),
    ('23.1.0-123-gabcdef1', '23.1.1', None),
    ('18.2.0', '17.2.0', 'cannot downgrade major'),
    ('18.2.0', '18.2.1', None),
    ('18.2.0', 'bogus', 'version must be in the form'),
    ('18.2.0', '14.2.0', 'only supports octopus'),
])
def test_check_target_version(current, target, error, cephadm_module: CephadmOrchestrator):
    maps = {
        'mon_map': {'min_mon_release': int(current.split('.')[0]) - 1},
        'osd_map': {'require_osd_release': 'a'},
    }
    version = f'ceph version {current} (abc) name (dev)'
    with mock.patch.object(CephadmOrchestrator, 'version',
                           new_callable=mock.PropertyMock, return_value=version), \
            mock.patch.object(cephadm_module, 'get', side_effect=maps.get):
        with mock.patch('cephadm.upgrade.ceph_release_to_major',
                        return_value=int(current.split('.')[0]) - 1):
            result = cephadm_module.upgrade._check_target_version(target)
    if error is None:
        assert result is None
    else:
        assert result is not None and error in result


# Squid (19) is EOL. Tentacle (20) and umbrella (21) are the stable releases.
# Main can be up to three releases ahead of the oldest stable release.
@pytest.mark.parametrize('current, min_release, target, error', [
    # tentacle -> umbrella (stable to stable)
    ('20.2.1', 'tentacle', '21.2.0', None),
    ('20.2.1', 'tentacle', '21.1.0-rc.1', None),
    # tentacle -> main (vampire), N+2 is allowed
    ('20.2.1', 'tentacle', '22.0.0-dev', None),
    ('20.2.1', 'tentacle', '22.0.0-dev+170123.g0123456ab', None),
    ('20.2.1', 'tentacle', '22.0.0-rc.1', None),
    ('20.2.1', 'tentacle', '22.1.0', None),
    # tentacle -> main after the next version bump (N+3) is refused
    ('20.2.1', 'tentacle', '23.0.0-dev', 'too big a jump'),
    ('20.2.1', 'tentacle', '23.1.0', 'too big a jump'),
    # umbrella -> main, before and after a version bump
    ('21.2.0', 'umbrella', '22.0.0-dev', None),
    ('21.2.0', 'umbrella', '23.0.0-dev', None),
    ('21.2.0', 'umbrella', '23.0.0-stream', None),
    ('21.2.0', 'umbrella', '23.1.0', None),
    # the N-2 floor is enforced on the release the cluster requires
    ('21.2.0', 'tentacle', '23.0.0-dev', 'min_mon_release'),
    ('21.2.0', 'umbrella', '24.0.0-dev', 'too big a jump'),
    # no downgrades
    ('21.2.0', 'umbrella', '20.2.1', 'cannot downgrade major'),
    ('22.0.0-dev+170123.g0123456ab', 'umbrella', '21.2.0', 'cannot downgrade major'),
    # main running a -dev version
    ('23.0.0-dev', 'umbrella', '23.0.0-stream', None),
    ('23.0.0-dev', 'umbrella', '23.1.0', None),
])
def test_check_target_version_from_stable_releases(
        current, min_release, target, error, cephadm_module: CephadmOrchestrator):
    major = int(current.split('.')[0])
    version = f'ceph version {current} (abc) name (stable)'
    maps = {
        # min_mon_release is a number, require_osd_release is a name
        'mon_map': {'min_mon_release': ord(min_release[0]) - ord('a') + 1},
        'osd_map': {'require_osd_release': min_release},
    }
    assert major >= 20
    with mock.patch.object(CephadmOrchestrator, 'version',
                           new_callable=mock.PropertyMock, return_value=version), \
            mock.patch.object(cephadm_module, 'get', side_effect=maps.get):
        result = cephadm_module.upgrade._check_target_version(target)
    if error is None:
        assert result is None
    else:
        assert result is not None and error in result


@pytest.mark.parametrize('text, expected', [
    ('ceph version 22.0.0-dev (abc) vampire (dev)', (22, 0, '22.0.0-dev')),
    ('ceph version 22.0.0-dev+170123.g0123456ab (abc) vampire (dev)', (22, 0, '22.0.0-dev')),
    ('ceph version 23.1.0-rc.1 (abc) whiplash (rc)', (23, 1, '23.1.0-rc.1')),
    ('ceph version 20.2.1 (abc) tentacle (stable)', (20, 2, '20.2.1')),
    # legacy "git describe" suffix of a release before the VERSION file
    ('ceph version 20.2.1-123-gabcdef1 (abc) tentacle (stable)', (20, 2, '20.2.1')),
])
def test_get_current_version(text, expected, cephadm_module: CephadmOrchestrator):
    with mock.patch.object(CephadmOrchestrator, 'version',
                           new_callable=mock.PropertyMock, return_value=text):
        assert cephadm_module.upgrade._get_current_version() == expected


@pytest.mark.parametrize('release, major', [
    ('squid', 19), ('tentacle', 20), ('umbrella', 21),
    ('vampire', 22), ('whiplash', 23),
])
def test_release_name_to_major(release, major):
    from cephadm.utils import ceph_release_to_major
    assert ceph_release_to_major(release) == major


def test_check_target_version_osd_floor(cephadm_module: CephadmOrchestrator):
    # The mons are on umbrella but the OSDs still require tentacle.
    version = 'ceph version 21.2.0 (abc) umbrella (stable)'
    maps = {
        'mon_map': {'min_mon_release': 21},
        'osd_map': {'require_osd_release': 'tentacle'},
    }
    with mock.patch.object(CephadmOrchestrator, 'version',
                           new_callable=mock.PropertyMock, return_value=version), \
            mock.patch.object(cephadm_module, 'get', side_effect=maps.get):
        assert cephadm_module.upgrade._check_target_version('22.0.0-dev') is None
        result = cephadm_module.upgrade._check_target_version('23.0.0-dev')
    assert result is not None and 'require_osd_release' in result


@pytest.mark.parametrize('version, tag', [
    ('18.2.0', 'v18.2.0'),
    ('22.0.0-dev', 'v22.0.0-dev'),
    ('23.1.0-rc.1', 'v23.1.0-rc.1'),
    # an image tag cannot contain "+", so the build metadata follows a "-"
    ('22.0.0-dev+170123.g0123456ab', 'v22.0.0-dev-170123.g0123456ab'),
    ('24.0.0-dev+142.gabcdef1', 'v24.0.0-dev-142.gabcdef1'),
    ('23.1.0+5.gabcdef1', 'v23.1.0-5.gabcdef1'),
])
def test_ceph_version_image_tag(version, tag):
    assert ceph_version_image_tag(version) == tag
    assert re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}', tag)


@mock.patch('cephadm.serve.CephadmServe._run_cephadm', _run_cephadm('{}'))
@mock.patch('cephadm.upgrade.CephadmUpgrade._check_target_version', lambda _, v: None)
def test_upgrade_start_version_with_build_metadata(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            with with_service(cephadm_module, ServiceSpec('mgr', placement=PlacementSpec(count=2)),
                              status_running=True):
                assert wait(cephadm_module, cephadm_module.upgrade_start(
                    None, '22.0.0-dev+170123.g0123456ab')) == (
                        'Initiating upgrade to quay.io/ceph/ceph:v22.0.0-dev-170123.g0123456ab')
                assert wait(cephadm_module, cephadm_module.upgrade_status()).target_image == (
                    'quay.io/ceph/ceph:v22.0.0-dev-170123.g0123456ab')
                wait(cephadm_module, cephadm_module.upgrade_stop())


@mock.patch('cephadm.serve.CephadmServe._get_container_image_info')
def test_upgrade_check_version_with_build_metadata(_get_img_info,
                                                   cephadm_module: CephadmOrchestrator):
    images = []

    def _fake_get_img_info(img_name):
        images.append(img_name)
        # no version in the image: upgrade_check stops after the pull
        return ContainerInspectInfo('image_id', '', 'digest')

    _get_img_info.side_effect = _fake_get_img_info
    wait(cephadm_module, cephadm_module.upgrade_check('', '22.0.0-dev+170123.g0123456ab'))
    assert images == ['quay.io/ceph/ceph:v22.0.0-dev-170123.g0123456ab']


# A suffix that starts with a digit is build information of an old or a
# downstream build. It is not a pre-release, and the version sorts above
# its base release and below the next release.
@pytest.mark.parametrize('text, base, next_release', [
    ('18.2.1-123.el9cp', '18.2.1', '18.2.2'),
    ('19.2.1-329.el9cp', '19.2.1', '19.2.2'),
    ('19.2.3-10-g1234abc', '19.2.3', '19.2.4'),
    ('19.2.1-123-gabcdef1+build.5', '19.2.1', '19.3.0-dev'),
])
def test_suffix_with_digit_is_not_prerelease(text, base, next_release):
    v = CephVersion.parse(text)
    assert not v.is_prerelease
    assert v.pre == ()
    assert str(v) == base
    base_v, next_v = CephVersion.parse(base), CephVersion.parse(next_release)
    assert base_v < v and not v < base_v and not v <= base_v
    assert v < next_v and not next_v < v
    assert v != base_v


def test_suffixes_with_digits_compare_by_number():
    lo = CephVersion.parse('19.2.1-99.el9cp')
    hi = CephVersion.parse('19.2.1-329.el9cp')
    assert lo < hi and not hi < lo


@pytest.mark.parametrize('a, b', [
    ('23.0.0-rc.01', '23.0.0-rc.1'),
    ('23.0.0-rc.001', '23.0.0-rc.1'),
    ('23.0.0-rc.00', '23.0.0-rc.0'),
])
def test_numeric_identifiers_with_leading_zeros(a, b):
    va, vb = CephVersion.parse(a), CephVersion.parse(b)
    # equality, hash and precedence must agree
    assert va == vb
    assert hash(va) == hash(vb)
    assert len({va, vb}) == 1
    assert va <= vb and vb <= va
    assert not va < vb and not vb < va


@pytest.mark.parametrize('text, expected', [
    # valid SemVer is parsed as by parse()
    ('23.0.0-rc.1', (23, 0, 0, ('rc', '1'))),
    ('18.2.1-123.el9cp', (18, 2, 1, ())),
    # otherwise the leading "X.Y[.Z]" numbers, patch 0 if absent
    ('19.2', (19, 2, 0, ())),
    ('19.2.1.1', (19, 2, 1, ())),
    ('20.0.0_x', (20, 0, 0, ())),
    ('19.2.x', (19, 2, 0, ())),
    ('01.2.3', (1, 2, 3, ())),
])
def test_parse_lenient(text, expected):
    v = CephVersion.parse_lenient(text)
    assert (v.major, v.minor, v.patch, v.pre) == expected


@pytest.mark.parametrize('text', ['', 'bogus', 'v19.2.0', '19', 'x.2.0', '.2.0'])
def test_parse_lenient_invalid(text):
    with pytest.raises(ValueError):
        CephVersion.parse_lenient(text)


def _check_target(cephadm_module: CephadmOrchestrator, current: str, target: str):
    major = int(current.split('.')[0])
    maps = {
        'mon_map': {'min_mon_release': major - 1},
        'osd_map': {'require_osd_release': 'a'},
    }
    version = f'ceph version {current} (abc) name (dev)'
    with mock.patch.object(CephadmOrchestrator, 'version',
                           new_callable=mock.PropertyMock, return_value=version), \
            mock.patch.object(cephadm_module, 'get', side_effect=maps.get), \
            mock.patch('cephadm.upgrade.ceph_release_to_major', return_value=major - 1):
        return cephadm_module.upgrade._check_target_version(target)


@pytest.mark.parametrize('current, target', [
    # a release to a pre-release of the same version
    ('23.1.0', '23.1.0-rc.1'),
    ('23.1.0', '23.1.0-dev'),
    # a release to a pre-release of an earlier patch release
    ('23.0.1', '23.0.0-rc.1'),
    # a pre-release to a lower pre-release
    ('23.0.0-stream', '23.0.0-rc.1'),
    ('23.0.0-rc.2', '23.0.0-rc.1'),
    ('23.0.0-rc.1', '23.0.0-dev'),
    # the current version of a development build has build metadata
    ('23.0.0-rc.1+170123.g0123456ab', '23.0.0-dev'),
    ('23.0.0-rc.1+170123.g0123456ab', '23.0.0-dev+170200.g0fedcba98'),
    # old and downstream current versions
    ('19.2.3-10-g1234abc', '19.2.3-rc.1'),
    ('19.2.1-329.el9cp', '19.2.1-rc.1'),
])
def test_check_target_version_refuses_prerelease_downgrade(
        current, target, cephadm_module: CephadmOrchestrator):
    result = _check_target(cephadm_module, current, target)
    assert result is not None
    assert 'cannot downgrade to a pre-release' in result
    assert target in result
    assert str(CephVersion.parse(current)) in result


@pytest.mark.parametrize('current, target', [
    # an earlier patch release that is not a pre-release
    ('20.2.1', '20.2.0'),
    ('23.0.1', '23.0.0'),
    # an upgrade to a higher pre-release
    ('23.0.0-dev', '23.0.0-rc.1'),
    ('23.0.0-rc.1', '23.0.0-stream'),
    ('22.2.0', '23.0.0-rc.1'),
    ('23.1.0', '23.1.1-rc.1'),
    # the same pre-release with other build metadata
    ('23.0.0-dev+170123.g0123456ab', '23.0.0-dev'),
    ('23.0.0-dev+170123.g0123456ab', '23.0.0-dev+170200.g0fedcba98'),
    ('23.0.0-dev+170123.g0123456ab', '23.0.0-rc.1'),
    # old and downstream current versions
    ('19.2.3-10-g1234abc', '19.2.3'),
    ('19.2.3-10-g1234abc', '19.2.4'),
    ('19.2.3-10-g1234abc', '19.2.4-rc.1'),
    ('19.2.1-329.el9cp', '19.2.1'),
    ('19.2.1-329.el9cp', '20.2.0'),
])
def test_check_target_version_allows(current, target, cephadm_module: CephadmOrchestrator):
    assert _check_target(cephadm_module, current, target) is None


def test_check_target_version_earlier_minor(cephadm_module: CephadmOrchestrator):
    result = _check_target(cephadm_module, '23.1.0', '23.0.0-rc.1')
    assert result is not None
    assert 'earlier minor release' in result
    assert '23.1.0' in result and '23.0.0-rc.1' in result


@pytest.mark.parametrize('current, target', [
    # strings that are not SemVer but start with "X.Y", as accepted before
    ('19.2.1', '19.2'),
    ('19.2.1', '19.2.1.1'),
    ('19.2.1', '20.0.0_x'),
    ('19.2.1', '20.2'),
])
def test_check_target_version_lenient_target(
        current, target, cephadm_module: CephadmOrchestrator):
    assert _check_target(cephadm_module, current, target) is None


@pytest.mark.parametrize('target', ['bogus', 'v19.2.0', '19', 'x.2.0', ''])
def test_check_target_version_without_numbers(target, cephadm_module: CephadmOrchestrator):
    result = _check_target(cephadm_module, '19.2.1', target)
    assert result is not None and 'version must be in the form' in result


@pytest.mark.parametrize('text, expected', [
    # downstream and other strings that are not SemVer
    ('ceph version 19.2.1-329.el9cp (abc) squid (stable)', (19, 2, '19.2.1')),
    ('ceph version 18.2.1-123.el9cp (abc) reef (stable)', (18, 2, '18.2.1')),
    ('ceph version 19.2.1.1 (abc) squid (stable)', (19, 2, '19.2.1')),
    ('ceph version 20.0.0_x (abc) tentacle (dev)', (20, 0, '20.0.0')),
    ('ceph version 19.2 (abc) squid (stable)', (19, 2, '19.2.0')),
])
def test_get_current_version_lenient(text, expected, cephadm_module: CephadmOrchestrator):
    with mock.patch.object(CephadmOrchestrator, 'version',
                           new_callable=mock.PropertyMock, return_value=text):
        assert cephadm_module.upgrade._get_current_version() == expected


def test_get_current_version_without_numbers(cephadm_module: CephadmOrchestrator):
    # As before the SemVer change, a version without "X.Y" is an error.
    text = 'ceph version unknown (abc) name (dev)'
    with mock.patch.object(CephadmOrchestrator, 'version',
                           new_callable=mock.PropertyMock, return_value=text):
        with pytest.raises(ValueError):
            cephadm_module.upgrade._get_current_version()


@mock.patch('cephadm.serve.CephadmServe._run_cephadm', _run_cephadm('{}'))
def test_upgrade_ls_skips_prerelease_tags(cephadm_module: CephadmOrchestrator):
    # "ceph orch upgrade ls" lists only X.Y.Z release tags. Pre-release tags
    # and image tags of development builds must not cause an error.
    tags = [
        'v23.0.0-rc.1', 'v23.0.0-stream', 'v23.0.0-dev',
        'v22.0.0-dev-170123.g0123456ab', 'v19.3.0-7462-g565e5c65',
        'v23.1.0', 'v22.2.0', 'v22.1.0', 'v23', 'v22.2', 'latest',
    ]
    with mock.patch('cephadm.upgrade.Registry.get_tags', return_value=tags), \
            mock.patch('cephadm.upgrade.CephadmUpgrade._get_current_version',
                       return_value=(22, 2, '22.2.0')):
        out = cephadm_module.upgrade.upgrade_ls(None, False, False)
    assert out['versions'] == ['23.1.0', '22.2.0']
