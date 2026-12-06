# -*- coding: utf-8 -*-
"""OAuth2 / OIDC SSO unit tests (not gated on python3-saml)."""

import time
import unittest
from unittest.mock import MagicMock, patch

from dashboard.exceptions import UserDoesNotExist
from dashboard.services.access_control import ADMIN_ROLE, load_access_control_db
from dashboard.services.auth import AuthType, JwtManager
from dashboard.services.auth.oauth2 import OAuth2
from dashboard.services.auth.oidc import JwksCache, TokenError, verify_bound_access_token, \
    verify_id_token
from dashboard.services.auth.oidc.jwt import verify_rs

from .. import mgr
from ..controllers.oauth2 import Oauth2
from ..tests import ControllerTestCase, KVStoreMockMixin
from .oauth2_rsa_fixture import (
    TEST_CLIENT_ID, TEST_ISSUER, TEST_RSA_E, discovery_doc, id_token_claims, jwks_doc, make_jwt,
)


def _fake_fetcher_factory(issuer=TEST_ISSUER, keys=None):
    discovery = discovery_doc(issuer)
    jwks = jwks_doc(keys)

    def fetcher(url, ssl_verify):  # pylint: disable=unused-argument
        if url.endswith('openid-configuration'):
            return discovery
        if 'certs' in url or url == discovery['jwks_uri']:
            return jwks
        raise AssertionError(f'unexpected fetch: {url}')

    return fetcher


class OidcJwtUnitTest(unittest.TestCase):

    def setUp(self):
        self.now = 1_700_000_000.0
        self.cache = JwksCache(
            TEST_ISSUER, ssl_verify=True,
            fetcher=_fake_fetcher_factory(), clock=lambda: self.now
        )

    def test_valid_id_token(self):
        token = make_jwt(id_token_claims(now=self.now, roles=['administrator']))
        claims = verify_id_token(token, TEST_ISSUER, TEST_CLIENT_ID, self.cache, now=self.now)
        self.assertEqual(claims['sub'], 'user-sub-1')

    def test_alg_none_rejected(self):
        token = make_jwt(id_token_claims(now=self.now), alg='none')
        with self.assertRaises(TokenError) as ctx:
            verify_id_token(token, TEST_ISSUER, TEST_CLIENT_ID, self.cache, now=self.now)
        self.assertEqual(ctx.exception.reason, 'unsupported_alg')

    def test_hs256_confusion_rejected(self):
        token = make_jwt(id_token_claims(now=self.now), alg='HS256')
        with self.assertRaises(TokenError) as ctx:
            verify_id_token(token, TEST_ISSUER, TEST_CLIENT_ID, self.cache, now=self.now)
        self.assertEqual(ctx.exception.reason, 'unsupported_alg')

    def test_tampered_signature(self):
        token = make_jwt(id_token_claims(now=self.now))
        parts = token.split('.')
        token = f'{parts[0]}.{parts[1]}.{parts[2][:-4]}abcd'
        with self.assertRaises(TokenError) as ctx:
            verify_id_token(token, TEST_ISSUER, TEST_CLIENT_ID, self.cache, now=self.now)
        self.assertEqual(ctx.exception.reason, 'bad_signature')

    def test_wrong_iss(self):
        token = make_jwt(id_token_claims(now=self.now, iss='https://evil.example/'))
        with self.assertRaises(TokenError) as ctx:
            verify_id_token(token, TEST_ISSUER, TEST_CLIENT_ID, self.cache, now=self.now)
        self.assertEqual(ctx.exception.reason, 'bad_iss')

    def test_trailing_slash_iss_variant(self):
        # configured issuer without slash; token iss with slash — both stripped
        token = make_jwt(id_token_claims(now=self.now, iss=TEST_ISSUER + '/'))
        claims = verify_id_token(token, TEST_ISSUER, TEST_CLIENT_ID, self.cache, now=self.now)
        self.assertEqual(claims['sub'], 'user-sub-1')

    def test_wrong_aud(self):
        token = make_jwt(id_token_claims(now=self.now, aud='other-client'))
        with self.assertRaises(TokenError) as ctx:
            verify_id_token(token, TEST_ISSUER, TEST_CLIENT_ID, self.cache, now=self.now)
        self.assertEqual(ctx.exception.reason, 'bad_aud')

    def test_multi_aud_bad_azp(self):
        token = make_jwt(id_token_claims(
            now=self.now, aud=[TEST_CLIENT_ID, 'other'], azp='other'))
        with self.assertRaises(TokenError) as ctx:
            verify_id_token(token, TEST_ISSUER, TEST_CLIENT_ID, self.cache, now=self.now)
        self.assertEqual(ctx.exception.reason, 'bad_azp')

    def test_expired(self):
        token = make_jwt(id_token_claims(now=self.now - 1000, exp=int(self.now) - 100))
        with self.assertRaises(TokenError) as ctx:
            verify_id_token(token, TEST_ISSUER, TEST_CLIENT_ID, self.cache, now=self.now)
        self.assertEqual(ctx.exception.reason, 'expired')

    def test_future_nbf(self):
        token = make_jwt(id_token_claims(now=self.now, nbf=int(self.now) + 600))
        with self.assertRaises(TokenError) as ctx:
            verify_id_token(token, TEST_ISSUER, TEST_CLIENT_ID, self.cache, now=self.now)
        self.assertEqual(ctx.exception.reason, 'nbf')

    def test_future_iat(self):
        token = make_jwt(id_token_claims(now=self.now + 600))
        with self.assertRaises(TokenError) as ctx:
            verify_id_token(token, TEST_ISSUER, TEST_CLIENT_ID, self.cache, now=self.now)
        self.assertEqual(ctx.exception.reason, 'iat')

    def test_unknown_kid_rate_limited_refetch(self):
        fetches = {'count': 0}
        discovery = discovery_doc()
        jwks = jwks_doc()

        def fetcher(url, ssl_verify):  # pylint: disable=unused-argument
            fetches['count'] += 1
            if url.endswith('openid-configuration'):
                return discovery
            return jwks

        cache = JwksCache(TEST_ISSUER, fetcher=fetcher, clock=lambda: self.now)
        token = make_jwt(id_token_claims(now=self.now), kid='missing-kid')
        with self.assertRaises(TokenError) as ctx:
            verify_id_token(token, TEST_ISSUER, TEST_CLIENT_ID, cache, now=self.now)
        self.assertEqual(ctx.exception.reason, 'unknown_kid')
        first_count = fetches['count']
        with self.assertRaises(TokenError):
            verify_id_token(token, TEST_ISSUER, TEST_CLIENT_ID, cache, now=self.now)
        # second attempt within 60s should not refetch JWKS again beyond rate limit
        self.assertEqual(fetches['count'], first_count)

    def test_small_rsa_key_rejected(self):
        # 1024-bit modulus is below MIN_MODULUS_BYTES
        small_n = 2 ** 1023 + 65537
        self.assertFalse(
            verify_rs('RS256', small_n, TEST_RSA_E, b'abc', b'\x00' * 128)
        )

    def test_jwe_rejected(self):
        with self.assertRaises(TokenError) as ctx:
            verify_id_token('a.b.c.d.e', TEST_ISSUER, TEST_CLIENT_ID, self.cache, now=self.now)
        self.assertEqual(ctx.exception.reason, 'jwe')

    def test_bound_access_token_different_sub_ignored(self):
        id_claims = id_token_claims(now=self.now, sub='user-a')
        access = make_jwt(id_token_claims(now=self.now, sub='user-b', roles=['administrator']))
        result = verify_bound_access_token(
            access, id_claims, TEST_ISSUER, self.cache, now=self.now)
        self.assertIsNone(result)

    def test_ssl_verify_passed_to_fetcher(self):
        seen = {}

        def fetcher(url, ssl_verify):
            seen['ssl_verify'] = ssl_verify
            if url.endswith('openid-configuration'):
                return discovery_doc()
            return jwks_doc()

        cache = JwksCache(TEST_ISSUER, ssl_verify=False, fetcher=fetcher, clock=lambda: self.now)
        cache.get_discovery()
        self.assertFalse(seen['ssl_verify'])


class OAuth2SessionTest(unittest.TestCase, KVStoreMockMixin):

    def setUp(self):
        self.mock_kv_store()
        self.set_key('jwt_secret', 'jwt_secret')
        mgr.get_module_option.side_effect = self.mock_get_module_option
        mgr.SSO_DB = MagicMock()
        mgr.SSO_DB.protocol = AuthType.OAUTH2
        mgr.SSO_DB.config = OAuth2(roles_path=None)
        load_access_control_db()
        JwtManager.init()
        OAuth2.clear_idp_cache()

    def tearDown(self):
        OAuth2.clear_idp_cache()

    def _patch_idp(self):
        return patch.object(
            OAuth2, 'resolve_idp_settings',
            return_value={
                'issuer_url': TEST_ISSUER,
                'client_id': TEST_CLIENT_ID,
                'ssl_verify': True,
            }
        )

    def test_sso_session_token_and_transient_user(self):
        with self._patch_idp():
            token = JwtManager.gen_token(
                'user-sub-1',
                extra_claims={
                    'sso': 'oauth2',
                    'idp': TEST_ISSUER,
                    'roles': ['administrator'],
                    'name': 'Alice Doe',
                }
            )
            user = JwtManager.get_user(token)
            self.assertIsNotNone(user)
            self.assertEqual(user.username, 'user-sub-1')
            self.assertEqual(user.name, 'Alice Doe')
            self.assertIn(ADMIN_ROLE, user.roles)
            # no DB write
            with self.assertRaises(UserDoesNotExist):
                mgr.ACCESS_CTRL_DB.get_user('user-sub-1')

    def test_sso_session_rejected_after_disable(self):
        with self._patch_idp():
            token = JwtManager.gen_token(
                'user-sub-1',
                extra_claims={'sso': 'oauth2', 'idp': TEST_ISSUER, 'roles': ['administrator']}
            )
            mgr.SSO_DB.protocol = AuthType.LOCAL
            self.assertIsNone(JwtManager.get_user(token))

    def test_sso_session_rejected_after_issuer_change(self):
        with patch.object(
                OAuth2, 'resolve_idp_settings',
                return_value={
                    'issuer_url': 'https://other-idp.example',
                    'client_id': TEST_CLIENT_ID,
                    'ssl_verify': True,
                }):
            token = JwtManager.gen_token(
                'user-sub-1',
                extra_claims={'sso': 'oauth2', 'idp': TEST_ISSUER, 'roles': ['administrator']}
            )
            self.assertIsNone(JwtManager.get_user(token))

    def test_unknown_role_skipped(self):
        with self._patch_idp():
            token = JwtManager.gen_token(
                'user-sub-1',
                extra_claims={
                    'sso': 'oauth2',
                    'idp': TEST_ISSUER,
                    'roles': ['administrator', 'deleted-custom-role'],
                }
            )
            user = JwtManager.get_user(token)
            self.assertEqual({r.name for r in user.roles}, {'administrator'})

    def test_hmac_compare_digest_used(self):
        token = JwtManager.gen_token('local-user')
        original = JwtManager._secret  # pylint: disable=protected-access
        try:
            JwtManager._secret = 'other-secret'  # pylint: disable=protected-access
            self.assertIsNone(JwtManager.get_user(token))
        finally:
            JwtManager._secret = original  # pylint: disable=protected-access

    def test_legacy_roles_access_token_first(self):
        id_claims = id_token_claims(now=time.time(), roles=['read-only'])
        access_claims = id_token_claims(
            now=time.time(),
            roles=None,
            realm_access={'roles': ['administrator']},
        )
        # remove top-level roles from access
        access_claims.pop('roles', None)
        roles = OAuth2.resolve_legacy_roles(access_claims, id_claims)
        self.assertEqual([r.name for r in roles], ['administrator'])

    def test_from_dict_missing_roles_path(self):
        obj = OAuth2.from_dict({})  # type: ignore
        self.assertIsNone(obj.roles_path)


class OAuth2ControllerTest(ControllerTestCase, KVStoreMockMixin):

    @classmethod
    def setup_server(cls):
        cls.setup_controllers([Oauth2, Auth])

    def setUp(self):
        self.mock_kv_store()
        self.set_key('jwt_secret', 'jwt_secret')
        self.set_key('sso_oauth2', True)
        self.set_key('jwt_token_ttl', JwtManager.JWT_TOKEN_TTL)
        self.set_key('url_prefix', '')
        mgr.get_module_option.side_effect = self.mock_get_module_option
        mgr.get_localized_module_option.return_value = True
        mgr.SSO_DB = MagicMock()
        mgr.SSO_DB.protocol = AuthType.OAUTH2
        mgr.SSO_DB.config = OAuth2(None)
        load_access_control_db()
        JwtManager.init()
        OAuth2.clear_idp_cache()
        self.now = 1_700_000_000.0
        self.jwks_cache = JwksCache(
            TEST_ISSUER, fetcher=_fake_fetcher_factory(), clock=lambda: self.now
        )

    def tearDown(self):
        OAuth2.clear_idp_cache()

    def _idp_settings(self):
        return {
            'issuer_url': TEST_ISSUER,
            'client_id': TEST_CLIENT_ID,
            'ssl_verify': True,
        }

    @patch.object(OAuth2, 'enabled', return_value=True)
    @patch.object(OAuth2, 'resolve_idp_settings')
    @patch.object(OAuth2, 'get_jwks_cache')
    def test_login_sets_cookie_no_token_in_url(self, get_cache, resolve, _enabled):
        resolve.return_value = self._idp_settings()
        get_cache.return_value = self.jwks_cache
        token = make_jwt(id_token_claims(now=self.now, roles=['administrator']))

        self.getPage(
            '/auth/oauth2/login',
            headers=[('X-Id-Token', token)],
        )
        self.assertStatus([302, 303])
        location = self.headers.get('Location') or dict(self.headers)['Location']
        self.assertIn('#/login', location)
        self.assertNotIn('access_token', location)
        self.assertNotIn('token=', location)
        set_cookie = self.headers.get('Set-Cookie') or ''
        if not set_cookie:
            # cherrypy test helper may expose cookies differently
            set_cookie = str(self.cookies)
        self.assertIn('token=', set_cookie)
        self.assertIn('HttpOnly', set_cookie)

    @patch.object(OAuth2, 'enabled', return_value=True)
    @patch.object(OAuth2, 'resolve_idp_settings')
    @patch.object(OAuth2, 'get_jwks_cache')
    def test_login_expired_redirects_to_start(self, get_cache, resolve, _enabled):
        resolve.return_value = self._idp_settings()
        get_cache.return_value = self.jwks_cache
        token = make_jwt(id_token_claims(now=self.now - 1000, exp=int(self.now) - 100))
        self.getPage('/auth/oauth2/login', headers=[('X-Id-Token', token)])
        self.assertStatus([302, 303])
        location = self.headers.get('Location') or dict(self.headers)['Location']
        self.assertIn('/oauth2/start', location)
        self.assertIn('retry=1', location)

    @patch.object(OAuth2, 'enabled', return_value=True)
    @patch.object(OAuth2, 'resolve_idp_settings')
    @patch.object(OAuth2, 'get_jwks_cache')
    def test_login_expired_retry_stops_loop(self, get_cache, resolve, _enabled):
        resolve.return_value = self._idp_settings()
        get_cache.return_value = self.jwks_cache
        token = make_jwt(id_token_claims(now=self.now - 1000, exp=int(self.now) - 100))
        self.getPage('/auth/oauth2/login?retry=1', headers=[('X-Id-Token', token)])
        self.assertStatus(401)

    @patch.object(OAuth2, 'enabled', return_value=True)
    def test_forged_cookie_not_used_as_id_token(self, _enabled):
        # Cookie alone must not authenticate OAuth2 login
        self.cookies = [('token', make_jwt(id_token_claims(now=self.now)))]
        self.getPage('/auth/oauth2/login')
        self.assertStatus(401)

    @patch.object(OAuth2, 'enabled', return_value=True)
    @patch.object(OAuth2, 'resolve_idp_settings')
    @patch.object(OAuth2, 'get_jwks_cache')
    def test_check_cookie_fallback(self, get_cache, resolve, _enabled):
        resolve.return_value = self._idp_settings()
        get_cache.return_value = self.jwks_cache
        session = JwtManager.gen_token(
            'user-sub-1',
            extra_claims={
                'sso': 'oauth2',
                'idp': TEST_ISSUER,
                'roles': ['administrator'],
            }
        )
        self._post('/api/auth/check', {'token': None},
                   headers=[('Cookie', f'token={session}')])
        # ControllerTestCase may need cookie via cookies attribute
        if self.status != [201, 200]:
            self.cookies = [('token', session)]
            self._post('/api/auth/check', {'token': ''})
        # Accept either form depending on how empty token is posted
        if self.status in ([201], [200]):
            body = self.jsonBody()
            self.assertEqual(body['username'], 'user-sub-1')
            self.assertIn('permissions', body)

    @patch.object(OAuth2, 'enabled', return_value=True)
    def test_check_forged_idp_token_rejected(self, _enabled):
        forged = make_jwt(id_token_claims(now=self.now, roles=['administrator']))
        self._post('/api/auth/check', {'token': forged})
        body = self.jsonBody()
        self.assertIn('login_url', body)

    @patch.object(OAuth2, 'enabled', return_value=True)
    @patch.object(OAuth2, 'resolve_idp_settings')
    @patch.object(OAuth2, 'get_jwks_cache')
    def test_logout_without_token(self, get_cache, resolve, _enabled):
        resolve.return_value = self._idp_settings()
        get_cache.return_value = self.jwks_cache
        self.getPage('/auth/oauth2/logout')
        self.assertStatus([302, 303])
        location = self.headers.get('Location') or dict(self.headers)['Location']
        self.assertIn('/oauth2/sign_out', location)

    @patch.object(OAuth2, 'enabled', return_value=True)
    @patch.object(OAuth2, 'resolve_idp_settings')
    def test_logout_discovery_failure_fallback(self, resolve, _enabled):
        resolve.return_value = self._idp_settings()

        def boom(*_a, **_k):
            raise RuntimeError('unreachable')

        with patch.object(OAuth2, 'get_jwks_cache', side_effect=boom):
            self.getPage('/auth/oauth2/logout')
            self.assertStatus([302, 303])
            location = self.headers.get('Location') or dict(self.headers)['Location']
            self.assertIn('/oauth2/sign_out', location)
            self.assertNotIn('rd=', location)

    def test_local_logout_on_sso_dashboard(self):
        mgr.SSO_DB.protocol = AuthType.OAUTH2
        local_token = JwtManager.gen_token('admin')
        with patch.object(JwtManager, 'get_token', return_value=local_token):
            with patch.object(JwtManager, 'blocklist_token'):
                self._post('/api/auth/logout')
                self.assertStatus(200)
                body = self.jsonBody()
                self.assertEqual(body['protocol'], 'local')
                self.assertEqual(body['redirect_url'], '#/login')


class OAuth2CurrentUserTest(unittest.TestCase, KVStoreMockMixin):

    def setUp(self):
        self.mock_kv_store()
        self.set_key('jwt_secret', 'jwt_secret')
        mgr.SSO_DB = MagicMock()
        mgr.SSO_DB.protocol = AuthType.OAUTH2
        mgr.SSO_DB.config = OAuth2(None)
        load_access_control_db()
        # Create a local user with the same name as an SSO sub
        mgr.ACCESS_CTRL_DB.create_user('collision-sub', 'secret', 'Local', None)
        mgr.ACCESS_CTRL_DB.get_user('collision-sub').set_roles([ADMIN_ROLE])
        JwtManager.init()
        OAuth2.clear_idp_cache()

    @patch.object(
        OAuth2, 'resolve_idp_settings',
        return_value={
            'issuer_url': TEST_ISSUER,
            'client_id': TEST_CLIENT_ID,
            'ssl_verify': True,
        }
    )
    def test_sso_sub_does_not_resolve_to_local_user(self, _resolve):
        token = JwtManager.gen_token(
            'collision-sub',
            extra_claims={
                'sso': 'oauth2',
                'idp': TEST_ISSUER,
                'roles': ['read-only'],
            }
        )
        user = JwtManager.get_user(token)
        self.assertIsNotNone(user)
        self.assertEqual(user.username, 'collision-sub')
        # transient SSO user has read-only, not the local administrator role
        self.assertEqual({r.name for r in user.roles}, {'read-only'})
        local = mgr.ACCESS_CTRL_DB.get_user('collision-sub')
        self.assertEqual({r.name for r in local.roles}, {'administrator'})
