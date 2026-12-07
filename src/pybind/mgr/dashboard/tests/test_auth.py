import unittest
from unittest.mock import Mock, patch

from dashboard.services.auth import AuthType

from .. import mgr
from ..controllers.auth import Auth
from ..services.auth import JwtManager
from ..tests import ControllerTestCase

mgr.get_module_option.return_value = JwtManager.JWT_TOKEN_TTL
mgr.get_store.return_value = 'jwt_secret'
mgr.ACCESS_CTRL_DB = Mock()
mgr.ACCESS_CTRL_DB.get_attempt.return_value = 1
mgr.SSO_DB.protocol = AuthType.LOCAL


class JwtManagerTest(unittest.TestCase):

    def test_generate_token_and_decode(self):
        mgr.get_module_option.return_value = JwtManager.JWT_TOKEN_TTL
        mgr.get_store.return_value = 'jwt_secret'

        token = JwtManager.gen_token('my-username')
        self.assertIsInstance(token, str)
        self.assertTrue(token)

        decoded_token = JwtManager.decode_token(token)
        self.assertIsInstance(decoded_token, dict)
        self.assertEqual(decoded_token['iss'], 'ceph-dashboard')
        self.assertEqual(decoded_token['username'], 'my-username')

    def test_gen_token_extra_claims(self):
        mgr.get_module_option.return_value = JwtManager.JWT_TOKEN_TTL
        mgr.get_store.return_value = 'jwt_secret'
        token = JwtManager.gen_token(
            'sso-user',
            extra_claims={'sso': 'oauth2', 'idp': 'https://idp.example', 'roles': ['read-only']}
        )
        decoded = JwtManager.decode_token(token)
        self.assertEqual(decoded['sso'], 'oauth2')
        self.assertEqual(decoded['idp'], 'https://idp.example')
        self.assertEqual(decoded['roles'], ['read-only'])

    def test_tampered_token_rejected(self):
        mgr.get_module_option.return_value = JwtManager.JWT_TOKEN_TTL
        mgr.get_store.return_value = 'jwt_secret'
        token = JwtManager.gen_token('my-username')
        parts = token.split('.')
        forged = f'{parts[0]}.{parts[1]}.{parts[2][:-4]}xxxx'
        from dashboard.exceptions import InvalidTokenError
        with self.assertRaises(InvalidTokenError):
            JwtManager.decode_token(forged)


class AuthTest(ControllerTestCase):

    @classmethod
    def setup_server(cls):
        cls.setup_controllers([Auth])

    def test_request_not_authorized(self):
        self.setup_controllers([Auth], cp_config={'tools.authenticate.on': True})
        self._post('/api/auth/logout')
        self.assertStatus(401)

    @patch('dashboard.controllers.auth.JwtManager.gen_token', Mock(return_value='my-token'))
    @patch('dashboard.mgr.get', Mock(return_value={
        'config': {
            'fsid': '943949f0-ce37-47ca-a33c-3413d46ee9ec'
        }
    }))
    @patch('dashboard.controllers.auth.AuthManager.authenticate', Mock(return_value={
        'permissions': {'rgw': ['read']},
        'pwdExpirationDate': 1000000,
        'pwdUpdateRequired': False
    }))
    def test_login(self):
        self._post('/api/auth', {'username': 'my-user', 'password': 'my-pass'})
        self.assertStatus(201)
        self.assertJsonBody({
            'token': 'my-token',
            'username': 'my-user',
            'permissions': {'rgw': ['read']},
            'pwdExpirationDate': 1000000,
            'sso': False,
            'pwdUpdateRequired': False
        })

    @patch('dashboard.controllers.auth.JwtManager', Mock())
    def test_logout(self):
        self._post('/api/auth/logout')
        self.assertStatus(200)
        self.assertJsonBody({
            'redirect_url': '#/login',
            'protocol': 'local'
        })
