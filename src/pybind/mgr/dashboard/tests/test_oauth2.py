import unittest
from unittest.mock import MagicMock, patch

from .. import mgr
from ..services.auth.oauth2 import OAuth2

ISSUER = 'https://idp.example.com/realms/ceph'
END_SESSION = f'{ISSUER}/protocol/openid-connect/logout'


class OAuth2LogoutTest(unittest.TestCase):

    def setUp(self):
        mgr.get_module_option.side_effect = None
        mgr.get_module_option.return_value = ''
        mgr.get_module_option_ex.return_value = 'cephadm'
        patcher = patch('dashboard.services.orchestrator.OrchClient.instance')
        self.orch = MagicMock()
        patcher.start().return_value = self.orch
        self.addCleanup(patcher.stop)
        self.orch.available.return_value = True
        self.orch.services.list.return_value = (
            [{'service_type': 'oauth2-proxy', 'spec': {'oidc_issuer_url': f'{ISSUER}/'}}], 1)

    @patch('dashboard.services.auth.oauth2.requests.get')
    def test_logout_uses_configured_issuer(self, mock_get):
        mock_get.return_value = MagicMock(
            status_code=200, text=f'{{"end_session_endpoint": "{END_SESSION}"}}')

        url = OAuth2.get_logout_redirect_url()

        mock_get.assert_called_once_with(f'{ISSUER}/.well-known/openid-configuration',
                                         timeout=10)
        self.orch.services.list.assert_called_once_with(service_type='oauth2-proxy')
        self.assertEqual(
            url,
            '/oauth2/sign_out?rd=https%3A%2F%2Fidp.example.com%2Frealms%2Fceph'
            '%2Fprotocol%2Fopenid-connect%2Flogout')

    @patch('dashboard.services.auth.oauth2.requests.get')
    def test_logout_uses_issuer_option_without_cephadm(self, mock_get):
        mgr.get_module_option_ex.return_value = 'rook'
        mgr.get_module_option.side_effect = lambda key, default=None: {
            'sso_oauth2_issuer_url': f'{ISSUER}/'}.get(key, default)
        mock_get.return_value = MagicMock(
            status_code=200, text=f'{{"end_session_endpoint": "{END_SESSION}"}}')

        url = OAuth2.get_logout_redirect_url()

        mock_get.assert_called_once_with(f'{ISSUER}/.well-known/openid-configuration',
                                         timeout=10)
        self.orch.services.list.assert_not_called()
        self.assertIn('/oauth2/sign_out?rd=https%3A%2F%2Fidp.example.com', url)

    @patch('dashboard.services.auth.oauth2.requests.get')
    def test_logout_without_oauth2_proxy_skips_idp(self, mock_get):
        self.orch.services.list.return_value = ([], 0)

        self.assertEqual(OAuth2.get_logout_redirect_url(), '/oauth2/sign_out')
        mock_get.assert_not_called()

    @patch('dashboard.services.auth.oauth2.requests.get')
    def test_logout_without_orchestrator_skips_idp(self, mock_get):
        self.orch.available.return_value = False

        self.assertEqual(OAuth2.get_logout_redirect_url(), '/oauth2/sign_out')
        mock_get.assert_not_called()

    @patch('dashboard.services.auth.oauth2.requests.get')
    def test_logout_without_end_session_endpoint(self, mock_get):
        mock_get.return_value = MagicMock(status_code=200, text='{}')

        self.assertEqual(OAuth2.get_logout_redirect_url(), '/oauth2/sign_out')
