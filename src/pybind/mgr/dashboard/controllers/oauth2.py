import cherrypy

from dashboard.exceptions import DashboardException
from dashboard.services.auth.oauth2 import OAuth2
from dashboard.services.auth.oidc import TokenError

from .. import mgr
from . import ControllerAuthMixin, Endpoint, RESTController, Router


@Router('/auth/oauth2', secure=False)
class Oauth2(RESTController, ControllerAuthMixin):

    @Endpoint(json_response=False, version=None)
    def login(self, retry=None):
        if not OAuth2.enabled():
            raise DashboardException(500, msg='Failed to login: SSO OAuth2 is not enabled')

        id_token = OAuth2.get_id_token(cherrypy.request)
        if not id_token:
            raise cherrypy.HTTPError(401, 'Missing identity token')

        access_token = OAuth2.get_access_token(cherrypy.request)
        try:
            session_token = OAuth2.verify_and_login(id_token, access_token)
        except TokenError as exc:
            if exc.reason == 'expired':
                # Refresh via oauth2-proxy; retry=1 stops redirect loops.
                if str(retry) == '1':
                    raise cherrypy.HTTPError(
                        401, 'Your session has expired. Please log in again.'
                    ) from exc
                raise cherrypy.HTTPRedirect(OAuth2.get_oauth2_start_url(retry=True)) from exc
            raise

        url_prefix = 'https' if mgr.get_localized_module_option('ssl') else 'http'
        self._set_token_cookie(url_prefix, session_token)
        raise cherrypy.HTTPRedirect(OAuth2.get_login_redirect_url())

    @Endpoint(json_response=False, version=None)
    def logout(self):
        if not OAuth2.enabled():
            raise DashboardException(500, msg='Failed to logout: SSO OAuth2 is not enabled')

        id_token = OAuth2.get_id_token(cherrypy.request)
        raise cherrypy.HTTPRedirect(OAuth2.get_logout_redirect_url(id_token))
