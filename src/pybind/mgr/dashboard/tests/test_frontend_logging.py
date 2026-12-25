import json
import logging
from unittest import mock

from .. import mgr
from ..controllers.frontend_logging import (MAX_BODY_SIZE, MAX_MESSAGE_LENGTH,
                                            MAX_STACK_LENGTH, MAX_URL_LENGTH,
                                            FrontendLogging)
from ..tests import ControllerTestCase

# setup_controllers() replaces _cp_config, so capture the real one at import time
ROUTER_CONFIG = dict(FrontendLogging._cp_config)  # pylint: disable=protected-access

URL = '/test/ui-api/logging/js-error'


class FrontendLoggingAnonymousTest(ControllerTestCase):
    @classmethod
    def setup_server(cls):
        cls.setup_controllers([FrontendLogging], '/test', cp_config=ROUTER_CONFIG)

    def test_js_error_requires_authentication(self):
        with mock.patch.object(mgr, 'get_module_option', return_value=''):
            self._post(URL, {'url': 'u', 'message': 'm'})
        self.assertStatus(401)

    def test_js_error_oversized_body_is_rejected(self):
        body = json.dumps({'url': 'u', 'message': 'm' * MAX_BODY_SIZE})
        self.getPage(URL, method='POST', body=body.encode(),
                     headers=[('Content-Type', 'application/json'),
                              ('Content-Length', str(len(body)))])
        self.assertStatus(413)


class FrontendLoggingTest(ControllerTestCase):
    @classmethod
    def setup_server(cls):
        cls.setup_controllers([FrontendLogging], '/test',
                              cp_config={**ROUTER_CONFIG, 'tools.authenticate.on': False})

    def test_js_error_logged_fields_are_truncated(self):
        payload = {
            'url': 'u' * (MAX_URL_LENGTH * 2),
            'message': 'm' * (MAX_MESSAGE_LENGTH * 2),
            'stack': 's' * (MAX_STACK_LENGTH * 2),
        }
        with self.assertLogs('dashboard.controllers.frontend_logging',
                             level=logging.ERROR) as logs:
            self._post(URL, payload)
        self.assertStatus(200)
        url, message, stack = logs.records[0].args
        self.assertEqual(len(url), MAX_URL_LENGTH)
        self.assertEqual(len(message), MAX_MESSAGE_LENGTH)
        self.assertEqual(len(stack), MAX_STACK_LENGTH)

    def test_js_error_without_stack(self):
        with self.assertLogs('dashboard.controllers.frontend_logging',
                             level=logging.ERROR) as logs:
            self._post(URL, {'url': 'u', 'message': 'm'})
        self.assertStatus(200)
        self.assertIsNone(logs.records[0].args[2])
