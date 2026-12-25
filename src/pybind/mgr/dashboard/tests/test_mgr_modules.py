# -*- coding: utf-8 -*-

from unittest.mock import patch

from .. import mgr
from ..controllers.mgr_modules import MgrModules
from ..tests import ControllerTestCase

MGR_MAP = {
    'available_modules': [
        {'name': 'telemetry', 'module_options': {}},
        {'name': 'selftest', 'module_options': {}}
    ]
}


class MgrModulesTest(ControllerTestCase):
    URL = '/api/mgr/module'

    @classmethod
    def setup_server(cls):
        cls.setup_controllers([MgrModules])

    def setUp(self):
        super().setUp()
        mgr_get = patch.object(mgr, 'get', return_value=MGR_MAP)
        mgr_get.start()
        self.addCleanup(mgr_get.stop)

        send_command = patch(
            'dashboard.controllers.mgr_modules.CephService.send_command')
        self.send_command = send_command.start()
        self.addCleanup(send_command.stop)

    def test_get_available_module(self):
        self._get(f'{self.URL}/telemetry')
        self.assertStatus(200)
        self.assertJsonBody({})

    def test_missing_module_returns_404(self):
        self._get(f'{self.URL}/cephadm')
        self.assertStatus(404)
        self.assertIn("Module 'cephadm' not found", self.json_body()['detail'])

        self._get(f'{self.URL}/cephadm/options')
        self.assertStatus(404)

        self._put(f'{self.URL}/cephadm', {'config': {}})
        self.assertStatus(404)

    def test_enable_disable_missing_module_returns_404(self):
        for action in ('enable', 'disable'):
            with self.subTest(action=action):
                self._post(f'{self.URL}/cephadm/{action}')
                self.assertStatus(404)
        self.send_command.assert_not_called()

    def test_ignored_module_returns_404(self):
        self._get(f'{self.URL}/selftest')
        self.assertStatus(404)
