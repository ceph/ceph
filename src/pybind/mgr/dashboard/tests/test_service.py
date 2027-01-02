# -*- coding: utf-8 -*-
from unittest import mock

from ..controllers._version import APIVersion
from ..controllers.service import Service
from ..services.orchestrator import ServiceManager
from ..tests import ControllerTestCase, patch_orch


def _fake_service(service_name):
    svc = mock.Mock()
    svc.to_dict.return_value = {
        'service_name': service_name,
        'service_type': service_name.split('.')[0],
        'status': {'running': 1, 'size': 1},
    }
    return svc


def _service_manager(service_names):
    api = mock.Mock()
    api.describe_service.return_value = mock.Mock(
        result=[_fake_service(name) for name in service_names])
    return ServiceManager(api)


def test_list_excludes_service_types_before_pagination():
    # 15 services total, 4 of which should be excluded by type.
    names = ['mon', 'mgr', 'crash', 'agent'] + [f'rgw.{i}' for i in range(11)]
    manager = _service_manager(names)

    services, count = manager.list(
        limit=10, exclude_service_types=['mon', 'mgr', 'crash', 'agent'])

    # Count reflects the filtered total (15 - 4), so pagination stays consistent.
    assert count == 11
    # A full page is returned and none of the excluded service types appear.
    assert len(services) == 10
    returned = {svc['service_type'] for svc in services}
    assert returned.isdisjoint({'mon', 'mgr', 'crash', 'agent'})


def test_list_without_exclude_keeps_all_services():
    manager = _service_manager(['mon', 'rgw.a', 'rgw.b'])

    services, count = manager.list(limit=10)

    assert count == 3
    assert len(services) == 3


class ServiceControllerTest(ControllerTestCase):

    URL_SERVICE = '/api/service'

    @classmethod
    def setup_server(cls):
        cls.setup_controllers([Service])

    @mock.patch('dashboard.controllers.service.CertificateService'
                '.enrich_services_with_certificates')
    @mock.patch('dashboard.controllers.service.CertificateService.fetch_all_certificates')
    def test_list_forwards_exclude_service_types(self, _fetch_mock, _enrich_mock):
        services = [{'service_name': 'rgw.a'}, {'service_name': 'rgw.b'}]
        with patch_orch(True) as fake_client:
            fake_client.services.list.return_value = (services, 11)

            self._get(f'{self.URL_SERVICE}?exclude_service_types=mon,mgr,crash,agent',
                      version=APIVersion(2, 0))

            self.assertStatus(200)
            # Count comes from the backend (filtered) total, not the page length.
            self.assertHeader('X-Total-Count', '11')
            fake_client.services.list.assert_called_once_with(
                service_name=None, offset=0, limit=5, search='',
                sort='+service_name', exclude_service_types=['mon', 'mgr', 'crash', 'agent'])

    @mock.patch('dashboard.controllers.service.CertificateService'
                '.enrich_services_with_certificates')
    @mock.patch('dashboard.controllers.service.CertificateService.fetch_all_certificates')
    def test_list_without_exclude_service_types(self, _fetch_mock, _enrich_mock):
        with patch_orch(True) as fake_client:
            fake_client.services.list.return_value = ([], 0)

            self._get(f'{self.URL_SERVICE}', version=APIVersion(2, 0))

            self.assertStatus(200)
            fake_client.services.list.assert_called_once_with(
                service_name=None, offset=0, limit=5, search='',
                sort='+service_name', exclude_service_types=None)
