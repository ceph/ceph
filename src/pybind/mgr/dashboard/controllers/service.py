from typing import Dict, List, Optional

import cherrypy
from ceph.deployment.service_spec import ServiceSpec

from ..security import Scope
from ..services.certificate import CertificateService
from ..services.exception import handle_custom_error, handle_orchestrator_error
from ..services.orchestrator import OrchClient, OrchFeature
from . import APIDoc, APIRouter, CreatePermission, DeletePermission, Endpoint, \
    EndpointDoc, Param, ReadPermission, RESTController, Task, UpdatePermission
from ._version import APIVersion
from .orchestrator import raise_if_no_orchestrator


def service_task(name, metadata, wait_for=2.0):
    return Task("service/{}".format(name), metadata, wait_for)


@APIRouter('/service', Scope.HOSTS)
@APIDoc("Service Management API", "Service")
class Service(RESTController):

    @Endpoint()
    @ReadPermission
    def known_types(self) -> List[str]:
        """
        Get a list of known service types, e.g. 'alertmanager',
        'node-exporter', 'osd' or 'rgw'.
        """
        return ServiceSpec.KNOWN_SERVICE_TYPES

    @raise_if_no_orchestrator([OrchFeature.SERVICE_LIST])
    @EndpointDoc(
        "List services known to the orchestrator",
        parameters={
            "service_name": Param(str, "Filter by service name", True, None),
            "offset": Param(int, "Pagination offset", True, 0),
            "limit": Param(int, "Number of services per page", True, 5),
            "search": Param(str, "Filter services by search term", True, ''),
            "sort": Param(str, "Sort specifier, e.g. '+service_name'", True, '+service_name'),
            "exclude_service_types": Param(
                str,
                "Service types to exclude (e.g. mon,mgr,crash,agent)",
                True, None),
        }
    )
    @RESTController.MethodMap(version=APIVersion(2, 0))  # type: ignore
    def list(self, service_name: Optional[str] = None, offset: int = 0, limit: int = 5,
             search: str = '', sort: str = '+service_name',
             exclude_service_types: Optional[str] = None) -> List[dict]:
        orch = OrchClient.instance()
        # Comma-separated service types to exclude before pagination so that the
        # page size and total count stay consistent (e.g. the Expand Cluster
        # wizard excludes mon, mgr, crash and agent).
        excluded = exclude_service_types.split(',') if exclude_service_types else None
        services, count = orch.services.list(service_name=service_name, offset=int(offset),
                                             limit=int(limit), search=search, sort=sort,
                                             exclude_service_types=excluded)

        # Get all certificates and enrich services with certificate status
        cert_ls_data = CertificateService.fetch_all_certificates(orch)
        CertificateService.enrich_services_with_certificates(orch, services, cert_ls_data)

        cherrypy.response.headers['X-Total-Count'] = str(count)
        return services

    @raise_if_no_orchestrator([OrchFeature.SERVICE_LIST])
    def get(self, service_name: str) -> List[dict]:
        orch = OrchClient.instance()
        services = orch.services.get(service_name)
        if not services:
            raise cherrypy.HTTPError(404, 'Service {} not found'.format(service_name))

        service = services[0].to_json()

        # Get all certificates and enrich single service
        cert_ls_data = CertificateService.fetch_all_certificates(orch)
        CertificateService.enrich_services_with_certificates(orch, [service], cert_ls_data)

        return service

    @RESTController.Resource('GET')
    @raise_if_no_orchestrator([OrchFeature.DAEMON_LIST])
    def daemons(self, service_name: str) -> List[dict]:
        orch = OrchClient.instance()
        daemons = orch.services.list_daemons(service_name=service_name)
        return [d.to_dict() for d in daemons]

    @CreatePermission
    @handle_custom_error('service', exceptions=(ValueError, TypeError))
    @raise_if_no_orchestrator([OrchFeature.SERVICE_CREATE])
    @handle_orchestrator_error('service')
    @service_task('create', {'service_name': '{service_name}'})
    def create(self, service_spec: Dict, service_name: str):  # pylint: disable=W0613
        """
        :param service_spec: The service specification as JSON.
        :param service_name: The service name, e.g. 'alertmanager'.
        :return: None
        """

        if service_spec.get('service_type') not in ServiceSpec.REQUIRES_SERVICE_ID:
            service_spec.pop('service_id', None)
        OrchClient.instance().services.apply(service_spec, no_overwrite=True)

    @UpdatePermission
    @handle_custom_error('service', exceptions=(ValueError, TypeError))
    @raise_if_no_orchestrator([OrchFeature.SERVICE_CREATE])
    @handle_orchestrator_error('service')
    @service_task('edit', {'service_name': '{service_name}'})
    def set(self, service_spec: Dict, service_name: str):  # pylint: disable=W0613
        """
        :param service_spec: The service specification as JSON.
        :param service_name: The service name, e.g. 'alertmanager'.
        :return: None
        """

        OrchClient.instance().services.apply(service_spec, no_overwrite=False)

    @DeletePermission
    @raise_if_no_orchestrator([OrchFeature.SERVICE_DELETE])
    @handle_orchestrator_error('service')
    @service_task('delete', {'service_name': '{service_name}'})
    def delete(self, service_name: str):
        """
        :param service_name: The service name, e.g. 'mds' or 'crash.foo'.
        :return: None
        """
        orch = OrchClient.instance()
        orch.services.remove(service_name)
