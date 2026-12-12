# -*- coding: utf-8 -*-
# pylint: disable=too-many-lines
import logging
from functools import partial
from typing import Any, Dict, List, Optional, Tuple

import cherrypy
from orchestrator import OrchestratorError

from .. import mgr
from ..exceptions import DashboardException
from ..model import nvmeof as model
from ..security import Scope
from ..services.nvmeof_cli import NvmeofCLICommand, convert_to_bytes, \
    escape_address_if_ipv6, format_host_updates, \
    resolve_nvmeof_server_address
from ..services.nvmeof_client import get_gateway_locations
from ..services.orchestrator import OrchClient
from ..tools import str_to_bool
from . import APIDoc, APIRouter, BaseController, CreatePermission, \
    DeletePermission, Endpoint, EndpointDoc, Param, ReadPermission, \
    RESTController, UIRouter, UpdatePermission

logger = logging.getLogger(__name__)

NVME_SCHEMA = {
    "available": (bool, "Is NVMe/TCP available?"),
    "message": (str, "Descriptions")
}

try:
    from ..services.nvmeof_client import NVMeoFClient, convert_to_model, \
        empty_response, handle_nvmeof_error, namedtuple_to_dict, pick
    from ..services.nvmeof_failover import FailoverNVMeoFClient
except ImportError as e:
    logger.error("Failed to import NVMeoFClient and related components: %s", e)
else:
    @APIRouter("/nvmeof/gateway", Scope.NVME_OF)
    @APIDoc("NVMe-oF Gateway Management API", "NVMe-oF Gateway")
    class NVMeoFGateway(RESTController):
        @NvmeofCLICommand(
            "nvmeof gateway info", model.GatewayInfo, alias="nvmeof gw info"
        )
        @EndpointDoc(
            "Get information about the NVMeoF gateway",
            parameters={
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            }
        )
        @convert_to_model(model.GatewayInfo)
        @handle_nvmeof_error
        def list(self, gw_group: Optional[str] = None, server_address: Optional[str] = None,
                 traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address
            ).stub.get_gateway_info(NVMeoFClient.pb2.get_gateway_info_req())

        @ReadPermission
        @Endpoint('GET')
        def group(self):
            # pylint: disable=too-many-nested-blocks
            try:
                orch = OrchClient.instance()
                services_result = orch.services.list(service_type='nvmeof')

                if isinstance(services_result, tuple) and len(services_result) == 2:
                    services, count = services_result
                else:
                    services = services_result
                    count = len(services) if services else 0

                if services:
                    result = []
                    for service in services:
                        service_dict = service.to_json() if hasattr(service, 'to_json') else service

                        if isinstance(service_dict, dict):
                            # Extract pool and group from spec
                            spec = service_dict.get('spec', {})
                            if isinstance(spec, dict):
                                pool = spec.get('pool')
                                group = spec.get('group')

                                if pool and group:
                                    # Get hosts list from placement to match location order
                                    placement = service_dict.get('placement', {})
                                    hosts = placement.get('hosts', [])

                                    # Get locations in the same order as hosts
                                    locations = get_gateway_locations(pool, group, hosts)

                                    if 'placement' not in service_dict:
                                        service_dict['placement'] = {}

                                    service_dict['placement']['locations'] = locations

                        result.append(service_dict)

                    return (result, count)

                return services_result
            except OrchestratorError as e:
                # just return none instead of raising an exception
                # since we need this to work regardless of the status
                # of orchestrator in UI
                logger.error('Failed to fetch the gateway groups: %s', e)
                return None
            except Exception as e:  # pylint: disable=broad-except
                logger.error("Unexpected error in group(): %s", e, exc_info=True)
                return None

        @ReadPermission
        @Endpoint('GET', '/version')
        @NvmeofCLICommand(
            "nvmeof gateway version", model.GatewayVersion, alias="nvmeof gw version"
        )
        @EndpointDoc(
            "Get the version of the NVMeoF gateway",
            parameters={
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            }
        )
        @convert_to_model(model.GatewayVersion)
        @handle_nvmeof_error
        def version(self, gw_group: Optional[str] = None, server_address: Optional[str] = None,
                    traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            gw_info = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address
            ).stub.get_gateway_info(NVMeoFClient.pb2.get_gateway_info_req())
            return NVMeoFClient.pb2.gw_version(status=gw_info.status,
                                               error_message=gw_info.error_message,
                                               version=gw_info.version)

        @ReadPermission
        @Endpoint('GET', '/log_level')
        @NvmeofCLICommand(
            "nvmeof gateway get_log_level", model.GatewayLogLevelInfo,
            alias="nvmeof gw get_log_level"
        )
        @EndpointDoc(
            "Get NVMeoF gateway log level information",
            parameters={
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            }
        )
        @convert_to_model(model.GatewayLogLevelInfo)
        @handle_nvmeof_error
        def get_log_level(self, gw_group: Optional[str] = None,
                          server_address: Optional[str] = None,
                          traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            gw_log_level = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address
            ).stub.get_gateway_log_level(NVMeoFClient.pb2.get_gateway_log_level_req())
            return gw_log_level

        @ReadPermission
        @Endpoint('PUT', '/log_level')
        @NvmeofCLICommand(
            "nvmeof gateway set_log_level", model.RequestStatus, alias="nvmeof gw set_log_level",
            success_message_template="Set gateway log level to {log_level}: Successful")
        @EndpointDoc(
            "Set NVMeoF gateway log levels",
            parameters={
                "log_level": Param(str, "Log level"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            }
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def set_log_level(self, log_level: str, gw_group: Optional[str] = None,
                          server_address: Optional[str] = None,
                          traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            log_level = log_level.strip().lower()
            gw_log_level = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address,
                idempotent=False
            ).stub.set_gateway_log_level(
                NVMeoFClient.pb2.set_gateway_log_level_req(log_level=log_level)
            )
            return gw_log_level

        @ReadPermission
        @Endpoint('GET', '/stats')
        @NvmeofCLICommand(
            "nvmeof gateway get_stats", model.GatewayStatsInfo, alias="nvmeof gw get_stats")
        @EndpointDoc(
            "Get NVMeoF statistics for the gateway",
            parameters={
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            }
        )
        @convert_to_model(model.GatewayStatsInfo)
        @handle_nvmeof_error
        def get_gw_stats(self, gw_group: Optional[str] = None,
                         server_address: Optional[str] = None,
                         traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            gw_stats = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address
            ).stub.get_gateway_stats(NVMeoFClient.pb2.get_gateway_stats_req())
            return gw_stats

        @ReadPermission
        @Endpoint('GET', '/listener_info')
        @NvmeofCLICommand(
            "nvmeof gateway listener_info", model.GatewayListenersInfo,
            alias="nvmeof gw listener_info")
        @EndpointDoc(
            "Get NVMeoF gateway's listeners info",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            }
        )
        @convert_to_model(model.GatewayListenersInfo)
        @handle_nvmeof_error
        def listener_info(self, nqn: str, gw_group: Optional[str] = None,
                          server_address: Optional[str] = None,
                          traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            gw_listener_info = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address
            ).stub.show_gateway_listeners_info(
                NVMeoFClient.pb2.show_gateway_listeners_info_req(subsystem_nqn=nqn)
            )
            return gw_listener_info

        @UpdatePermission
        @Endpoint('PUT', '/io_stats')
        @NvmeofCLICommand(
            "nvmeof gateway set_io_stats_mode", model.RequestStatus,
            alias="nvmeof gw set_io_stats_mode",
            success_message_template="Set gateway IO statistics mode to {enabled}: Successful")
        @EndpointDoc(
            "Enable or disable IO statistics collection",
            parameters={
                "enabled": Param(bool, "Enable IO statistics collection"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def set_io_stats_mode(self, enabled: bool, gw_group: Optional[str] = None,
                              server_address: Optional[str] = None,
                              traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            io_stats = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address,
                idempotent=False
            ).stub.set_gateway_io_stats_mode(
                NVMeoFClient.pb2.set_gateway_io_stats_mode_req(enabled=enabled)
            )
            return io_stats

        @ReadPermission
        @Endpoint('GET', '/thread_stats')
        @NvmeofCLICommand(
            "nvmeof gateway get_thread_stats", model.ThreadStatsInfo,
            alias="nvmeof gw get_thread_stats")
        @EndpointDoc(
            "Get NVMeoF thread statistics for the gateway",
            parameters={
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            }
        )
        @convert_to_model(model.ThreadStatsInfo)
        @handle_nvmeof_error
        def get_thread_stats(
            self, gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address
            ).stub.get_thread_stats(NVMeoFClient.pb2.get_thread_stats_req())

        @UpdatePermission
        @Endpoint('PUT', '/refresh_network')
        @NvmeofCLICommand(
            "nvmeof gateway refresh_network", model.NetworkMaskUpdateStatus,
            alias="nvmeof gw refresh_network",
            success_message_template=("Refreshed configured network masks for subsystem "
                                      "{nqn} on gateway {server_address}: "
                                      "Successful{added}{removed}"),
            success_message_map={
                "server_address": lambda v, f: v or f.get("traddr"),
                "added": lambda v, _f: f"\nAdded: {', '.join(v)}" if v else "",
                "removed": lambda v, _f: f"\nRemoved: {', '.join(v)}" if v else "",
            }
        )
        @EndpointDoc(
            "Re-evaluate subsystem network masks and update auto-listeners for this gateway",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address"),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.NetworkMaskUpdateStatus)
        @handle_nvmeof_error
        def refresh_network(self, nqn: str = "", gw_group: Optional[str] = None,
                            server_address: Optional[str] = None,
                            traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr,
                require=True
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address,
                idempotent=False
            ).stub.gw_refresh_network(NVMeoFClient.pb2.gw_refresh_network_req(subsystem_nqn=nqn))

    @APIRouter("/nvmeof/spdk", Scope.NVME_OF)
    @APIDoc("NVMe-oF SPDK Management API", "NVMe-oF SPDK")
    class NVMeoFSpdk(RESTController):
        @ReadPermission
        @Endpoint('GET', '/log_level')
        @NvmeofCLICommand("nvmeof spdk_log_level get", model.SpdkNvmfLogFlagsAndLevelInfo)
        @EndpointDoc(
            "Get NVMeoF gateway spdk log levels",
            parameters={
                "all_log_flags": Param(bool, "Get all log flags", True, None),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            }
        )
        @convert_to_model(model.SpdkNvmfLogFlagsAndLevelInfo)
        @handle_nvmeof_error
        def get_spdk_log_level(
            self, all_log_flags: Optional[bool] = None,
            gw_group: Optional[str] = None, server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            spdk_log_level = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address
            ).stub.get_spdk_nvmf_log_flags_and_level(
                NVMeoFClient.pb2.get_spdk_nvmf_log_flags_and_level_req(all_log_flags=all_log_flags)
            )
            return spdk_log_level

        @ReadPermission
        @Endpoint('PUT', '/log_level')
        @NvmeofCLICommand(
            "nvmeof spdk_log_level set",
            model.RequestStatus,
            success_message_template="Set SPDK log levels and nvmf log flags: Successful"
        )
        @EndpointDoc(
            "Set NVMeoF gateway spdk log levels",
            parameters={
                "log_level": Param(str, "SPDK log level", True, None),
                "print_level": Param(str, "SPDK print level", True, None),
                "extra_log_flags": Param([str], "Extra log flags", True, None),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            }
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def set_spdk_log_level(self, log_level: Optional[str] = None,
                               print_level: Optional[str] = None,
                               extra_log_flags: Optional[List[str]] = None,
                               gw_group: Optional[str] = None,
                               server_address: Optional[str] = None,
                               traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            log_level = log_level.strip().upper() if log_level else None
            print_level = print_level.strip().upper() if print_level else None
            spdk_log_level = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address,
                idempotent=False
            ).stub.set_spdk_nvmf_logs(
                NVMeoFClient.pb2.set_spdk_nvmf_logs_req(
                    log_level=log_level,
                    print_level=print_level,
                    extra_log_flags=extra_log_flags
                )
            )
            return spdk_log_level

        @ReadPermission
        @Endpoint('PUT', '/log_level/disable')
        @NvmeofCLICommand("nvmeof spdk_log_level disable", model.RequestStatus,
                          success_message_template="Disable SPDK log flags: Successful")
        @EndpointDoc(
            "Disable NVMeoF gateway spdk log",
            parameters={
                "extra_log_flags": Param([str], "Extra log flags", True, None),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            }
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def disable_spdk_log_level(
            self, extra_log_flags: Optional[List[str]] = None,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            spdk_log_level = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address,
                idempotent=False
            ).stub.disable_spdk_nvmf_logs(
                NVMeoFClient.pb2.disable_spdk_nvmf_logs_req(extra_log_flags=extra_log_flags)
            )
            return spdk_log_level

    @APIRouter("/nvmeof/subsystem", Scope.NVME_OF)
    @APIDoc("NVMe-oF Subsystem Management API", "NVMe-oF Subsystem")
    class NVMeoFSubsystem(RESTController):
        @pick(field="subsystems")
        @NvmeofCLICommand("nvmeof subsystem list", model.SubsystemList)
        @EndpointDoc(
            "List all NVMeoF subsystems",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN to filter by", True, None),
                "serial_number": Param(str, "Serial number to filter by", True, None),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            }
        )
        @convert_to_model(model.SubsystemList)
        @handle_nvmeof_error
        def list(self, nqn: Optional[str] = None, serial_number: Optional[str] = None,
                 gw_group: Optional[str] = None, server_address: Optional[str] = None,
                 traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=True
            ).stub.list_subsystems(
                NVMeoFClient.pb2.list_subsystems_req(subsystem_nqn=nqn, serial_number=serial_number)
            )

        @pick(field="subsystems", first=True)
        @NvmeofCLICommand("nvmeof subsystem get", model.SubsystemList)
        @EndpointDoc(
            "Get information from a specific NVMeoF subsystem",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.SubsystemList)
        @handle_nvmeof_error
        def get(self, nqn: str, gw_group: Optional[str] = None,
                server_address: Optional[str] = None,
                traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=True
            ).stub.list_subsystems(NVMeoFClient.pb2.list_subsystems_req(subsystem_nqn=nqn))

        @empty_response
        @NvmeofCLICommand("nvmeof subsystem add", model.SubsystemStatus,
                          success_message_template="Adding subsystem {nqn}: Successful")
        @EndpointDoc(
            "Create a new NVMeoF subsystem",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "max_namespaces": Param(int, "Maximum number of namespaces", True, None),
                "no_group_append": Param(bool, "Do not append gateway group name to the NQN",
                                         True, False),
                "serial_number": Param(str, "Subsystem serial number", True, None),
                "dhchap_key": Param(str, "Subsystem DH-HMAC-CHAP key", True, None),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "network_mask": Param([str],
                                      "Network mask to automatically create listeners",
                                      True, None),
                "use_group_config_network_masks": Param(
                    bool,
                    "Automatically create listeners for this subsystem using the gateway "
                    "group config's listener network masks",
                    True, False),
                "port": Param(int, "Port to use for the created listeners", True, None),
                "secure_listeners": Param(bool,
                                          "Make all the auto-listeners for this subsystem secure",
                                          True, False),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
                "model_name": Param(str, "Subsystem model name", True, None),
            },
        )
        @convert_to_model(model.SubsystemStatus)
        @handle_nvmeof_error
        def create(self, nqn: str,
                   max_namespaces: Optional[int] = None, no_group_append: Optional[bool] = False,
                   serial_number: Optional[str] = None, dhchap_key: Optional[str] = None,
                   gw_group: Optional[str] = None, server_address: Optional[str] = None,
                   network_mask: Optional[List[str]] = None,
                   use_group_config_network_masks: Optional[bool] = False,
                   port: Optional[int] = None, secure_listeners: Optional[bool] = False,
                   traddr: Optional[str] = None, model_name: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.create_subsystem(
                NVMeoFClient.pb2.create_subsystem_req(
                    subsystem_nqn=nqn,
                    serial_number=serial_number,
                    max_namespaces=max_namespaces,
                    enable_ha=True,
                    no_group_append=no_group_append,
                    dhchap_key=dhchap_key,
                    network_mask=network_mask,
                    use_group_config_network_masks=use_group_config_network_masks,
                    port=port,
                    secure_listeners=secure_listeners,
                    model_name=model_name
                )
            )

        @empty_response
        @NvmeofCLICommand("nvmeof subsystem del", model.RequestStatus,
                          success_message_template="Deleting subsystem {nqn}: Successful")
        @EndpointDoc(
            "Delete an existing NVMeoF subsystem",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "force": Param(bool, "Force delete", True, False),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def delete(self, nqn: str, force: Optional[bool] = False, gw_group: Optional[str] = None,
                   server_address: Optional[str] = None,
                   traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.delete_subsystem(
                NVMeoFClient.pb2.delete_subsystem_req(subsystem_nqn=nqn, force=str_to_bool(force))
            )

        @Endpoint('PUT', '{nqn}/change_key')
        @UpdatePermission
        @empty_response
        @NvmeofCLICommand("nvmeof subsystem change_key", model.RequestStatus,
                          success_message_template="Changing key for subsystem {nqn}: Successful")
        @EndpointDoc(
            "Change subsystem inband authentication key",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "dhchap_key": Param(str, "Subsystem DH-HMAC-CHAP key"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def change_key(self, nqn: str, dhchap_key: str, gw_group: Optional[str] = None,
                       server_address: Optional[str] = None,
                       traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.change_subsystem_key(
                NVMeoFClient.pb2.change_subsystem_key_req(
                    subsystem_nqn=nqn,
                    dhchap_key=dhchap_key
                )
            )

        @empty_response
        @NvmeofCLICommand("nvmeof subsystem del_key", model.RequestStatus,
                          success_message_template="Deleting key for subsystem {nqn}: Successful")
        @EndpointDoc(
            "Delete subsystem inband authentication key",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def del_key(self, nqn: str, gw_group: Optional[str] = None,
                    server_address: Optional[str] = None,
                    traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.change_subsystem_key(
                NVMeoFClient.pb2.change_subsystem_key_req(subsystem_nqn=nqn, dhchap_key=None)
            )

        @empty_response
        @NvmeofCLICommand(
            "nvmeof subsystem add_network", model.RequestStatus,
            success_message_template=("Adding network mask {network_mask} for subsystem "
                                      "{nqn}: Successful")
        )
        @EndpointDoc(
            "Add subsystem network mask",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "network_mask": Param(str, "Network mask to add"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def add_network(self, nqn: str, network_mask: str, gw_group: Optional[str] = None,
                        server_address: Optional[str] = None,
                        traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.add_subsystem_network(
                NVMeoFClient.pb2.add_subsystem_network_req(
                    subsystem_nqn=nqn,
                    network_mask=network_mask
                )
            )

        @empty_response
        @NvmeofCLICommand(
            "nvmeof subsystem del_network", model.RequestStatus,
            success_message_template=("Deleting network mask {network_mask} for subsystem "
                                      "{nqn}: Successful")
        )
        @EndpointDoc(
            "Delete subsystem network mask",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "network_mask": Param(str, "Network mask to remove"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def del_network(self, nqn: str, network_mask: str, gw_group: Optional[str] = None,
                        server_address: Optional[str] = None,
                        traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.del_subsystem_network(
                NVMeoFClient.pb2.del_subsystem_network_req(
                    subsystem_nqn=nqn,
                    network_mask=network_mask
                )
            )

        @Endpoint('PUT', '{nqn}/use_group_config_network_masks')
        @UpdatePermission
        @NvmeofCLICommand(
            "nvmeof subsystem set_use_group_config_network_masks", model.NetworkMaskUpdateStatus,
            success_message_template=("Set group config network masks to "
                                      "{use_group_config_network_masks} for subsystem "
                                      "{nqn}: Successful{added}{removed}"),
            success_message_map={
                "added": lambda v, _f: f"\nAdded: {', '.join(v)}" if v else "",
                "removed": lambda v, _f: f"\nRemoved: {', '.join(v)}" if v else "",
            }
        )
        @EndpointDoc(
            "Enable or disable the group config network mask for the subsystem",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "use_group_config_network_masks": Param(
                    bool, "Enable or disable the group config network mask"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.NetworkMaskUpdateStatus)
        @handle_nvmeof_error
        def set_use_group_config_network_masks(self, nqn: str,
                                               use_group_config_network_masks: bool,
                                               gw_group: Optional[str] = None,
                                               server_address: Optional[str] = None,
                                               traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.set_subsystem_use_group_config_network_masks(
                NVMeoFClient.pb2.set_subsystem_use_group_config_network_masks_req(
                    subsystem_nqn=nqn,
                    use_group_config_network_masks=use_group_config_network_masks
                )
            )

        @empty_response
        @NvmeofCLICommand(
            "nvmeof subsystem add_kmip_server_endpoint", model.RequestStatus,
            success_message_template=("Adding an endpoint, with address {address}:{port}, "
                                      "to KMIP server {server_name} on subsystem {nqn}: "
                                      "Successful")
        )
        @EndpointDoc(
            "Add a KMIP server endpoint to the subsystem",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "server_name": Param(str, "Name of the KMIP server the endpoint points to"),
                "address": Param(str, "KMIP server endpoint address", True, None),
                "port": Param(int, "KMIP server endpoint port", True, 5696),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def add_kmip_server_endpoint(self, nqn: str, server_name: str,
                                     address: Optional[str] = None,
                                     port: Optional[int] = 5696, gw_group: Optional[str] = None,
                                     server_address: Optional[str] = None,
                                     traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            ep = NVMeoFClient.pb2.kmip_server_endpoint(address=address, port=port)
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.add_kmip_server_endpoints(
                NVMeoFClient.pb2.add_kmip_server_endpoints_req(
                    subsystem_nqn=nqn,
                    server_name=server_name,
                    endpoints=[ep]
                )
            )

        @empty_response
        @NvmeofCLICommand(
            "nvmeof subsystem del_kmip_server_endpoint", model.RequestStatus,
            success_message_template=("Deleting endpoint, with address {address}:{port}, from "
                                      "KMIP server {server_name} on subsystem {nqn}: Successful")
        )
        @EndpointDoc(
            "Delete a KMIP server endpoint from the subsystem",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "server_name": Param(str, "Name of the KMIP server the endpoint points to"),
                "address": Param(str, "KMIP server endpoint address", True, None),
                "port": Param(int, "KMIP server endpoint port", True, 5696),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
                "force": Param(
                    bool,
                    "Allow deleting the KMIP server's endpoint even if encrypted "
                    "(or degraded) namespaces still use it",
                    True,
                    False
                ),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def del_kmip_server_endpoint(self, nqn: str, server_name: str,
                                     address: Optional[str] = None,
                                     port: Optional[int] = 5696, gw_group: Optional[str] = None,
                                     server_address: Optional[str] = None,
                                     traddr: Optional[str] = None,
                                     force: Optional[bool] = False):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            ep = NVMeoFClient.pb2.kmip_server_endpoint(address=address, port=port)
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.del_kmip_server_endpoints(
                NVMeoFClient.pb2.del_kmip_server_endpoints_req(
                    subsystem_nqn=nqn,
                    server_name=server_name,
                    endpoints=[ep],
                    force=str_to_bool(force)
                )
            )

        @NvmeofCLICommand("nvmeof subsystem list_kmip_server_endpoints",
                          model.SubsystemListKMIPEndpoints)
        @EndpointDoc(
            "List KMIP server endpoints for a subsystem or all subsystems",
            parameters={
                "nqn": Param(str, "Only show endpoints for this subsystem NQN", True, None),
                "server_name": Param(str, "Only show endpoints for this KMIP server name",
                                     True, None),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.SubsystemListKMIPEndpoints)
        @handle_nvmeof_error
        def list_eps(self, nqn: Optional[str] = None, server_name: Optional[str] = None,
                     gw_group: Optional[str] = None, server_address: Optional[str] = None,
                     traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=True
            ).stub.list_kmip_server_endpoints(
                NVMeoFClient.pb2.list_kmip_server_endpoints_req(
                    subsystem_nqn=nqn,
                    server_name=server_name
                )
            )

        @NvmeofCLICommand("nvmeof get_subsystems", model.GetSubsystems)
        @EndpointDoc(
            "Get NVMeoF subsystems",
            parameters={
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            }
        )
        @convert_to_model(model.GetSubsystems)
        @handle_nvmeof_error
        def get_subsystems(
            self,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=True
            ).stub.get_subsystems(NVMeoFClient.pb2.get_subsystems_req())

    @APIRouter("/nvmeof/subsystem/{nqn}/listener", Scope.NVME_OF)
    @APIDoc("NVMe-oF Subsystem Listener Management API", "NVMe-oF Subsystem Listener")
    class NVMeoFListener(RESTController):
        @pick("listeners")
        @NvmeofCLICommand("nvmeof listener list", model.ListenerList)
        @EndpointDoc(
            "List all NVMeoF listeners",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.ListenerList)
        @handle_nvmeof_error
        def list(self, nqn: str, gw_group: Optional[str] = None,
                 server_address: Optional[str] = None,
                 traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=True
            ).stub.list_listeners(NVMeoFClient.pb2.list_listeners_req(subsystem=nqn))

        @empty_response
        @NvmeofCLICommand(
            "nvmeof listener add",
            model.RequestStatus,
            success_message_template="Adding {nqn} listener at {traddr}:{trsvcid}: Successful"
        )
        @EndpointDoc(
            "Create a new NVMeoF listener",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "host_name": Param(str, "NVMeoF hostname"),
                "traddr": Param(str, "NVMeoF transport address"),
                "trsvcid": Param(int, "NVMeoF transport service port", True, None),
                "adrfam": Param(int, "NVMeoF address family (0 - IPv4, 1 - IPv6)", True, 0),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "secure": Param(bool, "Use a secure channel", True, False),
                "force": Param(
                    bool,
                    "Allow contradiction in security with existing listeners",
                    True,
                    False
                ),
                "verify_host_name": Param(bool,
                                          "Fail if the host name doesn't match the "
                                          "gateway's host name",
                                          True, False),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def create(
            self,
            nqn: str,
            host_name: str,
            traddr: str,
            trsvcid: Optional[int] = None,
            adrfam: int = 0,  # IPv4,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            secure: Optional[bool] = False,
            force: Optional[bool] = False,
            verify_host_name: Optional[bool] = False,
        ):
            client = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            )
            return client.stub.create_listener(
                NVMeoFClient.pb2.create_listener_req(
                    nqn=nqn,
                    host_name=host_name,
                    traddr=traddr,
                    trsvcid=int(trsvcid) if trsvcid is not None else None,
                    adrfam=int(adrfam),
                    secure=str_to_bool(secure),
                    force=str_to_bool(force),
                    verify_host_name=str_to_bool(verify_host_name),
                )
            )

        @empty_response
        @NvmeofCLICommand(
            "nvmeof listener del",
            model.RequestStatus,
            success_message_template=(
                "Deleting listener {traddr}:{trsvcid} from {nqn} {host_msg}: Successful"
            ),
            success_message_map={
                "traddr": lambda v, _f: escape_address_if_ipv6(v) if v is not None else "",
                "host_msg": lambda _v, f: (
                    "for all hosts" if f.get("host_name") == "*"
                    else f"for host {f.get('host_name')}"
                ),
            }
        )
        @EndpointDoc(
            "Delete an existing NVMeoF listener",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "host_name": Param(str, "NVMeoF hostname"),
                "traddr": Param(str, "NVMeoF transport address"),
                "trsvcid": Param(int, "NVMeoF transport service port"),
                "adrfam": Param(int, "NVMeoF address family (0 - IPv4, 1 - IPv6)", True, 0),
                "force": Param(
                    bool,
                    (
                        "Delete listener even if there are active connections "
                        "or host name doesn't match"
                    ),
                    True,
                    False
                ),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def delete(
            self,
            nqn: str,
            host_name: str,
            traddr: str,
            trsvcid: int,
            adrfam: int = 0,  # IPv4
            force: bool = False,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None
        ):
            client = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            )
            return client.stub.delete_listener(
                NVMeoFClient.pb2.delete_listener_req(
                    nqn=nqn,
                    host_name=host_name,
                    traddr=traddr,
                    trsvcid=int(trsvcid),
                    adrfam=int(adrfam),
                    force=str_to_bool(force),
                )
            )

    @APIRouter("/nvmeof/subsystem/{nqn}/namespace", Scope.NVME_OF)
    @APIDoc("NVMe-oF Subsystem Namespace Management API", "NVMe-oF Subsystem Namespace")
    # pylint: disable=too-many-public-methods
    class NVMeoFNamespace(RESTController):
        @pick("namespaces")
        @NvmeofCLICommand(
            "nvmeof namespace list", model.NamespaceList, alias="nvmeof ns list"
        )
        @EndpointDoc(
            "List all NVMeoF namespaces in a subsystem",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN", True, None),
                "nsid": Param(str, "NVMeoF Namespace ID to filter by", True, None),
                "uuid": Param(str, "NVMeoF Namespace UUID to filter by", True, None),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
                "include_hosts": Param(
                    bool,
                    "Include per-namespace host maskings. "
                    "Set to false for scaled dashboard lists",
                    True,
                    True
                ),
            },
        )
        @convert_to_model(model.NamespaceList)
        @handle_nvmeof_error
        def list(self, nqn: Optional[str] = None, nsid: Optional[str] = None,
                 uuid: Optional[str] = None,
                 gw_group: Optional[str] = None, server_address: Optional[str] = None,
                 traddr: Optional[str] = None, include_hosts: Optional[str] = "true"):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            namespaces = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=True
            ).stub.list_namespaces(
                NVMeoFClient.pb2.list_namespaces_req(
                    subsystem=nqn,
                    nsid=int(nsid) if nsid else None,
                    uuid=uuid
                )
            )
            # Host maskings dominate the payload at scale and are not shown in
            # the dashboard tables. Drop them before JSON encoding.
            if not str_to_bool(include_hosts):
                for namespace in namespaces.namespaces:
                    namespace.ClearField('hosts')
            return namespaces

        @pick("namespaces", first=True)
        @NvmeofCLICommand(
            "nvmeof namespace get", model.NamespaceList, alias="nvmeof ns get")
        @EndpointDoc(
            "Get info from specified NVMeoF namespace",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.NamespaceList)
        @handle_nvmeof_error
        def get(self, nqn: str, nsid: str, gw_group: Optional[str] = None,
                server_address: Optional[str] = None,
                traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=True
            ).stub.list_namespaces(
                NVMeoFClient.pb2.list_namespaces_req(subsystem=nqn, nsid=int(nsid))
            )

        @ReadPermission
        @Endpoint('GET', '{nsid}/io_stats')
        @NvmeofCLICommand(
            "nvmeof namespace get_io_stats", model.NamespaceIOStats,
            alias="nvmeof ns get_io_stats"
        )
        @EndpointDoc(
            "Get IO stats from specified NVMeoF namespace",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.NamespaceIOStats)
        @handle_nvmeof_error
        def io_stats(self, nqn: str, nsid: str, gw_group: Optional[str] = None,
                     server_address: Optional[str] = None,
                     traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=True
            ).stub.namespace_get_io_stats(
                NVMeoFClient.pb2.namespace_get_io_stats_req(subsystem_nqn=nqn, nsid=int(nsid))
            )

        @EndpointDoc(
            "Create a new NVMeoF namespace.",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "rbd_image_name": Param(str, "RBD image name"),
                "rados_namespace": Param(str, "RADOS namespace name", True, None),
                "rbd_pool": Param(str, "RBD pool name"),
                "rbd_data_pool": Param(str, "RBD data pool name", True, None),
                "nsid": Param(str, "Namespace ID", True, None),
                "uuid": Param(str, "UUID", True, None),
                "create_image": Param(bool, "Create RBD image"),
                "size": Param(int, "Deprecated. Use `rbd_image_size` instead"),
                "rbd_image_size": Param(int, "RBD image size"),
                "trash_image": Param(bool, "Trash the RBD image when namespace is removed"),
                "block_size": Param(int, "NVMeoF namespace block size"),
                "load_balancing_group": Param(int, "Load balancing group"),
                "force": Param(
                    bool,
                    "Force create namespace even it image is used by other namespace"
                ),
                "no_auto_visible": Param(
                    bool,
                    "Namespace will be visible only for the allowed hosts"
                ),
                "disable_auto_resize": Param(str, "Disable auto resize", True, None),
                "read_only": Param(str, "Read only namespace", True, None),
                "location": Param(str, "Gateway location for namespace", True, None),
                "encryption_format": Param([str],
                                           "Encryption format(s) to use, LUKS1 or LUKS2, "
                                           "separated by commas",
                                           True, None),
                "encryption_algorithm": Param(str,
                                              "Algorithm to use for encryption",
                                              True, None),
                "key_id": Param([str],
                                "Key ID(s) to use for encryption pass phrases, "
                                "separated by commas",
                                True, None),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.NamespaceCreation)
        @handle_nvmeof_error
        def create(
            self,
            nqn: str,
            rbd_image_name: str,
            rbd_pool: str = "rbd",
            rbd_data_pool: Optional[str] = None,
            nsid: Optional[str] = None,
            uuid: Optional[str] = None,
            create_image: Optional[bool] = False,
            size: Optional[int] = None,
            rbd_image_size: Optional[int] = None,
            trash_image: Optional[bool] = False,
            block_size: int = 512,
            load_balancing_group: Optional[int] = None,
            force: Optional[bool] = False,
            no_auto_visible: Optional[bool] = False,
            disable_auto_resize: Optional[bool] = False,
            read_only: Optional[bool] = False,
            location: Optional[str] = None,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None,
            rados_namespace: Optional[str] = None,
            encryption_format: Optional[List[str]] = None,
            encryption_algorithm: Optional[str] = None,
            key_id: Optional[List[str]] = None,
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            encryption_format = encryption_format or []
            key_id = key_id or []
            if len(encryption_format) != len(key_id):
                raise DashboardException(
                    msg="The number of key IDs should match the number of encryption formats",
                    code="key_ids_encryption_formats_mismatch",
                    http_status_code=400,
                    component="nvmeof",
                )
            enc_entries = [
                NVMeoFClient.pb2.encryption_entry(
                    format=f.strip().lower(),
                    key_id=k.strip()
                ) for f, k in zip(encryption_format, key_id)]
            enc_alg = encryption_algorithm.strip().lower() if encryption_algorithm else None
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.namespace_add(
                NVMeoFClient.pb2.namespace_add_req(
                    subsystem_nqn=nqn,
                    nsid=int(nsid) if nsid else None,
                    uuid=uuid,
                    rbd_image_name=rbd_image_name,
                    rados_namespace_name=rados_namespace,
                    rbd_pool_name=rbd_pool,
                    rbd_data_pool_name=rbd_data_pool,
                    block_size=block_size,
                    create_image=create_image,
                    size=rbd_image_size or size,
                    trash_image=trash_image,
                    anagrpid=load_balancing_group,
                    force=force,
                    no_auto_visible=no_auto_visible,
                    disable_auto_resize=disable_auto_resize,
                    read_only=read_only,
                    location=location,
                    encryption_entries=enc_entries,
                    encryption_algorithm=enc_alg
                )
            )

        @NvmeofCLICommand(
            "nvmeof namespace add",
            model.NamespaceCreation,
            alias="nvmeof ns add",
            success_message_template="Adding namespace {nsid} to {nqn}: Successful",
            deprecated_params={"size": "--size is deprecated, please use --rbd-image-size"}
        )
        @EndpointDoc(
            "Create a new NVMeoF namespace.",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "rbd_pool": Param(str, "RBD pool name"),
                "rbd_data_pool": Param(str, "RBD data pool name", True, None),
                "rados_namespace": Param(str, "RADOS namespace name", True, None),
                "rbd_image_name": Param(str, "RBD image name"),
                "nsid": Param(str, "Namespace ID", True, None),
                "uuid": Param(str, "UUID", True, None),
                "create_image": Param(bool, "Create RBD image"),
                "size": Param(str, "Deprecated. Use `rbd_image_size` instead", True, None),
                "rbd_image_size": Param(str, "RBD image size", True, None),
                "trash_image": Param(bool, "Trash the RBD image when namespace is removed"),
                "block_size": Param(int, "NVMeoF namespace block size"),
                "load_balancing_group": Param(int, "Load balancing group"),
                "disable_auto_resize": Param(str, "Disable auto resize", True, None),
                "read_only": Param(str, "Read only namespace", True, None),
                "location": Param(str, "Gateway location for namespace", True, None),
                "force": Param(
                    bool,
                    "Force create namespace even it image is used by other namespace"
                ),
                "no_auto_visible": Param(
                    bool,
                    "Namespace will be visible only for the allowed hosts"
                ),
                "encryption_format": Param([str],
                                           "Encryption format(s) to use, LUKS1 or LUKS2, "
                                           "separated by commas",
                                           True, None),
                "encryption_algorithm": Param(str,
                                              "Algorithm to use for encryption",
                                              True, None),
                "key_id": Param([str],
                                "Key ID(s) to use for encryption pass phrases, "
                                "separated by commas",
                                True, None),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "Target gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.NamespaceCreation)
        @handle_nvmeof_error
        def create_cli(
            self,
            nqn: str,
            rbd_image_name: str,
            rbd_pool: str = "rbd",
            rbd_data_pool: Optional[str] = None,
            nsid: Optional[str] = None,
            uuid: Optional[str] = None,
            create_image: Optional[bool] = False,
            size: Optional[str] = None,
            rbd_image_size: Optional[str] = None,
            trash_image: Optional[bool] = False,
            block_size: int = 512,
            load_balancing_group: Optional[int] = None,
            force: Optional[bool] = False,
            no_auto_visible: Optional[bool] = False,
            disable_auto_resize: Optional[bool] = False,
            read_only: Optional[bool] = False,
            location: Optional[str] = None,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None,
            rados_namespace: Optional[str] = None,
            encryption_format: Optional[List[str]] = None,
            encryption_algorithm: Optional[str] = None,
            key_id: Optional[List[str]] = None,
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            if size and rbd_image_size:
                raise DashboardException(
                    msg="Can use size or rbd_image_size but not both",
                    code="can_use_size_or_rbd_image_size_but_not_both",
                    http_status_code=400,
                    component="nvmeof",
                )

            size_b = rbd_image_size_b = None
            if size:
                size_b = convert_to_bytes(size, default_unit='MB')
            if rbd_image_size:
                rbd_image_size_b = convert_to_bytes(rbd_image_size, default_unit='MB')
            if not encryption_format:
                encryption_format = []
            if not key_id:
                key_id = []
            if len(encryption_format) != len(key_id):
                raise DashboardException(
                    msg="The number of key IDs should match the number of encryption formats",
                    code="key_ids_encryption_formats_mismatch",
                    http_status_code=400,
                    component="nvmeof",
                )
            enc_entries = [
                NVMeoFClient.pb2.encryption_entry(
                    format=f.strip().lower(),
                    key_id=k.strip()
                ) for f, k in zip(encryption_format, key_id)]
            enc_alg = encryption_algorithm.strip().lower() if encryption_algorithm else None
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.namespace_add(
                NVMeoFClient.pb2.namespace_add_req(
                    subsystem_nqn=nqn,
                    nsid=int(nsid) if nsid else None,
                    uuid=uuid,
                    rbd_image_name=rbd_image_name,
                    rados_namespace_name=rados_namespace,
                    rbd_pool_name=rbd_pool,
                    rbd_data_pool_name=rbd_data_pool,
                    block_size=block_size,
                    create_image=create_image,
                    size=rbd_image_size_b or size_b,
                    trash_image=trash_image,
                    anagrpid=load_balancing_group,
                    force=force,
                    no_auto_visible=no_auto_visible,
                    disable_auto_resize=disable_auto_resize,
                    read_only=read_only,
                    location=location,
                    encryption_entries=enc_entries,
                    encryption_algorithm=enc_alg
                )
            )

        @ReadPermission
        @Endpoint('PUT', '{nsid}/set_qos')
        @NvmeofCLICommand(
            "nvmeof namespace set_qos", model=model.RequestStatus, alias="nvmeof ns set_qos",
            success_message_template="Setting QOS limits of namespace {nsid} in {nqn}: Successful")
        @EndpointDoc(
            "set QOS for specified NVMeoF namespace",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "rw_ios_per_second": Param(int, "Read/Write IOPS"),
                "rw_mbytes_per_second": Param(int, "Read/Write MB/s"),
                "r_mbytes_per_second": Param(int, "Read MB/s"),
                "w_mbytes_per_second": Param(int, "Write MB/s"),
                "force": Param(
                    bool,
                    "Set QOS limits even if they were changed by RBD"
                ),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def set_qos(
            self,
            nqn: str,
            nsid: str,
            rw_ios_per_second: Optional[int] = None,
            rw_mbytes_per_second: Optional[int] = None,
            r_mbytes_per_second: Optional[int] = None,
            w_mbytes_per_second: Optional[int] = None,
            force: Optional[bool] = False,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.namespace_set_qos_limits(
                NVMeoFClient.pb2.namespace_set_qos_req(
                    subsystem_nqn=nqn,
                    nsid=int(nsid),
                    rw_ios_per_second=rw_ios_per_second,
                    rw_mbytes_per_second=rw_mbytes_per_second,
                    r_mbytes_per_second=r_mbytes_per_second,
                    w_mbytes_per_second=w_mbytes_per_second,
                    force=force
                )
            )

        @ReadPermission
        @Endpoint('PUT', '{nsid}/change_load_balancing_group')
        @NvmeofCLICommand(
            "nvmeof namespace change_load_balancing_group",
            model=model.RequestStatus,
            alias="nvmeof ns change_load_balancing_group",
            success_message_template=("Changing load balancing group of namespace {nsid} "
                                      "in {nqn} to {load_balancing_group}: Successful")
        )
        @EndpointDoc(
            "set the load balancing group for specified NVMeoF namespace",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "load_balancing_group": Param(int, "Load balancing group", True, None),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def change_load_balancing_group(
            self,
            nqn: str,
            nsid: str,
            load_balancing_group: Optional[int] = None,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.namespace_change_load_balancing_group(
                NVMeoFClient.pb2.namespace_change_load_balancing_group_req(
                    subsystem_nqn=nqn,
                    nsid=int(nsid),
                    anagrpid=load_balancing_group
                )
            )

        @ReadPermission
        @Endpoint('PUT', '{nsid}/resize')
        @EndpointDoc(
            "resize the specified NVMeoF namespace",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "rbd_image_size": Param(int, "RBD image size"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def resize(
            self,
            nqn: str,
            nsid: str,
            rbd_image_size: int,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            mib = 1024 * 1024
            new_size_mib = int((rbd_image_size + mib - 1) / mib)

            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.namespace_resize(
                NVMeoFClient.pb2.namespace_resize_req(
                    subsystem_nqn=nqn,
                    nsid=int(nsid),
                    new_size=new_size_mib
                )
            )

        @NvmeofCLICommand(
            "nvmeof namespace resize",
            model=model.RequestStatus,
            alias="nvmeof ns resize",
            success_message_template=("Resizing namespace {nsid} in {nqn} "
                                      "to {rbd_image_size}: Successful")
        )
        @EndpointDoc(
            "resize the specified NVMeoF namespace",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "rbd_image_size": Param(str, "RBD image size"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def resize_cli(
            self,
            nqn: str,
            nsid: str,
            rbd_image_size: str,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            if rbd_image_size:
                rbd_image_size_b = convert_to_bytes(rbd_image_size, default_unit='MB')
            mib = 1024 * 1024
            rbd_image_size_mb = rbd_image_size_b // mib

            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.namespace_resize(
                NVMeoFClient.pb2.namespace_resize_req(
                    subsystem_nqn=nqn,
                    nsid=int(nsid),
                    new_size=rbd_image_size_mb
                )
            )

        @ReadPermission
        @Endpoint('PUT', '{nsid}/add_host')
        @NvmeofCLICommand(
            "nvmeof namespace add_host",
            model=model.RequestStatus,
            alias="nvmeof ns add_host",
            success_message_template=("Adding host {host_nqn} to "
                                      "namespace {nsid} on {nqn}: Successful")
        )
        @EndpointDoc(
            "Adds a host to the specified NVMeoF namespace",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "host_nqn": Param(str, 'NVMeoF host NQN. Use "*" to allow any host.'),
                "force": Param(
                    bool,
                    "Allow adding the host to the namespace even if the host "
                    "has no access to the subsystem"
                ),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def add_host(
            self,
            nqn: str,
            nsid: str,
            host_nqn: str,
            force: Optional[bool] = None,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.namespace_add_host(
                NVMeoFClient.pb2.namespace_add_host_req(
                    subsystem_nqn=nqn,
                    nsid=int(nsid),
                    host_nqn=host_nqn,
                    force=str_to_bool(force) if force else None
                )
            )

        @ReadPermission
        @Endpoint('PUT', '{nsid}/del_host')
        @NvmeofCLICommand(
            "nvmeof namespace del_host",
            model=model.RequestStatus,
            alias="nvmeof ns del_host",
            success_message_template=("Deleting host {host_nqn} from "
                                      "namespace {nsid} on {nqn}: Successful")
        )
        @EndpointDoc(
            "Removes a host from the specified NVMeoF namespace",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "host_nqn": Param(str, 'NVMeoF host NQN. Use "*" to allow any host.'),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def del_host(
            self,
            nqn: str,
            nsid: str,
            host_nqn: str,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.namespace_delete_host(
                NVMeoFClient.pb2.namespace_delete_host_req(
                    subsystem_nqn=nqn,
                    nsid=int(nsid),
                    host_nqn=host_nqn
                )
            )

        @ReadPermission
        @Endpoint('PUT', '{nsid}/change_visibility')
        @NvmeofCLICommand(
            "nvmeof namespace change_visibility",
            model=model.RequestStatus,
            alias="nvmeof ns change_visibility",
            success_message_template=(
                'Changing visibility of namespace {nsid} in {nqn} to "{auto_visible}": Successful'
            ),
            success_message_map={
                "auto_visible": lambda v, _f: (
                    "visible to all hosts" if str_to_bool(v)
                    else "visible to selected hosts"
                )
            }
        )
        @EndpointDoc(
            "changes the visibility of the specified NVMeoF namespace to all or selected hosts",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "auto_visible": Param(bool, 'True if visible to all hosts'),
                "force": Param(bool, 'True if visible to all hosts', True, False),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def change_visibility(
            self,
            nqn: str,
            nsid: str,
            auto_visible: bool,
            force: Optional[bool] = False,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.namespace_change_visibility(
                NVMeoFClient.pb2.namespace_change_visibility_req(
                    subsystem_nqn=nqn,
                    nsid=int(nsid),
                    auto_visible=str_to_bool(auto_visible),
                    force=str_to_bool(force)
                )
            )

        @ReadPermission
        @Endpoint('PUT', '{nsid}/change_location')
        @NvmeofCLICommand(
            "nvmeof namespace change_location",
            model=model.RequestStatus,
            alias="nvmeof ns change_location",
            success_message_template=(
                'Setting location for namespace {nsid} in {nqn} to "{location}": Successful'
            )
        )
        @EndpointDoc(
            "Change the location of the specified NVMeoF namespace",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "location": Param(str, "Gateway location for namespace"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def change_location(
            self,
            nqn: str,
            nsid: str,
            location: str,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.namespace_change_location(
                NVMeoFClient.pb2.namespace_change_location_req(
                    subsystem_nqn=nqn,
                    nsid=int(nsid),
                    location=location
                )
            )

        @ReadPermission
        @Endpoint('GET', 'list_hosts')
        @NvmeofCLICommand(
            "nvmeof namespace list_hosts",
            model=model.NamespaceHostsList,
            alias="nvmeof ns list_hosts"
        )
        @EndpointDoc(
            "List all NVMeoF namespaces with their allowed hosts",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN", True, None),
                "nsid": Param(str, "NVMeoF Namespace ID to filter by", True, None),
                "uuid": Param(str, "NVMeoF Namespace UUID to filter by", True, None),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @handle_nvmeof_error
        def list_hosts(
            self, nqn: Optional[str] = None, nsid: Optional[str] = None,
            uuid: Optional[str] = None,
            gw_group: Optional[str] = None, server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            ns_list = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=True
            ).stub.list_namespaces(
                NVMeoFClient.pb2.list_namespaces_req(
                    subsystem=nqn,
                    nsid=int(nsid) if nsid else None,
                    uuid=uuid
                )
            )

            # Transform to NamedTuple with only NQN, NSID, and Hosts
            host_infos = []
            for ns in ns_list.namespaces:
                host_infos.append(model.NamespaceHostInfo(
                    nqn=ns.ns_subsystem_nqn or nqn or "",
                    nsid=ns.nsid,
                    hosts=list(ns.hosts)
                ))

            return namedtuple_to_dict(model.NamespaceHostsList(
                status=ns_list.status,
                error_message=ns_list.error_message,
                namespaces=host_infos
            ))

        @ReadPermission
        @Endpoint('GET', 'list_locations')
        @NvmeofCLICommand(
            "nvmeof namespace list_locations",
            model=model.NamespaceLocationsList,
            alias="nvmeof ns list_locations"
        )
        @EndpointDoc(
            "List namespace distribution per site locations",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN", True, None),
                "nsid": Param(str, "NVMeoF Namespace ID to filter by", True, None),
                "uuid": Param(str, "NVMeoF Namespace UUID to filter by", True, None),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @handle_nvmeof_error
        def list_locations(
            self, nqn: Optional[str] = None, nsid: Optional[str] = None,
            uuid: Optional[str] = None,
            gw_group: Optional[str] = None, server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            ns_list = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=True
            ).stub.list_namespaces(
                NVMeoFClient.pb2.list_namespaces_req(
                    subsystem=nqn,
                    nsid=int(nsid) if nsid else None,
                    uuid=uuid
                )
            )

            # Aggregate namespaces by subsystem, load balancing group, and location
            location_counts: Dict[Tuple[str, int, str], int] = {}
            for ns in ns_list.namespaces:
                subsystem_nqn = ns.ns_subsystem_nqn or nqn or ""
                lb_group = ns.load_balancing_group if ns.load_balancing_group else 0
                location = ns.location if ns.location else "<default>"

                key = (subsystem_nqn, lb_group, location)
                location_counts[key] = location_counts.get(key, 0) + 1

            # Convert to NamedTuple list
            location_infos = []
            for (subsystem_nqn, lb_group, location), count in sorted(location_counts.items()):
                location_infos.append(model.NamespaceLocationInfo(
                    subsystem=subsystem_nqn,
                    load_balancing_group=lb_group,
                    location=location,
                    namespace_count=count
                ))

            return namedtuple_to_dict(model.NamespaceLocationsList(
                status=ns_list.status,
                error_message=ns_list.error_message,
                locations=location_infos
            ))

        @ReadPermission
        @Endpoint('PUT', '{nsid}/set_auto_resize')
        @NvmeofCLICommand(
            "nvmeof namespace set_auto_resize",
            model=model.RequestStatus,
            alias="nvmeof ns set_auto_resize",
            success_message_template=(
                'Setting auto resize flag for namespace {nsid} '
                'in {nqn} to "{auto_resize_text}": Successful'
            ),
            success_message_map={
                "auto_resize_text": lambda _v, f: (
                    "auto resize namespace" if str_to_bool(f.get("auto_resize_enabled"))
                    else "do not auto resize namespace"
                )
            }
        )
        @EndpointDoc(
            "Enable or disable namespace auto resize when RBD image is resized",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "auto_resize_enabled": Param(
                    bool,
                    'Enable or disable auto resize of '
                    'namespace when RBD image is resized'
                ),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def set_auto_resize(
            self,
            nqn: str,
            nsid: str,
            auto_resize_enabled: bool,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.namespace_set_auto_resize(
                NVMeoFClient.pb2.namespace_set_auto_resize_req(
                    subsystem_nqn=nqn,
                    nsid=int(nsid),
                    auto_resize=str_to_bool(auto_resize_enabled)
                )
            )

        @ReadPermission
        @Endpoint('PUT', '{nsid}/set_rbd_trash_image')
        @NvmeofCLICommand(
            "nvmeof namespace set_rbd_trash_image",
            model=model.RequestStatus,
            alias="nvmeof ns set_rbd_trash_image",
            success_message_template=(
                'Setting RBD trash image flag for namespace {nsid} '
                'in {nqn} to "{trash_text}": Successful'
            ),
            success_message_map={
                "trash_text": lambda _v, f: (
                    "trash on namespace deletion" if str_to_bool(f.get("rbd_trash_image_on_delete"))
                    else "do not trash on namespace deletion"
                )
            }
        )
        @EndpointDoc(
            "changes the trash image on delete of the specified NVMeoF \
                namespace to all or selected hosts",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "rbd_trash_image_on_delete": Param(bool, 'True if active'),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def set_rbd_trash_image(
            self,
            nqn: str,
            nsid: str,
            rbd_trash_image_on_delete: bool,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False,
            ).stub.namespace_set_rbd_trash_image(
                NVMeoFClient.pb2.namespace_set_rbd_trash_image_req(
                    subsystem_nqn=nqn,
                    nsid=int(nsid),
                    trash_image=str_to_bool(rbd_trash_image_on_delete)
                )
            )

        @ReadPermission
        @Endpoint('PUT', '{nsid}/refresh_size')
        @NvmeofCLICommand(
            "nvmeof namespace refresh_size", model=model.RequestStatus,
            alias="nvmeof ns refresh_size",
            success_message_template="Refreshing size for namespace {nsid} in {nqn}: Successful"
        )
        @EndpointDoc(
            "refresh the specified NVMeoF namespace to current RBD image size",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def refresh_size(
            self,
            nqn: str,
            nsid: str,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.namespace_resize(
                NVMeoFClient.pb2.namespace_resize_req(
                    subsystem_nqn=nqn,
                    nsid=int(nsid),
                    new_size=0
                )
            )

        @ReadPermission
        @Endpoint('PUT', '{nsid}/unpin')
        @NvmeofCLICommand(
            "nvmeof namespace unpin",
            model=model.RequestStatus,
            alias="nvmeof ns unpin",
            success_message_template=(
                'Unpinning load balancing group for namespace {nsid} '
                'in {nqn}: Successful'
            ),
        )
        @EndpointDoc(
            "Unpin namespace load balancing group",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def unpin_ns(
            self,
            nqn: str,
            nsid: str,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.namespace_unpin(
                NVMeoFClient.pb2.namespace_unpin_req(subsystem_nqn=nqn, nsid=int(nsid),)
            )

        @pick("namespaces", first=True)
        @NvmeofCLICommand(
            "nvmeof namespace update", model.NamespaceList, alias="nvmeof ns update"
        )
        @EndpointDoc(
            "Update an existing NVMeoF namespace",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "rbd_image_size": Param(int, "RBD image size"),
                "load_balancing_group": Param(int, "Load balancing group"),
                "rw_ios_per_second": Param(int, "Read/Write IOPS"),
                "rw_mbytes_per_second": Param(int, "Read/Write MB/s"),
                "r_mbytes_per_second": Param(int, "Read MB/s"),
                "w_mbytes_per_second": Param(int, "Write MB/s"),
                "trash_image": Param(bool, "Trash RBD image after removing namespace"),
                "location": Param(str, "Namespace location"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.NamespaceList)
        @handle_nvmeof_error
        def update(
            self,
            nqn: str,
            nsid: str,
            rbd_image_size: Optional[int] = None,
            load_balancing_group: Optional[int] = None,
            rw_ios_per_second: Optional[int] = None,
            rw_mbytes_per_second: Optional[int] = None,
            r_mbytes_per_second: Optional[int] = None,
            w_mbytes_per_second: Optional[int] = None,
            trash_image: Optional[bool] = None,
            location: Optional[str] = None,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None,
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            contains_failure = False

            if rbd_image_size:
                mib = 1024 * 1024
                new_size_mib = int((rbd_image_size + mib - 1) / mib)

                resp = FailoverNVMeoFClient(
                    gw_group=gw_group,
                    server_address=server_address,
                    idempotent=False
                ).stub.namespace_resize(
                    NVMeoFClient.pb2.namespace_resize_req(
                        subsystem_nqn=nqn,
                        nsid=int(nsid),
                        new_size=new_size_mib
                    )
                )
                if resp.status != 0:
                    contains_failure = True

            if load_balancing_group:
                resp = FailoverNVMeoFClient(
                    gw_group=gw_group,
                    server_address=server_address,
                    idempotent=False
                ).stub.namespace_change_load_balancing_group(
                    NVMeoFClient.pb2.namespace_change_load_balancing_group_req(
                        subsystem_nqn=nqn,
                        nsid=int(nsid),
                        anagrpid=load_balancing_group
                    )
                )
                if resp.status != 0:
                    contains_failure = True

            if rw_ios_per_second or rw_mbytes_per_second or r_mbytes_per_second \
               or w_mbytes_per_second:
                resp = FailoverNVMeoFClient(
                    gw_group=gw_group,
                    server_address=server_address,
                    idempotent=False
                ).stub.namespace_set_qos_limits(
                    NVMeoFClient.pb2.namespace_set_qos_req(
                        subsystem_nqn=nqn,
                        nsid=int(nsid),
                        rw_ios_per_second=rw_ios_per_second,
                        rw_mbytes_per_second=rw_mbytes_per_second,
                        r_mbytes_per_second=r_mbytes_per_second,
                        w_mbytes_per_second=w_mbytes_per_second
                    )
                )
                if resp.status != 0:
                    contains_failure = True

            if trash_image is not None:
                resp = FailoverNVMeoFClient(
                    gw_group=gw_group,
                    server_address=server_address,
                    idempotent=False
                ).stub.namespace_set_rbd_trash_image(
                    NVMeoFClient.pb2.namespace_set_rbd_trash_image_req(
                        subsystem_nqn=nqn,
                        nsid=int(nsid),
                        trash_image=str_to_bool(trash_image)
                    )
                )
                if resp.status != 0:
                    contains_failure = True

            if location is not None:
                resp = FailoverNVMeoFClient(
                    gw_group=gw_group,
                    server_address=server_address,
                    idempotent=False
                ).stub.namespace_change_location(
                    NVMeoFClient.pb2.namespace_change_location_req(
                        subsystem_nqn=nqn,
                        nsid=int(nsid),
                        location=location
                    )
                )
                if resp.status != 0:
                    contains_failure = True

            if contains_failure:
                cherrypy.response.status = 202

            response = FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address,
                idempotent=True
            ).stub.list_namespaces(
                NVMeoFClient.pb2.list_namespaces_req(subsystem=nqn, nsid=int(nsid))
            )
            return response

        @empty_response
        @NvmeofCLICommand(
            "nvmeof namespace del",
            model.RequestStatus,
            alias="nvmeof ns del",
            success_message_template="Deleting namespace {nsid} from {nqn}: Successful")
        @EndpointDoc(
            "Delete an existing NVMeoF namespace",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "nsid": Param(str, "NVMeoF Namespace ID"),
                "force": Param(bool, "Force remove the RBD image", True, False),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def delete(
            self,
            nqn: str,
            nsid: str,
            force: Optional[bool] = False,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None,
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.namespace_delete(
                NVMeoFClient.pb2.namespace_delete_req(
                    subsystem_nqn=nqn,
                    nsid=int(nsid),
                    i_am_sure=str_to_bool(force)
                )
            )

    def _normalize_enum_key(val):
        return val.replace("_", " ").title()

    def _update_hosts(hosts_info_resp):
        if hosts_info_resp.get('allow_any_host'):
            hosts_info_resp['hosts'].insert(0, {"nqn": "*"})
        hosts = hosts_info_resp.get('hosts')
        if not hosts:
            hosts = []
        for h in hosts:
            orig = h.get("dhchap_controller_origin")
            if orig:
                h["dhchap_controller_origin"] = _normalize_enum_key(orig)
        return hosts_info_resp

    @APIRouter("/nvmeof/subsystem/{nqn}/host", Scope.NVME_OF)
    @APIDoc("NVMe-oF Subsystem Host Allowlist Management API",
            "NVMe-oF Subsystem Host Allowlist")
    class NVMeoFHost(RESTController):
        @pick('hosts')
        @NvmeofCLICommand("nvmeof host list", model.HostsInfo)
        @EndpointDoc(
            "List all allowed hosts for an NVMeoF subsystem",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.HostsInfo, finalize=_update_hosts)
        @handle_nvmeof_error
        def list(
            self, nqn: str,
            gw_group: Optional[str] = None, server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=True
            ).stub.list_hosts(NVMeoFClient.pb2.list_hosts_req(subsystem=nqn, clear_alerts=False))

        @empty_response
        @NvmeofCLICommand(
            "nvmeof host add",
            model.RequestStatus,
            success_message_fn=partial(
                format_host_updates,
                template_wildcard="Allowing open host access to {nqn}: Successful",
                template_item="Adding host {host_nqn} to {nqn}: Successful",
            ),
        )
        @EndpointDoc(
            "Allow hosts to access an NVMeoF subsystem",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "host_nqn": Param(str, 'NVMeoF host NQN. Use "*" to allow any host.'),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def create(
            self, nqn: str, host_nqn: str, dhchap_key: Optional[str] = None,
            dhchap_controller_key: Optional[str] = None,
            psk: Optional[str] = None, gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.add_host(
                NVMeoFClient.pb2.add_host_req(
                    subsystem_nqn=nqn,
                    host_nqn=host_nqn,
                    dhchap_key=dhchap_key,
                    dhchap_ctrlr_key=dhchap_controller_key,
                    psk=psk
                )
            )

        @empty_response
        @NvmeofCLICommand(
            "nvmeof host del",
            model.RequestStatus,
            success_message_fn=partial(
                format_host_updates,
                template_wildcard="Disabling open host access to {nqn}: Successful",
                template_item="Removing host {host_nqn} access from {nqn}: Successful",
            ),
        )
        @EndpointDoc(
            "Disallow hosts from accessing an NVMeoF subsystem",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "host_nqn": Param(str, 'NVMeoF host NQN. Use "*" to disallow any host.'),
                "force": Param(
                    bool,
                    "Delete the host even if it used in a namespace netmask",
                    True, False),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
                "keep_connections": Param(
                    bool,
                    "Do not disconnect existing connections from that host",
                    True, False),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def delete(self, nqn: str, host_nqn: str, force: Optional[bool] = False,
                   gw_group: Optional[str] = None,
                   server_address: Optional[str] = None,
                   traddr: Optional[str] = None,
                   keep_connections: Optional[bool] = False):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.remove_host(
                NVMeoFClient.pb2.remove_host_req(
                    subsystem_nqn=nqn,
                    host_nqn=host_nqn,
                    force=force,
                    keep_connections=keep_connections
                )
            )

        @empty_response
        @Endpoint('PUT', '{host_nqn}/change_key')
        @UpdatePermission
        @NvmeofCLICommand(
            "nvmeof host change_key",
            model.RequestStatus,
            success_message_template=("Changing key for host {host_nqn} "
                                      "on subsystem {nqn}: Successful")
        )
        @EndpointDoc(
            "Change host DH-HMAC-CHAP key",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "host_nqn": Param(str, 'NVMeoF host NQN'),
                "dhchap_key": Param(str, 'Host DH-HMAC-CHAP key'),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def change_key(
            self, nqn: str, host_nqn: str, dhchap_key: str,
            gw_group: Optional[str] = None, server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.change_host_key(
                NVMeoFClient.pb2.change_host_key_req(
                    subsystem_nqn=nqn,
                    host_nqn=host_nqn,
                    dhchap_key=dhchap_key,
                    dhchap_ctrlr_key="-"
                )
            )

        @empty_response
        @Endpoint('PUT', '{host_nqn}/change_controller_key')
        @UpdatePermission
        @NvmeofCLICommand(
            "nvmeof host change_controller_key",
            model.RequestStatus,
            success_message_template=("Changing controller key for host {host_nqn} "
                                      "on subsystem {nqn}: Successful")
        )
        @EndpointDoc(
            "Change host DH-HMAC-CHAP controller key",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "host_nqn": Param(str, 'NVMeoF host NQN'),
                "dhchap_controller_key": Param(str, 'Host DH-HMAC-CHAP controller key'),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def change_controller_key(
            self, nqn: str, host_nqn: str, dhchap_controller_key: str,
            gw_group: Optional[str] = None, server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.change_host_key(
                NVMeoFClient.pb2.change_host_key_req(
                    subsystem_nqn=nqn,
                    host_nqn=host_nqn,
                    dhchap_key="-",
                    dhchap_ctrlr_key=dhchap_controller_key
                )
            )

        @empty_response
        @Endpoint('PUT', '{host_nqn}/del_key')
        @UpdatePermission
        @NvmeofCLICommand(
            "nvmeof host del_key",
            model.RequestStatus,
            success_message_template=("Deleting key for host {host_nqn} "
                                      "on subsystem {nqn}: Successful")
        )
        @EndpointDoc(
            "Delete host DH-HMAC-CHAP key",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "host_nqn": Param(str, 'NVMeoF host NQN.'),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def del_key(
            self, nqn: str, host_nqn: str, gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.change_host_key(
                NVMeoFClient.pb2.change_host_key_req(
                    subsystem_nqn=nqn,
                    host_nqn=host_nqn,
                    dhchap_key=None,
                    dhchap_ctrlr_key="-"
                )
            )

        @empty_response
        @Endpoint('PUT', '{host_nqn}/del_controller_key')
        @UpdatePermission
        @NvmeofCLICommand(
            "nvmeof host del_controller_key",
            model.RequestStatus,
            success_message_template=("Deleting controller key for host {host_nqn} "
                                      "on subsystem {nqn}: Successful")
        )
        @EndpointDoc(
            "Delete host DH-HMAC-CHAP controller key",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "host_nqn": Param(str, 'NVMeoF host NQN.'),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.RequestStatus)
        @handle_nvmeof_error
        def del_controller_key(
            self, nqn: str, host_nqn: str, gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=False
            ).stub.change_host_key(
                NVMeoFClient.pb2.change_host_key_req(
                    subsystem_nqn=nqn,
                    host_nqn=host_nqn,
                    dhchap_key="-",
                    dhchap_ctrlr_key=None
                )
            )

    def _update_connections(connection_list_resp):
        conns = connection_list_resp.get('connections')
        if not conns:
            conns = []
        for con in conns:
            orig = con.get("dhchap_controller_origin")
            if orig:
                con["dhchap_controller_origin"] = _normalize_enum_key(
                    orig)
        return connection_list_resp

    @APIRouter("/nvmeof/subsystem/{nqn}/connection", Scope.NVME_OF)
    @APIDoc("NVMe-oF Subsystem Connection Management API", "NVMe-oF Subsystem Connection")
    class NVMeoFConnection(RESTController):
        @pick("connections")
        @NvmeofCLICommand("nvmeof connection list", model.ConnectionList)
        @EndpointDoc(
            "List all NVMeoF Subsystem Connections",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.ConnectionList, finalize=_update_connections)
        @handle_nvmeof_error
        def list(self, nqn: Optional[str] = None,
                 gw_group: Optional[str] = None, server_address: Optional[str] = None,
                 traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            if not nqn:
                nqn = '*'
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=True
            ).stub.list_connections(NVMeoFClient.pb2.list_connections_req(subsystem=nqn))

        @NvmeofCLICommand(
            "nvmeof connection get_io_statistics",
            model.ConnectionIOStatistics,
            success_message_template="Please use JSON format to see the statistics"
        )
        @EndpointDoc(
            "Get the IO statistics for a connection",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "host_nqn": Param(str, "NVMeoF host NQN"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address"),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.ConnectionIOStatistics)
        @handle_nvmeof_error
        def get_io_stats(
            self,
            nqn: str,
            host_nqn: str,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr,
                require=True
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=True
            ).stub.get_connection_io_statistics(
                NVMeoFClient.pb2.get_connection_io_statistics_req(
                    subsystem_nqn=nqn,
                    host_nqn=host_nqn,
                    reset=False
                )
            )

        @NvmeofCLICommand(
            "nvmeof connection get_extended_io_statistics",
            model.ConnectionExtendedIOStatistics,
            success_message_template="Please use JSON format to see the statistics"
        )
        @EndpointDoc(
            "Get extended IO statistics",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN", True, None),
                "host_nqn": Param(str, "NVMeoF host NQN", True, None),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
                "verbose_statistics_mode": Param(bool,
                                                 "Enable verbose per-bucket statistics",
                                                 True, False),
            },
        )
        @convert_to_model(model.ConnectionExtendedIOStatistics)
        @handle_nvmeof_error
        def get_extended_io_stats(
            self,
            nqn: Optional[str] = None,
            host_nqn: Optional[str] = None,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None,
            verbose_statistics_mode: Optional[bool] = False
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address, idempotent=True
            ).stub.get_connection_extended_io_statistics(
                NVMeoFClient.pb2.get_connection_extended_io_statistics_req(
                    subsystem_nqn=nqn,
                    host_nqn=host_nqn,
                    reset=False,
                    verbose=verbose_statistics_mode
                )
            )

        @NvmeofCLICommand(
            "nvmeof connection reset_io_statistics",
            model.ConnectionIOStatistics,
            success_message_template=(
                "Resetting host's {host_nqn} in {nqn} IO statistics: Successful"
            )
        )
        @EndpointDoc(
            "Reset the IO statistics for a connection",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN"),
                "host_nqn": Param(str, "NVMeoF host NQN"),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address"),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.ConnectionIOStatistics)
        @handle_nvmeof_error
        def reset_io_stats(
            self,
            nqn: str,
            host_nqn: str,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr,
                require=True
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address,
                idempotent=False
            ).stub.get_connection_io_statistics(
                NVMeoFClient.pb2.get_connection_io_statistics_req(
                    subsystem_nqn=nqn,
                    host_nqn=host_nqn,
                    reset=True
                )
            )

        @NvmeofCLICommand(
            "nvmeof connection reset_extended_io_statistics",
            model.ConnectionExtendedIOStatistics,
            success_message_template=(
                "Resetting IO statistics: Successful"
            )
        )
        @EndpointDoc(
            "Reset the IO statistics",
            parameters={
                "nqn": Param(str, "NVMeoF subsystem NQN", True, None),
                "host_nqn": Param(str, "NVMeoF host NQN", True, None),
                "gw_group": Param(str, "NVMeoF gateway group", True, None),
                "server_address": Param(str, "NVMeoF gateway address", True, None),
                "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
            },
        )
        @convert_to_model(model.ConnectionExtendedIOStatistics)
        @handle_nvmeof_error
        def reset_extended_io_stats(
            self,
            nqn: Optional[str] = None,
            host_nqn: Optional[str] = None,
            gw_group: Optional[str] = None,
            server_address: Optional[str] = None,
            traddr: Optional[str] = None
        ):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            return FailoverNVMeoFClient(
                gw_group=gw_group,
                server_address=server_address,
                idempotent=False
            ).stub.get_connection_extended_io_statistics(
                NVMeoFClient.pb2.get_connection_extended_io_statistics_req(
                    subsystem_nqn=nqn,
                    host_nqn=host_nqn,
                    reset=True
                )
            )

    @UIRouter('/nvmeof', Scope.NVME_OF)
    class NVMeoFTcpUI(BaseController):
        @Endpoint('GET', '/status')
        @ReadPermission
        @EndpointDoc("Display NVMe/TCP service status",
                     responses={200: NVME_SCHEMA})
        def status(self) -> dict:
            status: Dict[str, Any] = {'available': True, 'message': None}
            orch_backend = mgr.get_module_option_ex('orchestrator', 'orchestrator')
            if orch_backend == 'cephadm':
                orch = OrchClient.instance()
                orch_status = orch.status()
                if not orch_status['available']:
                    status["available"] = False
                    status["message"] = 'Orchestrator is not available'
            return status
        # UI API for adding one or more than one hosts to subsystem

        @Endpoint('POST', "/subsystem/{subsystem_nqn}/host")
        @EndpointDoc("Add one or more initiator hosts to an NVMeoF subsystem",
                     parameters={
                         'subsystem_nqn': (str, 'Subsystem NQN'),
                         "allow_all": Param(bool, 'Allow all hosts. Default is True.'),
                         "hosts": Param(List, 'List containg host nqn and dhchap key'),
                         "gw_group": Param(str, "NVMeoF gateway group"),
                         "server_address": Param(str, "NVMeoF gateway address", True, None),
                         "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
                     })
        @empty_response
        @handle_nvmeof_error
        @CreatePermission
        def add(self, subsystem_nqn: str,
                gw_group: str,
                hosts: Optional[list[dict]] = None,
                allow_all: bool = True,
                server_address: Optional[str] = None,
                traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            response = None

            if allow_all:
                return FailoverNVMeoFClient(
                    gw_group=gw_group,
                    server_address=server_address, idempotent=False
                ).stub.add_host(
                    NVMeoFClient.pb2.add_host_req(
                        subsystem_nqn=subsystem_nqn,
                        host_nqn="*",
                        dhchap_key=None
                    )
                )

            for h in (hosts or []):
                nqn = h["host_nqn"]
                key = h.get("dhchap_key")

                response = FailoverNVMeoFClient(
                    gw_group=gw_group,
                    server_address=server_address, idempotent=False
                ).stub.add_host(
                    NVMeoFClient.pb2.add_host_req(
                        subsystem_nqn=subsystem_nqn,
                        host_nqn=nqn,
                        dhchap_key=key
                    )
                )
                if response.status != 0:
                    return response
            return response

        # UI API for deleting one or more than one hosts to subsystem

        @Endpoint(method='DELETE', path="/subsystem/{subsystem_nqn}/host/{host_nqn}")
        @EndpointDoc("Remove on or more initiator hosts from an NVMeoF subsystem",
                     parameters={
                         "subsystem_nqn": Param(str, "NVMeoF subsystem NQN"),
                         "host_nqn": Param(str, 'Comma separated list of NVMeoF host NQN.'),
                         "gw_group": Param(str, "NVMeoF gateway group"),
                         "server_address": Param(str, "NVMeoF gateway address", True, None),
                         "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
                     })
        @empty_response
        @handle_nvmeof_error
        @DeletePermission
        def remove(self, subsystem_nqn: str,
                   host_nqn: str,
                   gw_group: str,
                   server_address: Optional[str] = None,
                   traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            response = None
            to_delete_nqns = host_nqn.split(',')

            for del_nqn in to_delete_nqns:
                response = FailoverNVMeoFClient(
                    gw_group=gw_group,
                    server_address=server_address, idempotent=False
                ).stub.remove_host(
                    NVMeoFClient.pb2.remove_host_req(subsystem_nqn=subsystem_nqn, host_nqn=del_nqn)
                )
                if response.status != 0:
                    return response
                logger.info("removed host %s from subsystem %s", del_nqn, subsystem_nqn)

            return response
        # UI API for adding one or more than one hosts to namespace

        @Endpoint('POST', "/namespace/{nsid}/host")
        @EndpointDoc("Add one or more initiator hosts to an NVMeoF subsystem",
                     parameters={
                         "subsystem_nqn": Param(str, "NVMeoF subsystem NQN"),
                         "nsid": Param(str, "NVMeoF Namespace ID"),
                         "host_nqn": Param(str, 'Comma separated list of NVMeoF host NQN.'),
                         "force": Param(
                             bool,
                             "Allow adding the host to the namespace even if the host "
                             "has no access to the subsystem"
                         ),
                         "gw_group": Param(str, "NVMeoF gateway group", True, None),
                         "server_address": Param(str, "NVMeoF gateway address", True, None),
                         "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
                     })
        @empty_response
        @handle_nvmeof_error
        @CreatePermission
        def add_namesapce_initiator(self, nsid: str,
                                    subsystem_nqn: str,
                                    gw_group: str,
                                    host_nqn: str = "",
                                    force: Optional[bool] = None,
                                    server_address: Optional[str] = None,
                                    traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            response = None
            all_host_nqns = host_nqn.split(',')
            force = str_to_bool(force) if force else None

            for nqn in all_host_nqns:
                response = FailoverNVMeoFClient(
                    gw_group=gw_group,
                    server_address=server_address, idempotent=False
                ).stub.namespace_add_host(
                    NVMeoFClient.pb2.namespace_add_host_req(
                        subsystem_nqn=subsystem_nqn,
                        nsid=int(nsid),
                        host_nqn=nqn,
                        force=force
                    )
                )
                if response.status != 0:
                    return response
            return response
        # UI API for deleting one or more than one hosts to namespace

        @Endpoint(method='DELETE', path="/namespace/{nsid}/host")
        @EndpointDoc("Remove on or more initiator hosts from an NVMeoF subsystem",
                     parameters={
                         "subsystem_nqn": Param(str, "NVMeoF subsystem NQN"),
                         "nsid": Param(str, "NVMeoF Namespace ID"),
                         "host_nqn": Param(str, 'Comma separated list of NVMeoF host NQN.'),
                         "gw_group": Param(str, "NVMeoF gateway group", True, None),
                         "server_address": Param(str, "NVMeoF gateway address", True, None),
                         "traddr": Param(str, "NVMeoF gateway address (deprecated)", True, None),
                     })
        @empty_response
        @handle_nvmeof_error
        @DeletePermission
        def remove_namespace_initiator(self,
                                       nsid: str,
                                       subsystem_nqn: str,
                                       host_nqn: str,
                                       gw_group: str,
                                       server_address: Optional[str] = None,
                                       traddr: Optional[str] = None):
            server_address = resolve_nvmeof_server_address(
                server_address=server_address,
                traddr=traddr
            )
            response = None
            to_delete_nqns = host_nqn.split(',')

            for del_nqn in to_delete_nqns:
                response = FailoverNVMeoFClient(
                    gw_group=gw_group,
                    server_address=server_address, idempotent=False
                ).stub.namespace_delete_host(
                    NVMeoFClient.pb2.namespace_delete_host_req(
                        subsystem_nqn=subsystem_nqn,
                        nsid=int(nsid),
                        host_nqn=del_nqn
                    )
                )
                if response.status != 0:
                    return response
                logger.info("removed host %s from namespace %s", del_nqn, nsid)

            return response
