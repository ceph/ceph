import cherrypy
import cephadm.cherrypy_compression_in  # noqa: F401
import json
import math
import socket
import ssl
import threading
import time

from orchestrator import DaemonDescriptionStatus, OrchestratorError, OrchestratorEvent
from orchestrator._interface import daemon_type_to_service
from ceph.utils import datetime_now, http_req
from ceph.deployment.inventory import Devices
from ceph.deployment.service_spec import ServiceSpec, PlacementSpec, CertificateSource
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec, DaemonDeployContext
from mgr_util import test_port_allocation, PortAlreadyInUse
from mgr_util import verify_tls_files
import tempfile
from cephadm.services.service_registry import service_registry
from cephadm.services.agent import CephadmAgent
from cephadm.tlsobject_types import TLSCredentials
from cephadm.utils import get_node_proxy_status_value

from urllib.error import HTTPError, URLError
from typing import Any, Dict, List, Set, TYPE_CHECKING, Optional, MutableMapping, IO, Tuple

if TYPE_CHECKING:
    from cephadm.module import CephadmOrchestrator


CEPHADM_AGENT_CERT_DURATION = (365 * 5)

# Timeout in seconds for each step of a mgr->agent message (TCP connect, TLS
# handshake, send, reply). A host that drops packets can't hold a message
# thread longer than a few multiples of this.
AGENT_MESSAGE_TIMEOUT = 10.0
# Pause before the single retry of a refused connection, which covers an
# agent whose listener is still starting after a deploy.
AGENT_MESSAGE_RETRY_WAIT = 2.0

# Wall-clock time (seconds since the epoch) at which the agent sent a report.
AGENT_SENT_AT_HEADER = 'X-Cephadm-Agent-Sent-At'


def _agent_sent_at() -> Optional[float]:
    """Return the agent send time of the current request, or None if the
    header is missing or invalid (older agents do not send it)."""
    try:
        value = cherrypy.request.headers.get(AGENT_SENT_AT_HEADER)
        if value is None:
            return None
        sent_at = float(value)
    except (AttributeError, TypeError, ValueError):
        return None
    return sent_at if math.isfinite(sent_at) else None


def _agent_stats_request_start(mgr: "CephadmOrchestrator", endpoint: str) -> None:
    """Start lightweight diagnostics for requests sharing the agent HTTP pool."""
    stats = getattr(mgr, 'agent_metadata_stats', None)
    if stats:
        if endpoint == 'data':
            stats.begin_agent_request()
        elif endpoint == 'node-proxy':
            stats.record_node_proxy_request()

    # Sample at request start in addition to the periodic HTTP-server sample so
    # short bursts are less likely to be missed. Diagnostics must not affect the
    # request if the server is not fully initialized.
    pool_sample = None
    http_server = getattr(mgr, 'http_server', None)
    if http_server:
        try:
            pool_sample = http_server._sample_agent_pool()
        except Exception:
            pass
    if stats and endpoint == 'data' and pool_sample is not None:
        stats.record_request_pool_start(*pool_sample)


def _agent_stats_request_end(mgr: "CephadmOrchestrator", endpoint: str) -> None:
    """Finish request diagnostics. Only /data has a request latency context."""
    if endpoint != 'data':
        return
    stats = getattr(mgr, 'agent_metadata_stats', None)
    if stats:
        stats.finish_agent_request(error=_response_is_error())


def _response_is_error() -> bool:
    """True when the /data response is not a 2xx (e.g. 413/415/500)."""
    try:
        return not 200 <= int(str(cherrypy.response.status).split()[0]) < 300
    except Exception:
        return False


# These tools are enabled only on the /data and /node-proxy mounts below.
# on_start_resource runs before json_in parses the request body, so /data timing
# includes JSON parsing as well as handler execution.
cherrypy.tools.cephadm_agent_stats_start = cherrypy.Tool(
    'on_start_resource', _agent_stats_request_start
)
cherrypy.tools.cephadm_agent_stats_end = cherrypy.Tool(
    'on_end_request', _agent_stats_request_end
)


class AgentEndpoint:

    DEFAULT_AGENT_TASK_DURATION_SECONDS = 2
    # Upper bound on how long an agent waits for the reply to a report. Keeps
    # an agent stuck on a hung mgr from waiting a whole (possibly long)
    # report period before it can notice a new target.
    MAX_REPORT_TIMEOUT_SECONDS = 120
    # Allowance for clock skew between agent hosts and the mgr when deciding
    # that an agent has stopped waiting for its reply.
    STALE_REPORT_SKEW_MARGIN_SECONDS = 5
    # Listen backlog of the endpoint socket (cheroot default: 5). Large enough
    # for an ACK fan-out to every host of a few-hundred-host cluster; the
    # kernel caps it at net.core.somaxconn.
    LISTEN_BACKLOG = 512

    def __init__(self, mgr: "CephadmOrchestrator") -> None:
        self.mgr = mgr
        self.server_port = 7150
        self.server_addr = self.mgr.get_mgr_ip()
        self.key_file: IO[bytes]
        self.cert_file: IO[bytes]
        # Client TLS context used by the mgr to connect to the agents. It is
        # shared by all the agent message threads and rebuilt only when the
        # root CA or the mgr agent credentials change.
        self._client_ssl_lock = threading.Lock()
        self._client_ssl_ctx: Optional[ssl.SSLContext] = None
        self._client_ssl_ctx_key: Optional[Tuple[str, str, str]] = None

    def get_cherrypy_config(self) -> Dict:
        config = {
            '/': {
                'tools.trailing_slash.on': False
            }
        }
        return config

    def configure_routes(self, config: Dict) -> List[tuple]:
        def with_stats(endpoint: str) -> Dict:
            mount_config = {path: dict(values) for path, values in config.items()}
            root_config = mount_config.setdefault('/', {})
            root_config.update({
                'tools.cephadm_agent_stats_start.on': True,
                'tools.cephadm_agent_stats_start.mgr': self.mgr,
                'tools.cephadm_agent_stats_start.endpoint': endpoint,
                'tools.cephadm_agent_stats_end.on': True,
                'tools.cephadm_agent_stats_end.mgr': self.mgr,
                'tools.cephadm_agent_stats_end.endpoint': endpoint,
            })
            return mount_config

        return [
            (self.host_data, '/data', with_stats('data')),
            (self.node_proxy_endpoint, '/node-proxy', with_stats('node-proxy')),
        ]

    def get_server_options(self) -> Dict[str, Any]:
        """cheroot server options for the agent endpoint."""
        return {'request_queue_size': self.LISTEN_BACKLOG}

    def configure_tls(self) -> Dict[str, Any]:
        self.mgr.cert_mgr.register_self_signed_cert_key_pair(CephadmAgent.TYPE)
        tls_pair = self._get_agent_certificates()
        self.cert_file = tempfile.NamedTemporaryFile()
        self.cert_file.write(tls_pair.cert.encode('utf-8'))
        self.cert_file.flush()  # cert_tmp must not be gc'ed

        self.key_file = tempfile.NamedTemporaryFile()
        self.key_file.write(tls_pair.key.encode('utf-8'))
        self.key_file.flush()  # pkey_tmp must not be gc'ed

        verify_tls_files(self.cert_file.name, self.key_file.name)
        return {
            'cert': self.cert_file.name,
            'key': self.key_file.name,
            # Agents open a new connection for every report. Done on the
            # accept thread, their handshakes queue up behind each other as
            # the cluster grows.
            'defer_handshake': True,
        }

    def _get_agent_certificates(self) -> TLSCredentials:
        host = self.mgr.get_hostname()
        # get/check/generate/save under the cert manager's pair lock, so the
        # listener and the client context cannot end up with a cert and key
        # from different generations
        return self.mgr.cert_mgr.get_or_create_self_signed_cert(
            CephadmAgent.TYPE, host, None, host, self.mgr.get_mgr_ip(),
            duration_in_days=CEPHADM_AGENT_CERT_DURATION)

    def get_client_ssl_context(self) -> ssl.SSLContext:
        """Return the TLS context the mgr uses to connect to the agents.

        The agent listener only checks that the client certificate is signed
        by the cephadm root CA, so the mgr presents its agent endpoint
        credentials, which are generated once and stored by the cert manager.
        The context is cached and rebuilt only when the root CA or those
        credentials change.
        """
        with self._client_ssl_lock:
            # Registering is idempotent; configure_tls() normally did it already.
            self.mgr.cert_mgr.register_self_signed_cert_key_pair(CephadmAgent.TYPE)
            root_ca = self.mgr.cert_mgr.get_root_ca()
            tls_creds = self._get_agent_certificates()
            ctx_key = (root_ca, tls_creds.cert, tls_creds.key)
            if self._client_ssl_ctx is not None and self._client_ssl_ctx_key == ctx_key:
                return self._client_ssl_ctx

            ssl_ctx = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cadata=root_ca)
            ssl_ctx.verify_mode = ssl.CERT_REQUIRED
            ssl_ctx.check_hostname = True
            # load_cert_chain() only accepts file paths; the files are only
            # needed while the chain is loaded into the context.
            with tempfile.NamedTemporaryFile() as cert_tmp, tempfile.NamedTemporaryFile() as key_tmp:
                cert_tmp.write(tls_creds.cert.encode('utf-8'))
                cert_tmp.flush()
                key_tmp.write(tls_creds.key.encode('utf-8'))
                key_tmp.flush()
                ssl_ctx.load_cert_chain(cert_tmp.name, key_tmp.name)

            self._client_ssl_ctx = ssl_ctx
            self._client_ssl_ctx_key = ctx_key
            return ssl_ctx

    def find_free_port(self) -> None:
        max_port = self.server_port + 150
        while self.server_port <= max_port:
            try:
                test_port_allocation(self.server_addr, self.server_port)
                self.mgr.log.debug(f'Cephadm agent endpoint using {self.server_port}')
                return
            except PortAlreadyInUse:
                self.server_port += 1
        self.mgr.log.error(f'Cephadm agent could not find free port in range {max_port - 150}-{max_port} and failed to start')

    def compute_agents_avg_concurrency(self) -> int:
        """
        Compute the average number of agents allowed to report metadata per second (M).

        - If user-specified value is -1, use an adaptive formula: sqrt(N)/2 (capped at 20).
        - Ensures a minimum of 2 agents/sec to avoid unnecessary serialization.
        - This helps spread load while avoiding bursts, especially on small clusters.
        """
        if self.mgr.agent_avg_concurrency == -1:  # auto-concurrency mode
            num_agents = len(self.mgr.cache.get_hosts())
            agents_concurrency = min(20, int(num_agents ** 0.5 / 2))
        else:
            agents_concurrency = self.mgr.agent_avg_concurrency
        # We force a minimum of 2 agents per seconds
        return max(2, agents_concurrency)

    def compute_agents_refrsh_rate(self) -> int:
        """
        Compute the refresh rate (in seconds) for agent metadata reporting.

        - If the user has specified a fixed `agent_refresh_rate`, use that.
        - If `agent_refresh_rate` is set to -1 (auto mode), compute it dynamically as:
            refresh_rate = (num_agents × task_duration) // avg_concurrency
            where:
              - num_agents = total number of agents in the cluster
              - avg_concurrency = average number of agents allowed to report per second,
                computed using a separate heuristic (sqrt(N)/2, capped).
        - This ensures that agent updates are spread evenly and that the manager is not overwhelmed.

        Notes:
        - A minimum refresh rate of 20 seconds is enforced to avoid excessive agent churn and load.
        - The dynamic mode adapts automatically as the cluster grows.

        Returns:
            int: The agent refresh rate in seconds.
        """
        if self.mgr.agent_refresh_rate == -1:  # auto-refresh rate
            num_agents = len(self.mgr.cache.get_hosts())
            agents_avg_concurrency = self.compute_agents_avg_concurrency()
            refresh_rate = (num_agents * self.DEFAULT_AGENT_TASK_DURATION_SECONDS) // agents_avg_concurrency
        else:
            refresh_rate = self.mgr.agent_refresh_rate

        return max(20, refresh_rate)

    def get_initial_delay(self) -> int:
        """
        Compute the maximum initial random startup delay (in seconds) before an agent starts reporting.

        - If agent_initial_startup_delay_max is -1 (auto), compute as:
            delay = num_agents / avg_concurrency (M)
        - This prevents bursts of all agents from reporting immediately at startup.
        - Enforces a minimum of 10s to avoid early tight clustering.
        """
        if self.mgr.agent_initial_startup_delay_max == -1:  # auto-delay mode
            num_agents = len(self.mgr.cache.get_hosts())
            agents_avg_concurrency = self.compute_agents_avg_concurrency()
            return max(10, num_agents // agents_avg_concurrency)
        else:
            return self.mgr.agent_initial_startup_delay_max

    def get_jitter(self) -> int:
        """
        Compute the jitter window (in seconds) applied before agents send metadata.

        - If agent_jitter_seconds is -1 (auto), compute it as:
            jitter = num_agents / avg_concurrency (M)
        - This spreads agent reports evenly across the window.
        - Uses a min jitter of 2s to prevent tight clustering in very small clusters.
        """
        if self.mgr.agent_jitter_seconds == -1:  # auto-jitter mode
            agents_refresh_rate = self.compute_agents_refrsh_rate()
            return max(2, int(agents_refresh_rate * 0.5))
        else:
            return self.mgr.agent_jitter_seconds

    def get_agent_down_threshold(self) -> float:
        """
        Seconds without a report after which an agent is considered down:
        agent_down_multiplier (at least 1.5) times the longest interval an
        agent can wait between reports (refresh period + jitter).
        """
        down_mult = max(self.mgr.agent_down_multiplier, 1.5)
        return down_mult * float(self.compute_agents_refrsh_rate() + self.get_jitter())

    def get_report_timeout(self) -> int:
        """
        How long (in seconds) an agent waits for the reply to a metadata report.

        The agent sends one report per refresh period and waits for the reply
        before starting its next cycle. Waiting up to the refresh period keeps
        at most one report per agent in flight: when the mgr is slow, agents
        report less often instead of giving up and queueing another report
        behind the one still waiting. Capped at MAX_REPORT_TIMEOUT_SECONDS.
        """
        return min(self.compute_agents_refrsh_rate(), self.MAX_REPORT_TIMEOUT_SECONDS)

    def configure(self) -> Tuple[Dict, Dict, List[tuple], tuple]:
        self.host_data = HostData(self.mgr)
        ssl_info = self.configure_tls()
        self.node_proxy_endpoint = NodeProxyEndpoint(self.mgr)
        config = self.get_cherrypy_config()
        mount_specs = self.configure_routes(config)
        self.find_free_port()
        return config, ssl_info, mount_specs, (self.server_addr, self.server_port)


class NodeProxyEndpoint:
    def __init__(self, mgr: "CephadmOrchestrator"):
        self.mgr = mgr
        self.ssl_root_crt = self.mgr.cert_mgr.get_root_ca()
        self.ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        self.ssl_ctx.check_hostname = False
        self.ssl_ctx.verify_mode = ssl.CERT_NONE
        # self.ssl_ctx = ssl.create_default_context()
        # self.ssl_ctx.check_hostname = True
        # self.ssl_ctx.verify_mode = ssl.CERT_REQUIRED
        # self.ssl_ctx.load_verify_locations(cadata=self.ssl_root_crt)
        self.redfish_token: str = ''
        self.redfish_session_location: str = ''
        self._cp_config = {
            'hooks.before_handler': self._check_get_keyring,
        }

    def _cp_dispatch(self, vpath: List[str]) -> "NodeProxyEndpoint":
        if len(vpath) > 1:  # /{hostname}/<endpoint>
            hostname = vpath.pop(0)  # /<endpoint>
            cherrypy.request.params['hostname'] = hostname
            # /{hostname}/led/{type}/{drive} eg: /{hostname}/led/chassis or /{hostname}/led/drive/{id}
            if vpath[0] == 'led' and len(vpath) > 1:  # /led/{type}/{id}
                _type = vpath[1]
                cherrypy.request.params['type'] = _type
                vpath.pop(1)  # /led/{id} or # /led
                if _type == 'drive' and len(vpath) > 1:  # /led/{id}
                    _id = vpath[1]
                    vpath.pop(1)  # /led
                    cherrypy.request.params['id'] = _id
        # /<endpoint>
        return self

    def _check_get_keyring(self) -> None:
        """Require a node-proxy keyring on GET requests."""
        if cherrypy.request.method != 'GET':
            return
        cephx: Dict[str, Any] = {}
        name = cherrypy.request.headers.get('Cephx-Name')
        secret = cherrypy.request.headers.get('Cephx-Secret')
        if name is not None:
            cephx['name'] = name
        if secret is not None:
            cephx['secret'] = secret
        self.validate_node_proxy_data({'cephx': cephx})
        hostname = cherrypy.request.params.get('hostname')
        if hostname and cephx['name'][11:] != hostname:
            raise cherrypy.HTTPError(403, f'Got wrong keyring from agent on host {hostname}.')

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['POST'])
    @cherrypy.tools.json_in()
    @cherrypy.tools.json_out()
    def oob(self) -> Dict[str, Any]:
        """
        Get the out-of-band management tool details for a given host.

        :return: oob details.
        :rtype: dict
        """
        data: Dict[str, Any] = cherrypy.request.json
        results: Dict[str, Any] = {}

        self.validate_node_proxy_data(data)

        # expecting name to be "node-proxy.<hostname>"
        hostname = data['cephx']['name'][11:]
        results['result'] = self.mgr.node_proxy_cache.oob.get(hostname, '')
        if not results['result']:
            raise cherrypy.HTTPError(400, 'The provided host has no iDrac details.')
        return results

    def validate_node_proxy_data(self, data: Dict[str, Any]) -> None:
        """
        Validate received data.

        :param data: data to validate.
        :type data: dict

        :raises cherrypy.HTTPError 400: If the data is not valid (missing fields)
        :raises cherrypy.HTTPError 403: If the secret provided is wrong.
        """
        cherrypy.response.status = 200
        try:
            if 'cephx' not in data.keys():
                raise cherrypy.HTTPError(400, 'The field \'cephx\' must be provided.')
            elif 'name' not in data['cephx'].keys():
                cherrypy.response.status = 400
                raise cherrypy.HTTPError(400, 'The field \'name\' must be provided.')
            # expecting name to be "node-proxy.<hostname>"
            hostname = data['cephx']['name'][11:]
            if 'secret' not in data['cephx'].keys():
                raise cherrypy.HTTPError(400, 'The node-proxy keyring must be provided.')
            elif not self.mgr.node_proxy_cache.keyrings.get(hostname, ''):
                raise cherrypy.HTTPError(502, f'Make sure the node-proxy is running on {hostname}')
            elif data['cephx']['secret'] != self.mgr.node_proxy_cache.keyrings[hostname]:
                raise cherrypy.HTTPError(403, f'Got wrong keyring from agent on host {hostname}.')
        except AttributeError:
            raise cherrypy.HTTPError(400, 'Malformed data received.')

    def _get_health_value(self, member_data: Any) -> str:
        return get_node_proxy_status_value(member_data, 'health', lower=True)

    def _get_state_value(self, member_data: Any) -> str:
        return get_node_proxy_status_value(member_data, 'state')

    # TODO(guits): refactor this
    # TODO(guits): use self.node_proxy.get_critical_from_host() ?
    def get_nok_members(self,
                        data: Dict[str, Any]) -> List[Dict[str, str]]:
        """
        Retrieves members whose status is not 'ok'.

        :param data: Data containing information about members.
        :type data: dict

        :return: A list containing dictionaries of members whose status is not 'ok'.
        :rtype: List[Dict[str, str]]

        :return: None
        :rtype: None
        """
        nok_members: List[Dict[str, str]] = []

        for sys_id in data.keys():
            for member in data[sys_id].keys():
                member_data = data[sys_id][member]
                if member in ('firmware', 'firmwares'):
                    continue
                _status = self._get_health_value(member_data)
                if _status and _status != 'ok':
                    state = self._get_state_value(member_data)
                    nok_members.append({
                        'sys_id': sys_id,
                        'member': member,
                        'status': _status,
                        'state': state
                    })

        return nok_members

    def raise_alert(self, data: Dict[str, Any]) -> None:
        """
        Raises hardware alerts based on the provided patch status.

        :param data: Data containing patch status information.
        :type data: dict

        This function iterates through the provided status
        information to raise hardware alerts.
        For each component in the provided data, it removes any
        existing health warnings associated with it and checks
        for non-okay members using the `get_nok_members` method.
        If non-okay members are found, it sets a new health
        warning for that component and generates a report detailing
        the non-okay members' statuses.

        Note: This function relies on the `get_nok_members` method to
        identify non-okay members.

        :return: None
        :rtype: None
        """

        for component in data['patch']['status'].keys():
            alert_name = f'HARDWARE_{component.upper()}'
            self.mgr.remove_health_warning(alert_name)
            nok_members = self.get_nok_members(data['patch']['status'][component])

            if nok_members:
                count = len(nok_members)
                self.mgr.set_health_warning(
                    alert_name,
                    summary=f'{count} {component} member{"s" if count > 1 else ""} {"are" if count > 1 else "is"} not ok',
                    count=count,
                    detail=[f"[{member['sys_id']}]: {member['member']} is {member['status']}: {member['state']}" for member in nok_members],
                )

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['POST'])
    @cherrypy.tools.json_in()
    @cherrypy.tools.json_out()
    def data(self) -> None:
        """
        Handles incoming data via a POST request.

        This function is exposed to handle POST requests and expects incoming
        JSON data. It processes the incoming data by first validating it
        through the `validate_node_proxy_data` method. Subsequently, it
        extracts the hostname from the data and saves the information
        using `mgr.node_proxy.save`. Finally, it raises alerts based on the
        provided status through the `raise_alert` method.

        :return: None
        :rtype: None
        """
        data: Dict[str, Any] = cherrypy.request.json
        self.validate_node_proxy_data(data)
        if 'patch' not in data.keys():
            raise cherrypy.HTTPError(400, 'Malformed data received.')
        host = data['cephx']['name'][11:]
        self.mgr.node_proxy_cache.save(host, data['patch'])
        self.raise_alert(data)

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['GET', 'PATCH'])
    @cherrypy.tools.json_in()
    @cherrypy.tools.json_out()
    def led(self, **kw: Any) -> Dict[str, Any]:
        """
        Handles enclosure LED operations for the specified hostname.

        This function handles GET and PATCH requests related to LED status for a
        specific hostname. It identifies the request method and provided hostname.
        If the hostname is missing, it logs an error and returns an error message.

        For PATCH requests, it prepares authorization headers based on the
        provided ID and password, encodes them, and constructs the authorization
        header.

        After processing, it queries the endpoint and returns the result.

        :param kw: Keyword arguments including 'hostname'.
        :type kw: dict

        :return: Result of the LED-related operation.
        :rtype: dict[str, Any]
        """
        method: str = cherrypy.request.method
        header: MutableMapping[str, str] = {}
        hostname: Optional[str] = kw.get('hostname')
        led_type: Optional[str] = kw.get('type')
        id_drive: Optional[str] = kw.get('id')
        payload: Optional[Dict[str, str]] = None
        endpoint: List[Any] = ['led', led_type]
        device: str = id_drive if id_drive else ''

        ssl_root_crt = self.mgr.cert_mgr.get_root_ca()
        ssl_ctx = ssl.create_default_context()
        ssl_ctx.check_hostname = True
        ssl_ctx.verify_mode = ssl.CERT_REQUIRED
        ssl_ctx.load_verify_locations(cadata=ssl_root_crt)

        if not hostname:
            msg: str = "listing enclosure LED status for all nodes is not implemented."
            self.mgr.log.debug(msg)
            raise cherrypy.HTTPError(501, msg)

        if not led_type:
            msg = "the led type must be provided (either 'chassis' or 'drive')."
            self.mgr.log.debug(msg)
            raise cherrypy.HTTPError(400, msg)

        if led_type == 'drive' and not id_drive:
            msg = "the id of the drive must be provided when type is 'drive'."
            self.mgr.log.debug(msg)
            raise cherrypy.HTTPError(400, msg)

        if led_type == 'drive':
            endpoint.append(device)

        if hostname not in self.mgr.node_proxy_cache.data.keys():
            # TODO(guits): update unit test for this
            msg = f"'{hostname}' not found."
            self.mgr.log.debug(msg)
            raise cherrypy.HTTPError(400, msg)

        addr: str = self.mgr.inventory.get_addr(hostname)

        if method == 'PATCH':
            # TODO(guits): need to check the request is authorized
            # allowing a specific keyring only ? (client.admin or client.agent.. ?)
            data: Dict[str, Any] = cherrypy.request.json
            if 'state' not in data.keys():
                msg = "'state' key not provided."
                raise cherrypy.HTTPError(400, msg)
            if 'keyring' not in data.keys():
                msg = "'keyring' key must be provided."
                raise cherrypy.HTTPError(400, msg)
            if data['keyring'] != self.mgr.node_proxy_cache.keyrings.get(hostname):
                msg = 'wrong keyring provided.'
                raise cherrypy.HTTPError(401, msg)
            payload = {}
            payload['state'] = data['state']

            if led_type == 'drive':
                if id_drive not in self.mgr.node_proxy_cache.data[hostname]['status']['storage'].keys():
                    # TODO(guits): update unit test for this
                    msg = f"'{id_drive}' not found."
                    self.mgr.log.debug(msg)
                    raise cherrypy.HTTPError(400, msg)

        endpoint = f'/{"/".join(endpoint)}'
        header = self.mgr.node_proxy.generate_auth_header(hostname)

        try:
            headers, result, status = http_req(hostname=addr,
                                               port='9456',
                                               headers=header,
                                               method=method,
                                               data=json.dumps(payload),
                                               endpoint=endpoint,
                                               ssl_ctx=ssl_ctx)
            response_json = json.loads(result)
        except HTTPError as e:
            self.mgr.log.debug(e)
        except URLError:
            raise cherrypy.HTTPError(502, f'Make sure the node-proxy agent is deployed and running on {hostname}')

        return response_json

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['GET'])
    @cherrypy.tools.json_out()
    def fullreport(self, **kw: Any) -> Dict[str, Any]:
        """
        Handles GET request to retrieve a full report.

        This function is exposed to handle GET requests and retrieves a comprehensive
        report using the 'fullreport' method from the NodeProxyCache class.

        :param kw: Keyword arguments for the request.
        :type kw: dict

        :return: The full report data.
        :rtype: dict[str, Any]

        :raises cherrypy.HTTPError 404: If the passed hostname is not found.
        """
        try:
            results = self.mgr.node_proxy_cache.fullreport(**kw)
        except (KeyError, OrchestratorError):
            raise cherrypy.HTTPError(404, f"{kw.get('hostname')} not found.")
        return results

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['GET'])
    @cherrypy.tools.json_out()
    def criticals(self, **kw: Any) -> Dict[str, Any]:
        """
        Handles GET request to retrieve critical information.

        This function is exposed to handle GET requests and fetches critical data
        using the 'criticals' method from the NodeProxyCache class.

        :param kw: Keyword arguments for the request.
        :type kw: dict

        :return: Critical information data.
        :rtype: dict[str, Any]

        :raises cherrypy.HTTPError 404: If the passed hostname is not found.
        """
        try:
            results = self.mgr.node_proxy_cache.criticals(**kw)
        except (KeyError, OrchestratorError):
            raise cherrypy.HTTPError(404, f"{kw.get('hostname')} not found.")
        return results

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['GET'])
    @cherrypy.tools.json_out()
    def summary(self, **kw: Any) -> Dict[str, Any]:
        """
        Handles GET request to retrieve summary information.

        This function is exposed to handle GET requests and fetches summary
        data using the 'summary' method from the NodeProxyCache class.

        :param kw: Keyword arguments for the request.
        :type kw: dict

        :return: Summary information data.
        :rtype: dict[str, Any]

        :raises cherrypy.HTTPError 404: If the passed hostname is not found.
        """
        try:
            results = self.mgr.node_proxy_cache.summary(**kw)
        except (KeyError, OrchestratorError):
            raise cherrypy.HTTPError(404, f"{kw.get('hostname')} not found.")
        return results

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['GET'])
    @cherrypy.tools.json_out()
    def memory(self, **kw: Any) -> Dict[str, Any]:
        """
        Handles GET request to retrieve specific information.

        This function is exposed to handle GET requests
        and fetch specific data using the 'common' method
        from the NodeProxyCache class with.

        :param kw: Keyword arguments for the request.
        :type kw: dict

        :return: Specific information data.
        :rtype: dict[str, Any]

        :raises cherrypy.HTTPError 404: If the passed hostname is not found.
        """
        try:
            results = self.mgr.node_proxy_cache.common('memory', **kw)
        except (KeyError, OrchestratorError):
            raise cherrypy.HTTPError(404, f"{kw.get('hostname')} not found.")
        return results

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['GET'])
    @cherrypy.tools.json_out()
    def network(self, **kw: Any) -> Dict[str, Any]:
        """
        Handles GET request to retrieve specific information.

        This function is exposed to handle GET requests
        and fetch specific data using the 'common' method
        from the NodeProxyCache class with.

        :param kw: Keyword arguments for the request.
        :type kw: dict

        :return: Specific information data.
        :rtype: dict[str, Any]

        :raises cherrypy.HTTPError 404: If the passed hostname is not found.
        """
        try:
            results = self.mgr.node_proxy_cache.common('network', **kw)
        except (KeyError, OrchestratorError):
            raise cherrypy.HTTPError(404, f"{kw.get('hostname')} not found.")
        return results

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['GET'])
    @cherrypy.tools.json_out()
    def processors(self, **kw: Any) -> Dict[str, Any]:
        """
        Handles GET request to retrieve specific information.

        This function is exposed to handle GET requests
        and fetch specific data using the 'common' method
        from the NodeProxyCache class with.

        :param kw: Keyword arguments for the request.
        :type kw: dict

        :return: Specific information data.
        :rtype: dict[str, Any]

        :raises cherrypy.HTTPError 404: If the passed hostname is not found.
        """
        try:
            results = self.mgr.node_proxy_cache.common('processors', **kw)
        except (KeyError, OrchestratorError):
            raise cherrypy.HTTPError(404, f"{kw.get('hostname')} not found.")
        return results

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['GET'])
    @cherrypy.tools.json_out()
    def storage(self, **kw: Any) -> Dict[str, Any]:
        """
        Handles GET request to retrieve specific information.

        This function is exposed to handle GET requests
        and fetch specific data using the 'common' method
        from the NodeProxyCache class with.

        :param kw: Keyword arguments for the request.
        :type kw: dict

        :return: Specific information data.
        :rtype: dict[str, Any]

        :raises cherrypy.HTTPError 404: If the passed hostname is not found.
        """
        try:
            results = self.mgr.node_proxy_cache.common('storage', **kw)
        except (KeyError, OrchestratorError):
            raise cherrypy.HTTPError(404, f"{kw.get('hostname')} not found.")
        return results

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['GET'])
    @cherrypy.tools.json_out()
    def power(self, **kw: Any) -> Dict[str, Any]:
        """
        Handles GET request to retrieve specific information.

        This function is exposed to handle GET requests
        and fetch specific data using the 'common' method
        from the NodeProxyCache class with.

        :param kw: Keyword arguments for the request.
        :type kw: dict

        :return: Specific information data.
        :rtype: dict[str, Any]

        :raises cherrypy.HTTPError 404: If the passed hostname is not found.
        """
        try:
            results = self.mgr.node_proxy_cache.common('power', **kw)
        except (KeyError, OrchestratorError):
            raise cherrypy.HTTPError(404, f"{kw.get('hostname')} not found.")
        return results

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['GET'])
    @cherrypy.tools.json_out()
    def fans(self, **kw: Any) -> Dict[str, Any]:
        """
        Handles GET request to retrieve specific information.

        This function is exposed to handle GET requests
        and fetch specific data using the 'common' method
        from the NodeProxyCache class with.

        :param kw: Keyword arguments for the request.
        :type kw: dict

        :return: Specific information data.
        :rtype: dict[str, Any]

        :raises cherrypy.HTTPError 404: If the passed hostname is not found.
        """
        try:
            results = self.mgr.node_proxy_cache.common('fans', **kw)
        except (KeyError, OrchestratorError):
            raise cherrypy.HTTPError(404, f"{kw.get('hostname')} not found.")
        return results

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['GET'])
    @cherrypy.tools.json_out()
    def temperatures(self, **kw: Any) -> Dict[str, Any]:
        try:
            results = self.mgr.node_proxy_cache.common('temperatures', **kw)
        except (KeyError, OrchestratorError):
            raise cherrypy.HTTPError(404, f"{kw.get('hostname')} not found.")
        return results

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['GET'])
    @cherrypy.tools.json_out()
    def fcm(self, **kw: Any) -> Dict[str, Any]:
        try:
            results = self.mgr.node_proxy_cache.common('fcm', **kw)
        except (KeyError, OrchestratorError):
            raise cherrypy.HTTPError(404, f"{kw.get('hostname')} not found.")
        return results

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['GET'])
    @cherrypy.tools.json_out()
    def firmwares(self, **kw: Any) -> Dict[str, Any]:
        return self.firmware(**kw)

    @cherrypy.expose
    @cherrypy.tools.allow(methods=['GET'])
    @cherrypy.tools.json_out()
    def firmware(self, **kw: Any) -> Dict[str, Any]:
        """
        Handles GET request to retrieve firmware information.

        This function is exposed to handle GET requests and fetches firmware data using
        the 'firmware' method from the NodeProxyCache class.

        :param kw: Keyword arguments for the request.
        :type kw: dict

        :return: Firmware information data.
        :rtype: dict[str, Any]

        :raises cherrypy.HTTPError 404: If the passed hostname is not found.
        """
        try:
            results = self.mgr.node_proxy_cache.firmware(**kw)
        except (KeyError, OrchestratorError):
            raise cherrypy.HTTPError(404, f"{kw.get('hostname')} not found.")
        return results


class HostData:
    exposed = True

    def __init__(self, mgr: "CephadmOrchestrator"):
        self.mgr = mgr

    def get_data(self) -> Optional[dict]:
        try:
            remote_ip = cherrypy.request.remote.ip
            content_encoding = cherrypy.request.headers.get('Content-Encoding', 'identity')
            raw_body = cherrypy.request.body.read()
            self.mgr.log.debug(f">>> Received payload from {remote_ip}, Content-Encoding: {content_encoding}")
            return json.loads(raw_body.decode('utf-8'))
        except Exception as e:
            self.mgr.log.error(f"Failed to read request body: {e}")
            return None

    @cherrypy.tools.allow(methods=['POST'])
    @cherrypy.tools.compression_in()
    @cherrypy.tools.json_out()
    @cherrypy.expose
    def index(self) -> Dict[str, Any]:
        stats = getattr(self.mgr, 'agent_metadata_stats', None)
        agent_sent_at = _agent_sent_at()
        # Check the age before parsing the body: a stale report is dropped
        # without doing any of the per-report work.
        stale_age = self._stale_report_age(agent_sent_at)
        if stale_age is not None:
            if stats:
                stats.record_stale_drop(stale_age)
            self.mgr.log.debug(
                f'Dropping agent report from {cherrypy.request.remote.ip}: sent '
                f'{stale_age:.1f}s ago, after its agent stopped waiting for the reply')
            raise cherrypy.HTTPError(503, 'Agent report is stale and was not processed')
        data: Optional[Dict[str, Any]] = self.get_data()
        if data is None:
            # Unreadable body / invalid JSON. Keep the existing response but
            # account for it as a failed request.
            if stats:
                stats.record_bad_metadata()
            return {}
        results: Dict[str, Any] = {}
        if stats:
            stats.record_report_shape(data)
        try:
            self.check_request_fields(data)
        except Exception as e:
            if stats:
                stats.record_bad_metadata()
            results['result'] = f'Bad metadata: {e}'
            self.mgr.log.warning(f'Received bad metadata from an agent: {e}')
        else:
            host = data['host']
            counter = self.mgr.agent_cache.agent_counter.get(host)
            if stats:
                stats.record_valid_report(host, agent_sent_at)
                stats.record_report_state(
                    first_contact=counter is None,
                    stale_ack=counter is not None and int(data['ack']) != counter,
                )
            # if we got here, we've already verified the keyring of the agent. If
            # host agent is reporting on is marked offline, it shouldn't be any more
            self.mgr.offline_hosts_remove(host)
            results['result'] = self.handle_metadata(data)
            # Auto-derived pacing values are runtime policy, not daemon
            # dependencies. Return the current values on normal reports so
            # agents adopt host-count changes without a config fan-out.
            refresh_period = self.mgr.http_server.agent.compute_agents_refrsh_rate()
            jitter_seconds = self.mgr.http_server.agent.get_jitter()
            results['refresh_period'] = refresh_period
            results['jitter_seconds'] = jitter_seconds
            results['report_timeout'] = self.mgr.http_server.agent.get_report_timeout()
            if stats:
                stats.record_pacing(
                    host_count=len(self.mgr.cache.get_hosts()),
                    avg_concurrency=self.mgr.http_server.agent.compute_agents_avg_concurrency(),
                    refresh_period_s=refresh_period,
                    initial_startup_delay_max_s=self.mgr.http_server.agent.get_initial_delay(),
                    jitter_seconds=jitter_seconds,
                )
        return results

    def _stale_report_age(self, agent_sent_at: Optional[float]) -> Optional[float]:
        """Return the report age in seconds if the report must be dropped,
        else None.

        A report is dropped when it is older than the agent report timeout
        plus a clock-skew margin, and other requests are queued at the
        endpoint. By then the agent has stopped waiting for the reply and
        sends a full report again on its next cycle, so processing this one
        only delays the reports behind it. Requiring a queue keeps a host
        whose clock is behind from having every report dropped while the mgr
        is idle.
        """
        if agent_sent_at is None or not self.mgr.agent_drop_stale_reports:
            return None
        endpoint = self.mgr.http_server.agent
        max_age = endpoint.get_report_timeout() + endpoint.STALE_REPORT_SKEW_MARGIN_SECONDS
        age = time.time() - agent_sent_at
        if age <= max_age:
            return None
        if not self.mgr.http_server.agent_requests_queued():
            return None
        return age

    def check_request_fields(self, data: Dict[str, Any]) -> None:
        fields = '{' + ', '.join([key for key in data.keys()]) + '}'
        if 'host' not in data:
            raise Exception(
                f'No host in metadata from agent ("host" field). Only received fields {fields}')
        host = data['host']
        if host not in self.mgr.cache.get_hosts():
            raise Exception(f'Received metadata from agent on unknown hostname {host}')
        if 'keyring' not in data:
            raise Exception(
                f'Agent on host {host} not reporting its keyring for validation ("keyring" field). Only received fields {fields}')
        if host not in self.mgr.agent_cache.agent_keys:
            raise Exception(f'No agent keyring stored for host {host}. Cannot verify agent')
        if data['keyring'] != self.mgr.agent_cache.agent_keys[host]:
            raise Exception(f'Got wrong keyring from agent on host {host}.')
        if 'port' not in data:
            raise Exception(
                f'Agent on host {host} not reporting its listener port ("port" fields). Only received fields {fields}')
        if 'ack' not in data:
            raise Exception(
                f'Agent on host {host} not reporting its counter value ("ack" field). Only received fields {fields}')
        try:
            int(data['ack'])
        except Exception as e:
            raise Exception(
                f'Counter value from agent on host {host} could not be converted to an integer: {e}')
        metadata_types = ['ls', 'networks', 'facts', 'volume']
        metadata_types_str = '{' + ', '.join(metadata_types) + '}'
        if not all(item in data.keys() for item in metadata_types):
            self.mgr.log.warning(
                f'Agent on host {host} reported incomplete metadata. Not all of {metadata_types_str} were present. Received fields {fields}')

    def handle_metadata(self, data: Dict[str, Any]) -> str:
        try:
            host = data['host']
            self.mgr.agent_cache.agent_ports[host] = int(data['port'])
            if host not in self.mgr.agent_cache.agent_counter:
                self.mgr.agent_cache.agent_counter[host] = 1
                self.mgr.agent_helpers._request_agent_acks({host})
                res = f'Got metadata from agent on host {host} with no known counter entry. Starting counter at 1 and requesting new metadata'
                self.mgr.log.debug(res)
                return res

            # update timestamp of most recent agent update
            self.mgr.agent_cache.agent_timestamp[host] = datetime_now()
            # before processing the gathered data, so a failure there cannot
            # hide the gatherer failures reported in this payload
            self._update_gatherer_errors(host, data)

            def host_error_daemons() -> Set[str]:
                return {dd.name() for dd in self.mgr.cache.get_daemons_by_host(host)
                        if dd.status == DaemonDescriptionStatus.error}

            error_daemons_old = host_error_daemons()
            daemon_count_old = len(self.mgr.cache.get_daemons_by_host(host))

            up_to_date = False

            int_ack = int(data['ack'])
            if int_ack == self.mgr.agent_cache.agent_counter[host]:
                up_to_date = True
            else:
                # we got old counter value with message, inform agent of new timestamp
                if not self.mgr.agent_cache.messaging_agent(host):
                    self.mgr.agent_helpers._request_agent_acks({host})
                self.mgr.log.debug(
                    f'Received old metadata from agent on host {host}. Requested up-to-date metadata.')

            error_daemons_new = error_daemons_old
            if 'ls' in data and data['ls']:
                self.mgr._process_ls_output(host, data['ls'])
                error_daemons_new = host_error_daemons()
                if error_daemons_new != error_daemons_old:
                    self.mgr.update_failed_daemon_health_check()
            if 'networks' in data and data['networks']:
                self.mgr.cache.update_host_networks(host, data['networks'])
            if 'facts' in data and data['facts']:
                self.mgr.cache.update_host_facts(host, json.loads(data['facts']))
            if 'volume' in data and data['volume']:
                ret = Devices.from_json(json.loads(data['volume']))
                self.mgr.cache.update_host_devices(host, ret.devices)

            if (
                error_daemons_old != error_daemons_new
                or daemon_count_old != len(self.mgr.cache.get_daemons_by_host(host))
            ):
                self.mgr.log.debug(
                    f'Change detected in state of daemons from {host} agent metadata. Kicking serve loop')
                self.mgr._kick_serve_loop()

            if up_to_date and ('ls' in data and data['ls']):
                # Only this host's flag changes here, so all the hosts can only
                # become up to date when this host does.
                host_was_out_of_date = not self.mgr.cache.host_metadata_up_to_date(host)
                self.mgr.cache.metadata_up_to_date[host] = True
                if host_was_out_of_date and self.mgr.cache.all_host_metadata_up_to_date():
                    self.mgr.log.debug(
                        'New metadata from agent has made all hosts up to date. Kicking serve loop')
                    self.mgr._kick_serve_loop()
                self.mgr.log.debug(
                    f'Received up-to-date metadata from agent on host {host}.')

            self.mgr.agent_cache.save_agent(host)
            return 'Successfully processed metadata.'

        except Exception as e:
            stats = getattr(self.mgr, 'agent_metadata_stats', None)
            if stats:
                stats.record_handler_error()
            err_str = f'Failed to update metadata with metadata from agent on host {host}: {e}'
            self.mgr.log.warning(err_str)
            return err_str

    def _update_gatherer_errors(self, host: str, data: Dict[str, Any]) -> None:
        """Store the gatherer failures reported by an agent.

        Agents report the last error of each failing gatherer as
        {gatherer type: error}; an empty dict means all gatherers succeeded.
        Older agents do not send the field and are treated as healthy.

        Example, with both the Ls and Volume gatherers failing::

            {
                'Ls': "Failed command: /usr/bin/podman ps "
                      "--format {{.ID}},{{.Names}} --no-trunc",
                'Volume': "Failed to extract uid/gid for path /var/lib/ceph: "
                          "Failed command: /usr/bin/podman run --rm "
                          "--ipc=host ... -c %u %g /var/lib/ceph",
            }
        """
        reported = data.get('gatherer_errors') or {}
        if not isinstance(reported, dict):
            self.mgr.log.warning(
                f'Ignoring malformed gatherer_errors from agent on host {host}: {reported!r}')
            return
        new_errors = {
            str(gatherer_type): str(error)
            for gatherer_type, error in reported.items()
            if error
        }
        old_errors = self.mgr.agent_cache.gatherer_errors.get(host, {})
        if new_errors == old_errors:
            return
        if new_errors:
            self.mgr.agent_cache.gatherer_errors[host] = new_errors
        else:
            self.mgr.agent_cache.gatherer_errors.pop(host, None)
        # log only when the set of failing gatherers changes, not when the
        # message of an ongoing failure varies between runs
        failing_gatherers_changed = new_errors.keys() != old_errors.keys()
        if failing_gatherers_changed and new_errors:
            self.mgr.log.warning(
                f'Agent on host {host} failed gathering {", ".join(sorted(new_errors))} '
                f'metadata (see the agent journal on {host} for details): {new_errors}')
        elif failing_gatherers_changed:
            self.mgr.log.info(
                f'Agent on host {host} recovered from gathering failures of '
                f'{", ".join(sorted(old_errors))} metadata')

        # CEPHADM_AGENT_METADATA_FAILED promptly.
        self.mgr._kick_serve_loop()


class AgentMessageThread(threading.Thread):
    def __init__(self, host: str, port: int, data: Dict[Any, Any], mgr: "CephadmOrchestrator", daemon_spec: Optional[CephadmDaemonDeploySpec] = None) -> None:
        self.mgr = mgr
        self.agent = mgr.http_server.agent
        self.host = host
        self.addr = self.mgr.inventory.get_addr(host) if host in self.mgr.inventory else host
        self.port = port
        self.data: str = json.dumps(data)
        self.daemon_spec: Optional[CephadmDaemonDeploySpec] = daemon_spec
        self.agent_response: str = ''
        super().__init__(target=self.run)

    def run(self) -> None:
        """Send the message and wait for the agent's reply.

        A refused or reset connection is retried once after
        AGENT_MESSAGE_RETRY_WAIT seconds. A timeout or any other error is
        not retried.
        """
        self.mgr.log.debug(f'Sending message to agent on host {self.host}')
        self.mgr.agent_cache.sending_agent_message[self.host] = True
        try:
            assert self.agent
            ssl_ctx = self.agent.get_client_ssl_context()
        except Exception as e:
            self.mgr.log.error(f'Failed to get certs for connecting to agent: {e}')
            self.mgr.agent_cache.sending_agent_message[self.host] = False
            return
        try:
            bytes_len: str = str(len(self.data.encode('utf-8')))
            if len(bytes_len.encode('utf-8')) > 10:
                raise Exception(
                    f'Message is too big to send to agent. Message size is {bytes_len} bytes!')
            while len(bytes_len.encode('utf-8')) < 10:
                bytes_len = '0' + bytes_len
        except Exception as e:
            self.mgr.log.error(f'Failed to get length of json payload: {e}')
            self.mgr.agent_cache.sending_agent_message[self.host] = False
            return
        for attempt in (1, 2):
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as agent_socket:
                    agent_socket.settimeout(AGENT_MESSAGE_TIMEOUT)
                    with ssl_ctx.wrap_socket(agent_socket, server_hostname=self.addr) as secure_agent_socket:
                        secure_agent_socket.connect((self.addr, self.port))
                        msg = (bytes_len + self.data)
                        secure_agent_socket.sendall(msg.encode('utf-8'))
                        self.agent_response = secure_agent_socket.recv(1024).decode()
                self.mgr.log.debug(f'Received "{self.agent_response}" from agent on host {self.host}')
                if self.daemon_spec:
                    self.mgr.agent_cache.agent_config_successfully_delivered(self.daemon_spec)
                    self.mgr.log.info(
                        f'HTTP config push to agent on {self.host} acknowledged; '
                        f'agent config deps updated (deps={self.daemon_spec.deps})')
                self.mgr.agent_cache.sending_agent_message[self.host] = False
                return
            except ConnectionError as e:
                # The agent may have just been deployed and its listener may
                # not be up yet: retry a refused or reset connection once.
                if attempt == 1:
                    self.mgr.log.debug(
                        f'Retrying connection to agent on {self.host} in {AGENT_MESSAGE_RETRY_WAIT} seconds. Connection failed with: {e}')
                    time.sleep(AGENT_MESSAGE_RETRY_WAIT)
                    continue
                # Leave agent config deps unchanged so _check_agent can retry next cycle.
                self.mgr.log.error(
                    f'Could not connect to agent on host {self.host}: {e}. '
                    f'Agent config deps left unchanged for retry')
                self.mgr.agent_cache.sending_agent_message[self.host] = False
                return
            except Exception as e:
                # A timeout, TLS or other error: give up on this message.
                # Leave agent config deps unchanged so _check_agent can retry.
                self.mgr.log.error(
                    f'Failed to contact agent on host {self.host}: {e}. '
                    f'Agent config deps left unchanged for retry')
                self.mgr.agent_cache.sending_agent_message[self.host] = False
                return

    def get_agent_response(self) -> str:
        return self.agent_response


class CephadmAgentHelpers:
    # max hostnames listed per category in the use_agent waiting message
    WAITING_MAX_HOSTS = 5

    def __init__(self, mgr: "CephadmOrchestrator"):
        self.mgr: "CephadmOrchestrator" = mgr
        self.agent = mgr.http_server.agent
        self._last_waiting_msg: Optional[str] = None

    def _request_agent_acks(self, hosts: Set[str], increment: bool = False, daemon_spec: Optional[CephadmDaemonDeploySpec] = None) -> None:
        stats = getattr(self.mgr, 'agent_metadata_stats', None)
        if stats and hosts:
            stats.record_ack_fanout(
                len(hosts),
                increment=increment,
                config_push=daemon_spec is not None,
            )
        for host in hosts:
            if increment:
                self.mgr.cache.metadata_up_to_date[host] = False
            if host not in self.mgr.agent_cache.agent_counter:
                self.mgr.agent_cache.agent_counter[host] = 1
            elif increment:
                self.mgr.agent_cache.agent_counter[host] = self.mgr.agent_cache.agent_counter[host] + 1
            payload: Dict[str, Any] = {'counter': self.mgr.agent_cache.agent_counter[host]}
            if daemon_spec:
                payload['config'] = daemon_spec.final_config
            message_thread = AgentMessageThread(
                host, self.mgr.agent_cache.agent_ports[host], payload, self.mgr, daemon_spec)
            message_thread.start()

    def _request_ack_all_not_up_to_date(self) -> None:
        self.mgr.agent_helpers._request_agent_acks(
            set([h for h in self.mgr.cache.get_hosts() if
                 (not self.mgr.cache.host_metadata_up_to_date(h)
                 and h in self.mgr.agent_cache.agent_ports and not self.mgr.agent_cache.messaging_agent(h))]))

    def _agent_down(self, host: str) -> bool:
        # if host is draining or drained (has _no_schedule label) there should not
        # be an agent deployed there and therefore we should return False
        if self.mgr.cache.is_host_draining(host):
            return False
        # if we haven't deployed an agent on the host yet, don't say an agent is down
        if not self.mgr.cache.get_daemons_by_type(CephadmAgent.TYPE, host=host):
            return False
        # if we don't have a timestamp, it's likely because of a mgr fail over.
        # just set the timestamp to now. However, if host was offline before, we
        # should not allow creating a new timestamp to cause it to be marked online
        if host not in self.mgr.agent_cache.agent_timestamp:
            if host in self.mgr.offline_hosts:
                return False
            self.mgr.agent_cache.agent_timestamp[host] = datetime_now()
        # agent hasn't reported in: down_multiplier * (refresh rate + jitter). Something is likely wrong with it.
        time_diff = datetime_now() - self.mgr.agent_cache.agent_timestamp[host]
        if time_diff.total_seconds() > self.agent.get_agent_down_threshold():
            return True
        return False

    def _update_agent_down_healthcheck(self, down_agent_hosts: List[str]) -> None:
        self.mgr.remove_health_warning('CEPHADM_AGENT_DOWN')
        if down_agent_hosts:
            detail: List[str] = []
            threshold = int(self.agent.get_agent_down_threshold())
            for agent in down_agent_hosts:
                detail.append((f'Cephadm agent on host {agent} has not reported in '
                              f'{threshold} seconds. Agent is assumed '
                               'down and host may be offline.'))
            for dd in [d for d in self.mgr.cache.get_daemons_by_type(CephadmAgent.TYPE) if d.hostname in down_agent_hosts]:
                dd.status = DaemonDescriptionStatus.error
            self.mgr.set_health_warning(
                'CEPHADM_AGENT_DOWN',
                summary='%d Cephadm Agent(s) are not reporting. Hosts may be offline' % (
                    len(down_agent_hosts)),
                count=len(down_agent_hosts),
                detail=detail,
            )

    def _update_agent_metadata_failed_healthcheck(self, down_agent_hosts: List[str]) -> None:
        """Raise CEPHADM_AGENT_METADATA_FAILED for agents reporting gatherer failures.

        Called from the serve loop, which owns mgr.health_checks.
        Failures of agents in down_agent_hosts are not reported
        (CEPHADM_AGENT_DOWN covers them).
        """
        errors_cache = self.mgr.agent_cache.gatherer_errors
        if not self.mgr.use_agent:
            errors_cache.clear()
            self.mgr.remove_health_warning('CEPHADM_AGENT_METADATA_FAILED')
            return

        detail: List[str] = []
        failed_hosts = 0
        # snapshot: handle_metadata() (http thread) updates the cache
        # concurrently; dict.copy() is atomic under the GIL
        for host, errors in sorted(errors_cache.copy().items()):
            host_info = self.mgr.inventory._inventory.get(host)
            if host_info is None:
                # host was removed
                errors_cache.pop(host, None)
                continue
            if host in down_agent_hosts:
                # a down agent's failures are stale; CEPHADM_AGENT_DOWN covers it
                continue
            if host_info.get('status', '').lower() == 'maintenance':
                continue
            agents = self.mgr.cache.get_daemons_by_type(CephadmAgent.TYPE, host=host)
            if not agents:
                # agent was removed (e.g. host drained)
                continue
            failed_hosts += 1
            agent_name = agents[0].name()
            for gatherer_type in sorted(errors):
                # full error, on one line; the agent already caps its length
                reason = ' '.join(errors[gatherer_type].split())
                detail.append(f'{agent_name} on host {host} failed gathering '
                              f'{gatherer_type} metadata: {reason}')

        if failed_hosts:
            self.mgr.set_health_warning(
                'CEPHADM_AGENT_METADATA_FAILED',
                summary=f'{failed_hosts} Cephadm agent(s) failed gathering host metadata',
                count=failed_hosts,
                detail=detail,
            )
        else:
            self.mgr.remove_health_warning('CEPHADM_AGENT_METADATA_FAILED')

    # this function probably seems very unnecessary, but it makes it considerably easier
    # to get the unit tests working. All unit tests that check which daemons were deployed
    # or services setup would have to be individually changed to expect an agent service or
    # daemons, OR we can put this in its own function then mock the function
    def _apply_agent(self) -> None:
        self.mgr.spec_store.save(self.agent_spec())

    @staticmethod
    def agent_spec() -> ServiceSpec:
        """
        The only agent spec cephadm supports: an agent on every host, with a
        listener certificate signed by the cephadm root CA. The agent
        listener cannot work without TLS, and every host needs an agent.
        """
        return ServiceSpec(
            service_type=CephadmAgent.TYPE,
            placement=PlacementSpec(host_pattern='*'),
            ssl=True,
            certificate_source=CertificateSource.CEPHADM_SIGNED.value,
        )

    def check_agent_spec_apply(self, spec: ServiceSpec) -> Tuple[ServiceSpec, str]:
        """
        Validate an 'orch apply' of the agent service.

        The agent service is owned by mgr/cephadm/use_agent. An applied
        agent spec is refused while use_agent is false (the serve loop
        would remove it again) and is otherwise replaced by agent_spec(),
        with a warning if it differed.

        Returns the spec to save and a note for the apply output.
        """
        if not self.mgr.use_agent:
            raise OrchestratorError(
                'The agent service is managed by the mgr/cephadm/use_agent setting. '
                'To deploy agents, run: '
                'ceph config set mgr mgr/cephadm/use_agent true')
        canonical = self.agent_spec()
        canonical.preview_only = spec.preview_only
        if spec.to_json() == canonical.to_json():
            return canonical, ''
        self.mgr.log.warning(
            f'Replaced the applied agent spec {spec.to_json()} with the spec managed by '
            f'use_agent {canonical.to_json()}')
        return canonical, (
            '\nWARNING: the agent service is managed by the mgr/cephadm/use_agent '
            'setting. The applied spec was replaced with the default agent spec '
            '(all hosts, cephadm-signed TLS); other settings are ignored.'
        )

    def agent_spec_unchanged(self, spec: ServiceSpec) -> bool:
        """
        True if saving this (normalized) agent spec would change nothing:
        the same spec is already stored and is not pending removal.

        Saving it again would only reset the service's creation time and
        log a save, while reporting an update that never happens. An
        unchanged spec does not make the serve loop redeploy agents.
        """
        if spec.preview_only:
            return False
        stored = self.mgr.spec_store.active_specs.get(spec.service_name())
        return stored is not None and stored.to_json() == spec.to_json()

    def use_agent_waiting_reason(self) -> Optional[str]:
        """
        With use_agent=true, the serve loop applies only the agent spec until
        every reachable host has sent up-to-date metadata. Say what it is
        waiting for, by host, or return None if it is not waiting.
        """
        if not self.mgr.use_agent:
            return None
        cache = self.mgr.cache
        unreachable = {h.hostname for h in cache.get_unreachable_hosts()}
        waiting = [h for h in cache.get_hosts()
                   if h not in unreachable and not cache.host_metadata_up_to_date(h)]
        if not waiting:
            return None

        spec = self.mgr.spec_store.active_specs.get(CephadmAgent.TYPE)
        blockers: List[str] = []
        if spec is None:
            blockers.append('the agent service is being (re)created')
        elif spec.unmanaged:
            blockers.append(
                "the agent service is unmanaged, so agents are not deployed "
                "(run 'ceph orch set-managed agent')")
        endpoint = self.mgr.http_server.agent
        if not endpoint or not endpoint.server_port:
            blockers.append('the cephadm agent endpoint is not ready yet')

        agent_hosts = {dd.hostname for dd in cache.get_daemons_by_type(CephadmAgent.TYPE)}
        categories: Dict[str, List[str]] = {
            'without an agent daemon': [],
            'with no report from their agent yet': [],
            'waiting for their agent to acknowledge the latest request': [],
        }
        for h in sorted(waiting):
            if h not in agent_hosts:
                categories['without an agent daemon'].append(h)
            elif h not in self.mgr.agent_cache.agent_ports:
                categories['with no report from their agent yet'].append(h)
            else:
                categories['waiting for their agent to acknowledge the latest request'].append(h)

        def _hosts(hosts: List[str]) -> str:
            shown = ', '.join(hosts[:self.WAITING_MAX_HOSTS])
            more = len(hosts) - self.WAITING_MAX_HOSTS
            return f'{shown}, and {more} more' if more > 0 else shown

        parts = [f'{len(hosts)} {what} ({_hosts(hosts)})'
                 for what, hosts in categories.items() if hosts]
        msg = (f'use_agent: other services are not applied until all hosts report '
               f'up-to-date metadata. Waiting for {len(waiting)} host(s): '
               + '; '.join(parts))
        if blockers:
            msg += '. Blocked because ' + '; '.join(blockers)
        return msg

    def report_use_agent_waiting(self) -> None:
        """
        Log the waiting reason at INFO when it changes (DEBUG otherwise) and
        record it as an event on the agent service, visible with
        'ceph orch ls agent --format yaml'.
        """
        msg = self.use_agent_waiting_reason()
        if msg is None:
            if self._last_waiting_msg is not None:
                self.mgr.log.info('use_agent: all hosts have up-to-date metadata, '
                                  'applying all services')
                self._last_waiting_msg = None
            return
        if msg != self._last_waiting_msg:
            self.mgr.log.info(msg)
            self._last_waiting_msg = msg
        else:
            self.mgr.log.debug(msg)
        spec = self.mgr.spec_store.active_specs.get(CephadmAgent.TYPE)
        if spec is not None:
            self.mgr.events.for_service(spec, OrchestratorEvent.INFO, msg)

    def check_agent_service_remove(self) -> None:
        """
        Refuse 'orch rm agent' while use_agent is true: the serve loop would
        re-create the service right away.
        """
        if self.mgr.use_agent:
            raise OrchestratorError(
                'The agent service is managed by the mgr/cephadm/use_agent setting. '
                'To remove the agents, run: '
                'ceph config set mgr mgr/cephadm/use_agent false')

    def _handle_use_agent_setting(self) -> bool:
        need_apply = False
        if self.mgr.use_agent:
            # on the off chance there are still agents hanging around from
            # when we turned the config option off, we need to redeploy them
            # we can tell they're in that state if we don't have a keyring for
            # them in the host cache
            for agent in self.mgr.cache.get_daemons_by_service(CephadmAgent.TYPE):
                if agent.hostname not in self.mgr.agent_cache.agent_keys:
                    self.mgr._schedule_daemon_action(agent.name(), 'redeploy')
            # Check active specs, not the whole store: after use_agent was
            # turned off (or 'orch rm agent'), the agent spec stays in the
            # store, marked deleted, until every agent daemon is removed.
            # Such a spec is never applied, so it has to be revived here.
            if CephadmAgent.TYPE not in self.mgr.spec_store.active_specs:
                if self.mgr.spec_store.undelete(CephadmAgent.TYPE):
                    self.mgr.log.info(
                        'use_agent is enabled: cancelled the pending removal of the agent service')
                # (re)write the spec cephadm expects, also over a revived one
                self.mgr.agent_helpers._apply_agent()
                need_apply = True
        else:
            # A spec that is already pending removal must not be removed
            # again: rm() would re-save it and this handler would report
            # a change on every serve loop pass until the purge.
            if CephadmAgent.TYPE in self.mgr.spec_store.active_specs:
                self.mgr.spec_store.rm(CephadmAgent.TYPE)
                need_apply = True
            if not self.mgr.cache.get_daemons_by_service(CephadmAgent.TYPE):
                # Normally already done per host when each agent daemon was
                # removed. Also drop the stored entries: clearing only the
                # in-memory maps brought the old state back on mgr restart.
                self.mgr.agent_cache.rm_all_agents()
        return need_apply

    def _check_agent(self, host: str) -> bool:
        down = False
        try:
            assert self.agent
            assert self.mgr.cert_mgr.get_root_ca()
        except Exception:
            self.mgr.log.debug(
                f'Delaying checking agent on {host} until cephadm endpoint finished creating root cert')
            return down
        if self.mgr.agent_helpers._agent_down(host):
            down = True
        try:
            agent = self.mgr.cache.get_daemons_by_type(CephadmAgent.TYPE, host=host)[0]
            assert agent.daemon_id is not None
            assert agent.hostname is not None
        except Exception as e:
            self.mgr.log.debug(
                f'Could not retrieve agent on host {host} from daemon cache: {e}')
            return down
        try:
            spec = self.mgr.spec_store.active_specs.get(CephadmAgent.TYPE, None)
            deps = CephadmAgent.sorted_dependencies(self.mgr, spec, CephadmAgent.TYPE)
            last_deps, last_config = self.mgr.agent_cache.get_agent_last_config_deps(host)
            if not last_config or last_deps != deps:
                # if root cert is the dep that changed, we must use ssh to reconfig
                # so it's necessary to check this one specifically
                root_cert_match = False
                try:
                    root_cert = self.mgr.cert_mgr.get_root_ca()
                    if last_deps and root_cert in last_deps:
                        root_cert_match = True
                except Exception:
                    pass
                daemon_spec = CephadmDaemonDeploySpec.from_daemon_description(agent)
                has_agent_port = host in self.mgr.agent_cache.agent_ports
                # we need to know the agent port to try to reconfig w/ http
                # otherwise there is no choice but a full ssh reconfig
                if has_agent_port and root_cert_match and not down:
                    self.mgr.log.info(
                        f'Agent config deps changed on {host} '
                        f'(last_deps={last_deps} -> deps={deps}); '
                        f'pushing updated config via HTTP')
                    daemon_spec = service_registry.get_service(daemon_type_to_service(
                        daemon_spec.daemon_type)).prepare_create(DaemonDeployContext(daemon_spec, spec))
                    self.mgr.agent_helpers._request_agent_acks(
                        hosts={daemon_spec.host},
                        increment=True,
                        daemon_spec=daemon_spec,
                    )
                else:
                    self.mgr.log.info(
                        f'Agent config deps changed on {host} '
                        f'(last_deps={last_deps} -> deps={deps}); '
                        f'reconfiguring via SSH '
                        f'(agent_down={down}, has_agent_port={has_agent_port}, '
                        f'root_cert_match={root_cert_match})')
                    try:
                        self.mgr._daemon_action(daemon_spec, action='reconfig')
                    except Exception as e:
                        # Deps are only stamped on successful deploy/reconfig.
                        # Leaving them unchanged keeps last_deps != deps so we
                        # retry on the next serve cycle.
                        self.mgr.log.warning(
                            f'SSH reconfig of agent on {host} failed: {e}. '
                            f'Leaving agent config deps unchanged for retry')
                return down
        except Exception as e:
            self.mgr.log.warning(
                f'Agent on host {host} not ready to have config and deps checked: {e}')
        action = self.mgr.cache.get_scheduled_daemon_action(agent.hostname, agent.name())
        if action:
            try:
                daemon_spec = CephadmDaemonDeploySpec.from_daemon_description(agent)
                self.mgr._daemon_action(daemon_spec, action=action)
                self.mgr.cache.rm_scheduled_daemon_action(agent.hostname, agent.name())
            except Exception as e:
                self.mgr.log.debug(
                    f'Agent on host {host} not ready to {action}: {e}')
        return down
