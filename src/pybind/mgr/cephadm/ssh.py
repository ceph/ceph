import enum
import logging
import os
import asyncio
import concurrent
from tempfile import NamedTemporaryFile
from threading import Thread
from contextlib import contextmanager
from dataclasses import dataclass
from io import StringIO
from shlex import quote
from typing import TYPE_CHECKING, Optional, List, Tuple, Dict, Iterator, TypeVar, Awaitable, Union, Any, Sequence
from ceph.deployment.hostspec import normalize_hostname
from orchestrator import OrchestratorError
from .utils import is_fips_enabled, get_default_ssh_config

try:
    import asyncssh
except ImportError:
    asyncssh = None  # type: ignore

if TYPE_CHECKING:
    from cephadm.module import CephadmOrchestrator
    from asyncssh.connection import SSHClientConnection
    from asyncssh.public_key import SSHKeyPair

T = TypeVar('T')


logger = logging.getLogger(__name__)

asyncssh_logger = logging.getLogger('asyncssh')
asyncssh_logger.propagate = False


class HostConnectionError(OrchestratorError):
    def __init__(self, message: str, hostname: str, addr: str) -> None:
        super().__init__(message)
        self.hostname = hostname
        self.addr = addr


class RemoteExecutable(str):
    pass


class RemoteCommand:
    exe: RemoteExecutable
    args: List[str]

    def __init__(self, exe: RemoteExecutable, args: Optional[List[str]] = None) -> None:
        self.exe = exe
        self.args = args or []

    def __iter__(self) -> Iterator[str]:
        yield str(self.exe)
        for arg in self.args:
            yield arg

    def quoted(self) -> Iterator[str]:
        return (quote(a) for a in self)

    def __str__(self) -> str:
        return " ".join(self.quoted())

    def __repr__(self) -> str:
        # handy when debugging tests
        return f'<RemoteCommand>({self.exe!r}, {self.args!r})'

    def __eq__(self, other: object) -> bool:
        # handy when working with unit tests
        if not isinstance(other, self.__class__):
            return NotImplemented
        return other.exe == self.exe and other.args == self.args


class RemoteSudoCommand(RemoteCommand):
    use_sudo: bool = True

    def __init__(
        self, exe: RemoteExecutable, args: List[str], use_sudo: bool = True
    ) -> None:
        super().__init__(exe, args)
        self.use_sudo = use_sudo

    def __iter__(self) -> Iterator[str]:
        if self.use_sudo:
            yield 'sudo'
        for a in super().__iter__():
            yield a

    @classmethod
    def wrap(
        cls, other: RemoteCommand, use_sudo: bool = True
    ) -> 'RemoteSudoCommand':
        return cls(other.exe, other.args, use_sudo)


class Executables(RemoteExecutable, enum.Enum):
    CHMOD = RemoteExecutable('chmod')
    CHOWN = RemoteExecutable('chown')
    LS = RemoteExecutable('ls')
    MKDIR = RemoteExecutable('mkdir')
    MV = RemoteExecutable('mv')
    RM = RemoteExecutable('rm')
    SYSCTL = RemoteExecutable('sysctl')
    TOUCH = RemoteExecutable('touch')
    TRUE = RemoteExecutable('true')
    INVOKER = RemoteExecutable('/usr/libexec/cephadm_invoker.py')

    def __str__(self) -> str:
        return self.value


class EventLoopThread(Thread):

    def __init__(self) -> None:
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)

        super().__init__(target=self._loop.run_forever)
        self.start()

    def get_result(self, coro: Awaitable[T], timeout: Optional[int] = None) -> T:
        # useful to note: This "run_coroutine_threadsafe" returns a
        # concurrent.futures.Future, rather than an asyncio.Future. They are
        # fairly similar but have a few differences, notably in our case
        # that the result function of a concurrent.futures.Future accepts
        # a timeout argument
        future = asyncio.run_coroutine_threadsafe(coro, self._loop)
        try:
            return future.result(timeout)
        except (asyncio.TimeoutError, concurrent.futures.TimeoutError):
            # try to cancel the task before raising the exception further up
            future.cancel()
            raise

    def spawn(self, coro: Awaitable[T]) -> 'concurrent.futures.Future':
        """Start coro on the event loop without waiting for it.

        Unlike get_result() this never blocks the calling thread and never
        cancels the coroutine on a timeout. The returned
        concurrent.futures.Future is safe to poll from other threads with
        done()/result().
        """
        return asyncio.run_coroutine_threadsafe(coro, self._loop)


# Named security profile -> AsyncSSH algorithm mappings.
# pq-hybrid prioritizes ML-KEM hybrid KEX (X25519/P-384, excluding P-256) with
# classical fallback and leaves ciphers, MACs, and host keys at defaults.
# CNSA 2.0 profiles require ML-KEM-1024 hybrid KEX (mlkem1024nistp384-sha384),
# AES-256-GCM, and P-384 / RSA-SHA2-512 signatures (until OpenSSH and AsyncSSH
# standardize ssh-mldsa87).
@dataclass(frozen=True)
class SSHSecurityPolicy:
    profile: str = 'default'
    kex_algs: Tuple[str, ...] = ()
    encryption_algs: Tuple[str, ...] = ()
    mac_algs: Tuple[str, ...] = ()
    server_host_key_algs: Tuple[str, ...] = ()
    signature_algs: Tuple[str, ...] = ()


_NAMED_SSH_PROFILES: Dict[str, SSHSecurityPolicy] = {
    'default': SSHSecurityPolicy(profile='default'),
    'pq-hybrid': SSHSecurityPolicy(
        profile='pq-hybrid',
        kex_algs=(
            'mlkem768x25519-sha256',
            'mlkem1024nistp384-sha384',
            'curve25519-sha256',
            'curve25519-sha256@libssh.org',
            'ecdh-sha2-nistp384',
        ),
    ),
    'fips-140-3': SSHSecurityPolicy(
        profile='fips-140-3',
        kex_algs=('ecdh-sha2-nistp384', 'ecdh-sha2-nistp256'),
        encryption_algs=(
            'aes256-gcm@openssh.com',
            'aes128-gcm@openssh.com',
            'aes256-ctr',
            'aes128-ctr',
        ),
        mac_algs=(
            'hmac-sha2-512-etm@openssh.com',
            'hmac-sha2-256-etm@openssh.com',
            'hmac-sha2-512',
            'hmac-sha2-256',
        ),
        server_host_key_algs=(
            'ecdsa-sha2-nistp384',
            'ecdsa-sha2-nistp256',
            'rsa-sha2-512',
            'rsa-sha2-256',
            'ecdsa-sha2-nistp384-cert-v01@openssh.com',
            'ecdsa-sha2-nistp256-cert-v01@openssh.com',
            'rsa-sha2-512-cert-v01@openssh.com',
            'rsa-sha2-256-cert-v01@openssh.com',
        ),
        signature_algs=(
            'ecdsa-sha2-nistp384',
            'ecdsa-sha2-nistp256',
            'rsa-sha2-512',
            'rsa-sha2-256',
        ),
    ),
    'cnsa-2.0-transitional': SSHSecurityPolicy(
        profile='cnsa-2.0-transitional',
        kex_algs=('mlkem1024nistp384-sha384',),
        encryption_algs=('aes256-gcm@openssh.com',),
        mac_algs=(
            'hmac-sha2-512-etm@openssh.com',
            'hmac-sha2-512',
        ),
        server_host_key_algs=(
            'ecdsa-sha2-nistp384',
            'rsa-sha2-512',
            'ecdsa-sha2-nistp384-cert-v01@openssh.com',
            'rsa-sha2-512-cert-v01@openssh.com',
        ),
        signature_algs=(
            'ecdsa-sha2-nistp384',
            'rsa-sha2-512',
        ),
    ),
    'cnsa-2.0': SSHSecurityPolicy(
        profile='cnsa-2.0',
        kex_algs=('mlkem1024nistp384-sha384',),
        encryption_algs=('aes256-gcm@openssh.com',),
        mac_algs=(
            'hmac-sha2-512-etm@openssh.com',
            'hmac-sha2-512',
        ),
        server_host_key_algs=(
            'ecdsa-sha2-nistp384',
            'rsa-sha2-512',
            'ecdsa-sha2-nistp384-cert-v01@openssh.com',
            'rsa-sha2-512-cert-v01@openssh.com',
        ),
        signature_algs=(
            'ecdsa-sha2-nistp384',
            'rsa-sha2-512',
        ),
    ),
}

_STRICT_SSH_PROFILES = ('fips-140-3', 'cnsa-2.0-transitional', 'cnsa-2.0')
_CNSA_SSH_PROFILES = ('cnsa-2.0-transitional', 'cnsa-2.0')


def _parse_csv_algs(raw: Any) -> Tuple[str, ...]:
    if not isinstance(raw, str):
        return ()
    return tuple(item.strip() for item in raw.split(',') if item.strip())


class SSHManager:

    # Retry count for connection/channel errors - easy to change
    SSH_RETRY_COUNT = 3

    # SSH Channel Open Error codes (from RFC 4254)
    # Only retry on transient/recoverable errors
    CHANNEL_OPEN_RECOVERABLE_CODES = {
        2,  # OPEN_CONNECT_FAILED - connection to target failed (may be transient)
        4,  # OPEN_RESOURCE_SHORTAGE - server lacks resources (may clear up)
    }

    def __init__(self, mgr: "CephadmOrchestrator"):
        self.mgr: "CephadmOrchestrator" = mgr
        self.cons: Dict[str, "SSHClientConnection"] = {}
        # cephadm SSH identity, loaded by _reconfig_ssh()
        self._client_keys: Optional[Sequence["SSHKeyPair"]] = None
        # address each cached connection was opened to
        self._con_addrs: Dict[str, str] = {}
        # serializes opening a connection to a host, see _remote_connection()
        self._con_locks: Dict[str, asyncio.Lock] = {}
        # bumped by the resets of all connections and of each host's: a
        # connection opened across a reset is not kept, see _remote_connection()
        self._cons_generation = 0
        self._con_generations: Dict[str, int] = {}

    def _is_conn_valid(self, conn: "SSHClientConnection") -> bool:
        """Safely check if an AsyncSSH connection is still valid and usable."""
        try:
            if conn is None:
                return False
            if hasattr(conn, "is_connected") and not conn.is_connected():
                return False
            if hasattr(conn, "is_closing") and conn.is_closing():
                return False
            if hasattr(conn, "is_closed") and callable(conn.is_closed) and conn.is_closed():
                return False
            return True
        except Exception:
            return False

    async def _remote_connection(self,
                                 host: str,
                                 addr: Optional[str] = None,
                                 ) -> "SSHClientConnection":
        """Return the connection to a host, opening it if needed.

        One connection per host, shared by all the commands for the host
        (each command or SFTP session is a channel of the connection). It
        is reused as long as it is open and was opened to the same address,
        including for a host not in the inventory yet: checking a new host
        and copying the cephadm binary to it runs about a dozen commands.
        A connection to another address (a host re-added or checked with a
        new address) is closed and replaced.
        """
        # Without the lock, concurrent commands for a host that find no
        # usable connection would each open one, and all but the last
        # cached one would be left open.
        lock = self._con_locks.setdefault(host, asyncio.Lock())
        async with lock:
            while True:
                conn_addr = addr
                if not conn_addr and host in self.mgr.inventory:
                    conn_addr = self.mgr.inventory.get_addr(host)
                if not conn_addr:
                    raise OrchestratorError("host address is empty")

                existing_conn = self.cons.get(host)
                if existing_conn:
                    if not self._is_conn_valid(existing_conn):
                        logger.debug(f'Existing connection to {host} is invalid, creating new connection')
                        await self._reset_con(host, existing_conn)
                    elif self._con_addrs.get(host) != conn_addr:
                        logger.debug(f'Existing connection to {host} is to '
                                     f'{self._con_addrs.get(host)}, not {conn_addr}: replacing it')
                        await self._reset_con(host, existing_conn)
                    else:
                        self.mgr.offline_hosts_remove(host)
                        return existing_conn

                generation = self._con_generation(host)
                conn = await self._connect(host, conn_addr)
                self.cons[host] = conn
                self._con_addrs[host] = conn_addr
                if generation == self._con_generation(host):
                    break
                # The connections to the host were reset while this one was
                # being opened (host removed or its address changed, SSH
                # key, user or config changed): it may use the old settings.
                # Close it and start over, as if this call came after the
                # reset: the address is looked up again, so a removed host
                # fails and a new address is used. The generation is checked
                # after the connection is cached: _reset_cons() runs in
                # another thread, and closes whatever it finds cached once
                # it has bumped the generation.
                logger.debug(f'Connections to {host} were reset while connecting: starting over')
                await self._reset_con(host, conn)

        self.mgr.offline_hosts_remove(host)

        return conn

    def resolve_ssh_policy(self, warn_ignored: bool = False) -> SSHSecurityPolicy:
        """Resolve effective AsyncSSH algorithm policy from global security_profile.

        Custom ssh_* module options are honored strictly when
        security_profile == 'custom'. Unrecognized profiles raise ValueError
        so callers fail closed.
        """
        raw_policy = self.mgr.get_tls_policy() if hasattr(self.mgr, 'get_tls_policy') else {}
        profile = 'default'
        if isinstance(raw_policy, dict):
            raw_prof = raw_policy.get('profile', 'default')
            if isinstance(raw_prof, str):
                profile = raw_prof.strip().lower() or 'default'

        custom_kex = _parse_csv_algs(getattr(self.mgr, 'ssh_kex_algs', ''))
        custom_ciphers = _parse_csv_algs(getattr(self.mgr, 'ssh_ciphers', ''))
        custom_macs = _parse_csv_algs(getattr(self.mgr, 'ssh_macs', ''))
        custom_host_keys = _parse_csv_algs(getattr(self.mgr, 'ssh_host_key_algs', ''))
        has_custom_ssh = any((custom_kex, custom_ciphers, custom_macs, custom_host_keys))

        if profile == 'custom':
            sig_algs = tuple(
                a for a in custom_host_keys if not a.endswith('-cert-v01@openssh.com')
            )
            return SSHSecurityPolicy(
                profile='custom',
                kex_algs=custom_kex,
                encryption_algs=custom_ciphers,
                mac_algs=custom_macs,
                server_host_key_algs=custom_host_keys,
                signature_algs=sig_algs,
            )

        if profile not in _NAMED_SSH_PROFILES:
            raise ValueError(
                f"Unrecognized security_profile '{profile}' for cephadm SSH"
            )

        if warn_ignored and has_custom_ssh:
            logger.warning(
                "Custom cephadm ssh_* algorithm options are ignored while "
                "security_profile='%s' (set security_profile='custom' to apply them)",
                profile,
            )

        return _NAMED_SSH_PROFILES[profile]

    async def _connect(self, host: str, addr: str) -> "SSHClientConnection":
        local_fips = is_fips_enabled()
        target_fips = self.mgr.cache.get_host_fips_enabled(host)
        logger.debug(
            'FIPS state for SSH connection to %s: local=%s, target=%s',
            host,
            local_fips,
            target_fips,
        )

        try:
            ssh_policy = self.resolve_ssh_policy(warn_ignored=True)
        except ValueError as e:
            raise HostConnectionError(str(e), host, addr)

        if self.mgr.ssh_pub:
            key_parts = self.mgr.ssh_pub.strip().split(maxsplit=1)
            key_type = key_parts[0] if key_parts else ''
            if (local_fips or ssh_policy.profile in _STRICT_SSH_PROFILES) and key_type in (
                'ssh-ed25519',
                'ssh-ed25519-cert-v01@openssh.com',
            ):
                reason = (
                    f"security profile '{ssh_policy.profile}'"
                    if ssh_policy.profile in _STRICT_SSH_PROFILES
                    else 'FIPS mode'
                )
                raise HostConnectionError(
                    f'The configured cephadm SSH identity uses ED25519, '
                    f'which is not supported under {reason}. '
                    f'Replace the cephadm SSH identity with an ECDSA P-384 or RSA key.',
                    host,
                    addr,
                )
            if ssh_policy.profile in _CNSA_SSH_PROFILES and key_type in (
                'ecdsa-sha2-nistp256',
                'ecdsa-sha2-nistp256-cert-v01@openssh.com',
            ):
                raise HostConnectionError(
                    f"The configured cephadm SSH identity uses ECDSA P-256, "
                    f"which is not supported under security profile '{ssh_policy.profile}'. "
                    f"Replace the cephadm SSH identity with an ECDSA P-384 or RSA-4096 key.",
                    host,
                    addr,
                )

        assert self.mgr.ssh_user
        n = self.mgr.ssh_user + '@' + addr
        logger.debug("Opening connection to {} with ssh options '{}'".format(
            n, self.mgr._ssh_options))

        asyncssh.set_log_level(self.mgr.asyncssh_log_level)
        # asyncssh.set_debug_level() only accepts 1-3, so 0 (the "no extra
        # verbosity" default) maps to asyncssh's minimum of 1. Debug output
        # is turned off via asyncssh_log_level (INFO/WARNING/ERROR)

        asyncssh.set_debug_level(self.mgr.asyncssh_debug_level
                                 if self.mgr.asyncssh_debug_level > 0 else 1)

        with self.redirect_log(host, addr):
            try:
                opt_kwargs: Dict[str, Any] = {
                    'keepalive_interval': self.mgr.ssh_keepalive_interval,
                    'keepalive_count_max': self.mgr.ssh_keepalive_count_max,
                }
                if ssh_policy.kex_algs:
                    opt_kwargs['kex_algs'] = ssh_policy.kex_algs
                if ssh_policy.encryption_algs:
                    opt_kwargs['encryption_algs'] = ssh_policy.encryption_algs
                if ssh_policy.mac_algs:
                    opt_kwargs['mac_algs'] = ssh_policy.mac_algs
                if ssh_policy.server_host_key_algs:
                    opt_kwargs['server_host_key_algs'] = ssh_policy.server_host_key_algs
                if ssh_policy.signature_algs:
                    opt_kwargs['signature_algs'] = ssh_policy.signature_algs
                ssh_options = asyncssh.SSHClientConnectionOptions(**opt_kwargs)
                # the identity loaded by _reconfig_ssh(); the key file if
                # it could not be loaded (the error is then reported here)
                client_keys: Sequence[Union[str, "SSHKeyPair"]]
                if self._client_keys:
                    client_keys = self._client_keys
                else:
                    client_keys = [self.mgr.tkey.name]
                conn = await asyncssh.connect(addr, username=self.mgr.ssh_user, client_keys=client_keys,
                                              known_hosts=None, config=[self.mgr.ssh_config_fname],
                                              preferred_auth=['publickey'], options=ssh_options)
            except OSError:
                raise
            except asyncssh.Error:
                raise
            except Exception:
                raise
        return conn

    @contextmanager
    def redirect_log(self, host: str, addr: str) -> Iterator[None]:
        log_string = StringIO()
        ch = logging.StreamHandler(log_string)
        # No handler-level filter: asyncssh_log_level governs capture via the logger.
        # Do not add ch.setLevel() here; it would be a second, tighter gate that
        # silently drops records the logger already allowed.
        asyncssh_logger.addHandler(ch)

        try:
            yield
        except OSError as e:
            self.mgr.offline_hosts.add(normalize_hostname(host))
            log_content = log_string.getvalue()
            msg = f"Can't communicate with remote host `{addr}`, possibly because the host is not reachable or python3 is not installed on the host. {str(e)}"
            logger.exception(msg)
            if log_content:
                logger.debug(f'SSH log for {host} ({addr}): {log_content}')
            raise HostConnectionError(msg, host, addr)
        except asyncssh.Error as e:
            self.mgr.offline_hosts.add(normalize_hostname(host))
            log_content = log_string.getvalue()
            msg = f'Failed to connect to {host} ({addr}). {str(e)}'
            logger.exception(msg)
            if log_content:
                logger.debug(f'SSH log for {host} ({addr}): {log_content}')
            raise HostConnectionError(msg, host, addr)
        except Exception as e:
            self.mgr.offline_hosts.add(normalize_hostname(host))
            log_content = log_string.getvalue()
            msg = f'Failed to connect to {host} ({addr}): {repr(e)}'
            logger.exception(msg)
            if log_content:
                logger.debug(f'SSH log for {host} ({addr}): {log_content}')
            raise HostConnectionError(msg, host, addr)
        finally:
            log_string.flush()
            asyncssh_logger.removeHandler(ch)

    def remote_connection(self,
                          host: str,
                          addr: Optional[str] = None,
                          ) -> "SSHClientConnection":
        with self.mgr.async_timeout_handler(host, f'ssh {host} (addr {addr})'):
            return self.mgr.wait_async(self._remote_connection(host, addr))

    def _enforce_sudo_hardening(
        self,
        host: str,
        cmd_components: RemoteCommand
    ) -> None:
        """
        Enforce that commands are wrapped with invoker when SSH hardening
        is enabled.
        """
        if not self.mgr.sudo_hardening:
            return

        is_wrapped = (
            isinstance(cmd_components.exe, RemoteExecutable)
            and str(cmd_components.exe) == str(Executables.INVOKER)
        )
        if not is_wrapped:
            msg = (f'SSH hardening is enabled but command is not '
                   f'wrapped with invoker for host {host}. '
                   f'Command: {cmd_components}')
            logger.error(msg)
            raise OrchestratorError(msg)

    async def _execute_command(self,
                               host: str,
                               cmd_components: RemoteCommand,
                               stdin: Optional[Union[str, bytes]] = None,
                               addr: Optional[str] = None,
                               log_command: Optional[bool] = True,
                               ) -> Tuple[str, str, int]:

        conn = await self._remote_connection(host, addr)
        # Enforce invoker usage if SSH hardening is enabled
        self._enforce_sudo_hardening(host, cmd_components)

        use_sudo = (self.mgr.ssh_user != 'root')
        rcmd = RemoteSudoCommand.wrap(cmd_components, use_sudo=use_sudo)
        try:
            address = addr or self.mgr.inventory.get_addr(host)
        except Exception:
            address = host
        if log_command:
            logger.debug(f'[{host}] Running command: {rcmd}')

        # Retry logic for transient connection/channel errors
        for attempt in range(self.SSH_RETRY_COUNT):
            try:
                run_kw: Dict[str, Any] = {}
                if stdin is not None:
                    run_kw['input'] = stdin
                    # Bytes stdin: use encoding=None (else asyncssh expects str).
                    if isinstance(stdin, bytes):
                        run_kw['encoding'] = None
                r = await conn.run(str(rcmd), **run_kw)
                break  # Success, exit retry loop
            # Handle retryable exceptions (connection/channel errors)
            # Note: handle these Exceptions otherwise you might get a weird error like
            # TypeError: __init__() missing 1 required positional argument: 'reason'
            # (due to the asyncssh error interacting with raise_if_exception)

            # Retryable exception types for SSH command execution
            except (
                asyncssh.ChannelOpenError,
                asyncssh.ConnectionLost,
                asyncssh.DisconnectError,
                asyncio.TimeoutError,
                OSError,
            ) as e:
                error_type = type(e).__name__
                logger.exception('Command exection failed with %s', error_type)
                # For ChannelOpenError, check if the error code is recoverable
                if isinstance(e, asyncssh.ChannelOpenError):
                    error_code = getattr(e, 'code', None)
                    logger.debug(
                        f'{error_type} (code={error_code}) on attempt '
                        f'{attempt + 1}/{self.SSH_RETRY_COUNT} '
                        f'for host {host}: {str(e)}')
                    # Check if this error code is recoverable/retryable
                    if error_code not in self.CHANNEL_OPEN_RECOVERABLE_CODES:
                        # Non-recoverable error code, don't retry
                        logger.debug(
                            f'ChannelOpenError code {error_code} is not recoverable, '
                            f'not retrying for host {host}')
                        await self._reset_con(host, conn)
                        self.mgr.offline_hosts.add(normalize_hostname(host))
                        raise HostConnectionError(
                            f'Unable to reach remote host {host}. {str(e)}',
                            host, address)
                else:
                    logger.debug(
                        f'{error_type} on attempt {attempt + 1}/{self.SSH_RETRY_COUNT} '
                        f'for host {host}: {str(e)}')

                # Reset connection and get a new one for retry
                await self._reset_con(host, conn)
                if attempt < self.SSH_RETRY_COUNT - 1:
                    # Not the last attempt, try to get a new connection
                    try:
                        conn = await self._remote_connection(host, addr)
                    except Exception as conn_e:
                        logger.debug(
                            f'Failed to re-establish connection to {host} '
                            f'on retry: {str(conn_e)}')
                        # Continue to next attempt, connection will be retried
                        continue
                else:
                    # Last attempt failed, raise the error
                    self.mgr.offline_hosts.add(normalize_hostname(host))
                    raise HostConnectionError(
                        f'Unable to reach remote host {host} after '
                        f'{self.SSH_RETRY_COUNT} attempts. {str(e)}',
                        host, address)
            except asyncssh.ProcessError as e:
                msg = f"ProcessError cannot execute the command '{rcmd}' on the {host}. {str(e.stderr)}."
                logger.exception(msg)
                await self._reset_con(host, conn)
                self.mgr.offline_hosts.add(normalize_hostname(host))
                raise HostConnectionError(msg, host, address)
            except Exception as e:
                error_type = type(e).__name__
                msg = (f"Generic error {error_type} while executing command '{rcmd}' "
                       f"on the host {host}. {str(e)}.")
                logger.exception(msg)
                await self._reset_con(host, conn)
                self.mgr.offline_hosts.add(normalize_hostname(host))
                raise HostConnectionError(msg, host, address)

        def _rstrip(v: Union[bytes, str, None]) -> str:
            if not v:
                return ''
            if isinstance(v, str):
                return v.rstrip('\n')
            if isinstance(v, bytes):
                return v.decode().rstrip('\n')
            raise OrchestratorError(
                f'Unable to parse ssh output with type {type(v)} from remote host {host}')

        out = _rstrip(r.stdout)
        err = _rstrip(r.stderr)
        rc = r.returncode if r.returncode else 0

        return out, err, rc

    def execute_command(self,
                        host: str,
                        cmd: RemoteCommand,
                        stdin: Optional[Union[str, bytes]] = None,
                        addr: Optional[str] = None,
                        log_command: Optional[bool] = True
                        ) -> Tuple[str, str, int]:
        with self.mgr.async_timeout_handler(host, " ".join(cmd)):
            return self.mgr.wait_async(self._execute_command(host, cmd, stdin, addr, log_command))

    async def _check_execute_command(self,
                                     host: str,
                                     cmd: RemoteCommand,
                                     stdin: Optional[Union[str, bytes]] = None,
                                     addr: Optional[str] = None,
                                     log_command: Optional[bool] = True
                                     ) -> str:
        out, err, code = await self._execute_command(host, cmd, stdin, addr, log_command)
        if code != 0:
            msg = f'Command {cmd} failed. {err}'
            logger.debug(msg)
            raise OrchestratorError(msg)
        return out

    def check_execute_command(self,
                              host: str,
                              cmd: RemoteCommand,
                              stdin: Optional[Union[str, bytes]] = None,
                              addr: Optional[str] = None,
                              log_command: Optional[bool] = True,
                              ) -> str:
        with self.mgr.async_timeout_handler(host, " ".join(cmd)):
            return self.mgr.wait_async(self._check_execute_command(host, cmd, stdin, addr, log_command))

    async def _sftp_put(self,
                        host: str,
                        conn: "SSHClientConnection",
                        local_path: str,
                        remote_path: str,
                        ) -> None:
        """Copy a local file to a host over SFTP.

        The transfer doesn't go through _execute_command(), so the
        connection it failed on is reset here. Not on every failure: an
        SFTP failure (permission denied, no space left...) doesn't
        necessarily invalidate the SSH connection, which may be in use by
        other commands for the host. Only reset it on a transport failure,
        or when the connection is no longer valid. A failure that leaves
        the connection valid (a ChannelOpenError, for example) is handled
        by the next command run on it, in _execute_command().
        """
        try:
            async with conn.start_sftp_client() as sftp:
                await sftp.put(local_path, remote_path)
        except Exception as e:
            if isinstance(e, asyncssh.DisconnectError) or not self._is_conn_valid(conn):
                await self._reset_con(host, conn)
            raise

    async def _write_remote_file(self,
                                 host: str,
                                 path: str,
                                 content: bytes,
                                 mode: Optional[int] = None,
                                 uid: Optional[int] = None,
                                 gid: Optional[int] = None,
                                 addr: Optional[str] = None,
                                 ) -> None:
        """This method will be used to only write cephadm binary when sudo_hardening is disbaled.
        Other host files are written via ``cephadm deploy-file`` on the target host.
        """
        try:
            cephadm_tmp_dir = f"/tmp/cephadm-{self.mgr._cluster_fsid}"
            dirname = os.path.dirname(path)
            mkdir = RemoteCommand(Executables.MKDIR, ['-p', dirname])
            await self._check_execute_command(host, mkdir, addr=addr)
            mkdir2 = RemoteCommand(Executables.MKDIR, ['-p', cephadm_tmp_dir + dirname])
            await self._check_execute_command(host, mkdir2, addr=addr)
            tmp_path = cephadm_tmp_dir + path + '.new'
            touch = RemoteCommand(Executables.TOUCH, [tmp_path])
            await self._check_execute_command(host, touch, addr=addr)
            if self.mgr.ssh_user != 'root':
                assert self.mgr.ssh_user
                chown = RemoteCommand(
                    Executables.CHOWN,
                    ['-R', self.mgr.ssh_user, cephadm_tmp_dir]
                )
                await self._check_execute_command(host, chown, addr=addr)
                chmod = RemoteCommand(Executables.CHMOD, [str(644), tmp_path])
                await self._check_execute_command(host, chmod, addr=addr)
            with NamedTemporaryFile(prefix='cephadm-write-remote-file-') as f:
                os.fchmod(f.fileno(), 0o600)
                f.write(content)
                f.flush()
                conn = await self._remote_connection(host, addr)
                await self._sftp_put(host, conn, f.name, tmp_path)
            if uid is not None and gid is not None:
                # shlex quote takes str or byte object, not int
                chown = RemoteCommand(
                    Executables.CHOWN,
                    ['-R', str(uid) + ':' + str(gid), tmp_path]
                )
                await self._check_execute_command(host, chown, addr=addr)
            if mode is not None:
                chmod = RemoteCommand(Executables.CHMOD, [oct(mode)[2:], tmp_path])
                await self._check_execute_command(host, chmod, addr=addr)
            mv = RemoteCommand(Executables.MV, ['-Z', tmp_path, path])
            await self._check_execute_command(host, mv, addr=addr)
        except Exception as e:
            msg = f"Unable to write {host}:{path}: {e}"
            logger.exception(msg)
            raise OrchestratorError(msg)

    async def _deploy_cephadm_binary_via_invoker(
        self,
        host: str,
        cephadm_path: str,
        cephadm_content: bytes,
        addr: Optional[str] = None
    ) -> None:
        """
        Deploy cephadm binary using the invoker for secure operations.
        This creates a temp file locally, copies it to remote host, then
        calls the invoker to perform all deployment operations.
        """
        with NamedTemporaryFile(prefix='cephadm-deploy-', delete=False) as local_tmp:
            local_tmp.write(cephadm_content)
            local_tmp.flush()
            local_tmp_path = local_tmp.name

        try:
            remote_tmp_path = f'/tmp/cephadm-{self.mgr._cluster_fsid}.new'

            conn = await self._remote_connection(host, addr)
            await self._sftp_put(host, conn, local_tmp_path, remote_tmp_path)

            invoker_cmd = RemoteCommand(
                Executables.INVOKER,
                ['deploy_binary', remote_tmp_path, cephadm_path]
            )
            await self._execute_command(host, invoker_cmd, addr=addr)

        finally:
            try:
                os.unlink(local_tmp_path)
            except OSError:
                pass

    def _con_generation(self, host: str) -> Tuple[int, int]:
        return self._cons_generation, self._con_generations.get(host, 0)

    async def _reset_con(self, host: str,
                         conn: Optional["SSHClientConnection"] = None) -> None:
        """Close the cached connection to a host.

        With conn, close that connection: the one a command failed on. It
        is dropped from the cache only if it is still the cached one, so a
        connection opened since then, maybe in use by other commands, is
        left alone.

        Without conn (host removed, address changed), a connection being
        opened to the host is not kept either: see _remote_connection().
        """
        cached = self.cons.get(host)
        if conn is None:
            self._con_generations[host] = self._con_generations.get(host, 0) + 1
            conn = cached
        if conn is None:
            return
        logger.debug(f'_reset_con close {host}')
        conn.close()
        if cached is conn:
            del self.cons[host]
            self._con_addrs.pop(host, None)

    def reset_con(self, host: str) -> None:
        with self.mgr.async_timeout_handler(cmd=f'resetting ssh connection to {host}'):
            self.mgr.wait_async(self._reset_con(host))

    def _reset_cons(self) -> None:
        """Close all connections (SSH key, user or config changed).

        Called from the mgr threads, not from the SSH event loop, which may
        be opening or caching connections meanwhile: bump the generation
        first, so that connections being opened are not kept (see
        _remote_connection()), then close a snapshot of the cache.
        """
        self._cons_generation += 1
        cons = self.cons
        self.cons = {}
        self._con_addrs = {}
        for host, conn in list(cons.items()):
            logger.debug(f'_reset_cons close {host}')
            conn.close()

    def _load_client_keys(self) -> Optional[Sequence["SSHKeyPair"]]:
        """Load the cephadm SSH identity (key, certificate) once.

        Given the key file name, asyncssh.connect() reads and parses the key
        again for every new connection. For an RSA key this includes the
        key validation, which costs 0.05-0.3 s of CPU and holds the GIL the
        whole time. Adding hundreds of hosts at once, or reconnecting to
        every host after a mgr failover, stalls the mgr for that long per
        host. Load the key here, once per identity change, and pass the
        loaded key pairs to every connection.

        Returns None if the key can't be loaded: connections then use the
        key file as before, and report the error for each host.
        """
        if asyncssh is None:
            return None
        try:
            # Same as client_keys=[key file] in asyncssh.connect(): the key,
            # and the certificate from '<key file>-cert.pub' if present.
            return asyncssh.load_keypairs([self.mgr.tkey.name])
        except Exception as e:
            logger.warning('Unable to load the cephadm SSH identity, '
                           'connections will read the key file: %s', e)
            return None

    def _reconfig_ssh(self) -> None:
        temp_files = []  # type: list
        ssh_options = []  # type: List[str]

        # ssh_config
        self.mgr.ssh_config_fname = self.mgr.ssh_config_file
        ssh_config = self.mgr.get_store("ssh_config")
        if ssh_config is not None or self.mgr.ssh_config_fname is None:
            if not ssh_config:
                ssh_config = get_default_ssh_config()
            f = NamedTemporaryFile(prefix='cephadm-conf-')
            os.fchmod(f.fileno(), 0o600)
            f.write(ssh_config.encode('utf-8'))
            f.flush()  # make visible to other processes
            temp_files += [f]
            self.mgr.ssh_config_fname = f.name
        if self.mgr.ssh_config_fname:
            self.mgr.validate_ssh_config_fname(self.mgr.ssh_config_fname)
            ssh_options += ['-F', self.mgr.ssh_config_fname]
        self.mgr.ssh_config = ssh_config

        # identity
        ssh_key = self.mgr.get_store("ssh_identity_key")
        ssh_pub = self.mgr.get_store("ssh_identity_pub")
        ssh_cert = self.mgr.get_store("ssh_identity_cert")
        self.mgr.ssh_pub = ssh_pub
        self.mgr.ssh_key = ssh_key
        self.mgr.ssh_cert = ssh_cert
        if ssh_key:
            self.mgr.tkey = NamedTemporaryFile(prefix='cephadm-identity-')
            self.mgr.tkey.write(ssh_key.encode('utf-8'))
            os.fchmod(self.mgr.tkey.fileno(), 0o600)
            self.mgr.tkey.flush()  # make visible to other processes
            temp_files += [self.mgr.tkey]
            if ssh_pub:
                tpub = open(self.mgr.tkey.name + '.pub', 'w')
                os.fchmod(tpub.fileno(), 0o600)
                tpub.write(ssh_pub)
                tpub.flush()  # make visible to other processes
                temp_files += [tpub]
            if ssh_cert:
                tcert = open(self.mgr.tkey.name + '-cert.pub', 'w')
                os.fchmod(tcert.fileno(), 0o600)
                tcert.write(ssh_cert)
                tcert.flush()  # make visible to other processes
                temp_files += [tcert]
            ssh_options += ['-i', self.mgr.tkey.name]
        self._client_keys = self._load_client_keys() if ssh_key else None

        self.mgr._temp_files = temp_files
        if ssh_options:
            self.mgr._ssh_options = ' '.join(ssh_options)
        else:
            self.mgr._ssh_options = None

        if self.mgr.mode == 'root':
            self.mgr.ssh_user = self.mgr.get_store('ssh_user', default='root')
        elif self.mgr.mode == 'cephadm-package':
            self.mgr.ssh_user = 'cephadm'

        self._reset_cons()
