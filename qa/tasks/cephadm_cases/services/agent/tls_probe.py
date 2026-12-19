#!/usr/bin/env python3
"""
TLS client used by the cephadm agent tests.

The test modules copy this file to the admin host and run it with the host's
own python3: the cephadm agent runs on that interpreter too, so it is always
there. Only the standard library is used. It is not imported by teuthology.

Sub-commands (each prints a single JSON document on stdout):

  peer HOST PORT --cacert FILE [--client-auth]
      TLS handshake, verifying the server certificate against FILE (no host
      name check: the tests compare the SANs themselves). Prints the server
      certificate: SHA-256 fingerprint of the DER form, subject CN, SANs.
      With --client-auth, TLS 1.3 is required, and the result also says
      how the server answered this client, which presents no certificate,
      once the handshake completed (in TLS 1.3 the server checks the client
      certificate after the client side of the handshake is done, so "ok"
      shows the server was reachable and verified first). "refusal" is the
      TLS alert the server sent (TLSV13_ALERT_CERTIFICATE_REQUIRED for a
      missing certificate), or another error, or "" if the server waited
      for a request, i.e. accepted the client.

  hold HOST PORT --count N --seconds S [--partial] [--sustain]
      Open N TCP connections that never complete a TLS handshake and keep
      them for S seconds. Without --partial nothing is sent; with it, the
      first bytes of a ClientHello are sent and the rest never comes. With
      --sustain, a connection the server closes (handshake timeout) is
      replaced at once, so N stalled clients are there for the whole time.
      Prints how many connections were opened, how many were replaced, how
      many the server still had open at the end, and (with --sustain) how
      steadily N were held: once a second, after replacing the closed ones,
      the number held is sampled ("samples", "short": samples below N,
      "min_held"), and failed connection attempts are counted.

  stale HOST PORT --cacert FILE --age S --stalled N [--timeout T]
      POST an empty agent report stamped as sent S seconds ago to
      https://HOST:PORT/data, while the server's workers are busy: N stalled
      connections are opened before the report, so it waits in the queue,
      and N more right after it, so other requests are still queued when it
      is served. Prints the reply.

Result of peer:
  {"ok", "error", "fingerprint", "cn", "dns", "ips", "refusal"}
Result of stale:
  {"status", "body", "error", "stalled"}
"""

import argparse
import hashlib
import http.client
import json
import socket
import ssl
import sys
import threading
import time
from typing import Any, Dict, List

TIMEOUT = 15
SENT_AT_HEADER = 'X-Cephadm-Agent-Sent-At'

# TLS record header (handshake, TLS 1.0 record version, 512 bytes) and the
# start of a ClientHello whose body never follows
PARTIAL_CLIENT_HELLO = b'\x16\x03\x01\x02\x00\x01\x00\x01\xfc\x03\x03'


def _san(cert: Dict[str, Any], kind: str) -> List[str]:
    return [v for k, v in cert.get('subjectAltName', ()) if k == kind]


def _cn(cert: Dict[str, Any]) -> str:
    for rdn in cert.get('subject', ()):
        for k, v in rdn:
            if k == 'commonName':
                return str(v)
    return ''


def _context(cacert: str) -> ssl.SSLContext:
    ctx = ssl.create_default_context(cafile=cacert)
    ctx.check_hostname = False
    # Python 3.13 turned on strict X.509 checks by default, which require a
    # keyUsage extension in CA certificates; the cephadm root CA has none.
    # What is checked here is the chain of trust, as on the agent's python.
    ctx.verify_flags &= ~getattr(ssl, 'VERIFY_X509_STRICT', 0)
    return ctx


def cmd_peer(args: argparse.Namespace) -> Dict[str, Any]:
    res: Dict[str, Any] = {'ok': False, 'error': '', 'fingerprint': '', 'cn': '',
                           'dns': [], 'ips': [], 'refusal': None}
    ctx = _context(args.cacert)
    if args.client_auth:
        # the refusal of a client without a certificate must come after a
        # completed handshake, not as an indistinct handshake failure
        ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    try:
        raw = socket.create_connection((args.host, args.port), timeout=TIMEOUT)
    except OSError as e:
        res['error'] = f'connect: {e}'
        return res
    try:
        with ctx.wrap_socket(raw, server_hostname=args.host) as s:
            cert = s.getpeercert() or {}
            der = s.getpeercert(binary_form=True) or b''
            res.update(ok=True, fingerprint=hashlib.sha256(der).hexdigest(),
                       cn=_cn(cert), dns=_san(cert, 'DNS'), ips=_san(cert, 'IP Address'))
            if args.client_auth:
                res['refusal'] = _refusal(s)
    except (ssl.SSLError, OSError) as e:
        res['error'] = f'{type(e).__name__}: {e}'
    return res


def _refusal(s: ssl.SSLSocket) -> str:
    """How the server answered after the handshake. Nothing is sent: data
    from the client would make the server's close a TCP reset, hiding the
    alert. A server that accepted the client waits for a request, so the
    read times out ("")."""
    s.settimeout(5)
    try:
        return 'closed' if s.recv(1) == b'' else 'data'
    except socket.timeout:
        return ''
    except ssl.SSLError as e:
        return str(e.reason or e)
    except OSError as e:
        return f'{type(e).__name__}: {e}'


def _still_open(s: socket.socket) -> bool:
    s.setblocking(False)
    try:
        return s.recv(1) != b''
    except BlockingIOError:
        return True
    except OSError:
        return False


def _stall(host: str, port: int, count: int, partial: bool) -> List[socket.socket]:
    """Open up to count connections that stall the server's TLS handshake
    (fewer if a connection attempt fails)."""
    socks: List[socket.socket] = []
    for _ in range(count):
        try:
            s = socket.create_connection((host, port), timeout=TIMEOUT)
            if partial:
                s.sendall(PARTIAL_CLIENT_HELLO)
            socks.append(s)
        except OSError:
            break
    return socks


def cmd_hold(args: argparse.Namespace) -> Dict[str, Any]:
    deadline = time.monotonic() + args.seconds
    socks = _stall(args.host, args.port, args.count, args.partial)
    opened = len(socks)
    replaced = failed = samples = short = 0
    min_held = len(socks)
    while time.monotonic() < deadline:
        time.sleep(1)
        if not args.sustain:
            continue
        alive = []
        for s in socks:
            if _still_open(s):
                alive.append(s)
            else:
                s.close()
        want = args.count - len(alive)
        new = _stall(args.host, args.port, want, args.partial)
        replaced += len(new)
        failed += want - len(new)
        socks = alive + new
        samples += 1
        short += len(socks) < args.count
        min_held = min(min_held, len(socks))
    still = sum(1 for s in socks if _still_open(s))
    for s in socks:
        s.close()
    return {'opened': opened, 'replaced': replaced, 'still_open': still,
            'samples': samples, 'short': short, 'min_held': min_held, 'failed': failed}


def cmd_stale(args: argparse.Namespace) -> Dict[str, Any]:
    res: Dict[str, Any] = {'status': 0, 'body': '', 'error': '', 'stalled': 0}

    def post() -> None:
        conn = http.client.HTTPSConnection(args.host, args.port, timeout=args.timeout,
                                           context=_context(args.cacert))
        try:
            conn.request('POST', '/data', body=b'{}', headers={
                'Content-Type': 'application/json',
                SENT_AT_HEADER: str(time.time() - args.age),
            })
            reply = conn.getresponse()
            res['status'] = reply.status
            res['body'] = reply.read(4096).decode(errors='replace')
        except (OSError, http.client.HTTPException) as e:
            res['error'] = f'{type(e).__name__}: {e}'
        finally:
            conn.close()

    before = _stall(args.host, args.port, args.stalled, partial=False)
    sender = threading.Thread(target=post)
    sender.start()
    # let the report's connection be accepted before the second batch
    time.sleep(2)
    after = _stall(args.host, args.port, args.stalled, partial=False)
    res['stalled'] = len(before) + len(after)
    sender.join(args.timeout + TIMEOUT)
    for s in before + after:
        s.close()
    return res


def main(argv: List[str]) -> int:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest='cmd', required=True)

    s = sub.add_parser('peer')
    s.add_argument('host')
    s.add_argument('port', type=int)
    s.add_argument('--cacert', required=True)
    s.add_argument('--client-auth', action='store_true')
    s.set_defaults(func=cmd_peer)

    s = sub.add_parser('hold')
    s.add_argument('host')
    s.add_argument('port', type=int)
    s.add_argument('--count', type=int, required=True)
    s.add_argument('--seconds', type=int, required=True)
    s.add_argument('--partial', action='store_true')
    s.add_argument('--sustain', action='store_true')
    s.set_defaults(func=cmd_hold)

    s = sub.add_parser('stale')
    s.add_argument('host')
    s.add_argument('port', type=int)
    s.add_argument('--cacert', required=True)
    s.add_argument('--age', type=int, required=True)
    s.add_argument('--stalled', type=int, required=True)
    s.add_argument('--timeout', type=int, default=300)
    s.set_defaults(func=cmd_stale)

    args = parser.parse_args(argv)
    json.dump(args.func(args), sys.stdout)
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
