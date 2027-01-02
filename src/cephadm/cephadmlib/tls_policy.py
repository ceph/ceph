import json
import shlex
from typing import Any, Dict, List, Optional, Tuple

from .exceptions import Error

TLS_POLICY_DIRECTIVES: Tuple[Tuple[str, str], ...] = (
    ('min_version', 'MinProtocol'),
    ('groups', 'Groups'),
    ('ciphersuites', 'Ciphersuites'),
    ('ciphers', 'CipherString'),
    ('sigalgs', 'SignatureAlgorithms'),
)

DEFAULT_OPENSSL_OVERLAY_PATH = '/tmp/ceph-openssl.cnf'

_OVERLAY_PY = r"""
import ctypes
import ctypes.util
import json
import os
import re
import subprocess
import sys

policy = json.loads(os.environ['CEPH_TLS_POLICY'])
out_path = os.environ['CEPH_OPENSSL_CONF_OUT']
directives = [
    ('min_version', 'MinProtocol'),
    ('groups', 'Groups'),
    ('ciphersuites', 'Ciphersuites'),
    ('ciphers', 'CipherString'),
    ('sigalgs', 'SignatureAlgorithms'),
]
pairs = [(d, policy[k]) for k, d in directives if policy.get(k)]
if not pairs:
    sys.exit(0)

# Fail-closed validation via OpenSSL SSL_CONF engine before exec'ing daemon.
libssl_name = ctypes.util.find_library('ssl') or 'libssl.so.3'
try:
    libssl = ctypes.CDLL(libssl_name)
except OSError:
    libssl = ctypes.CDLL('libssl.so.3')
libssl.TLS_method.restype = ctypes.c_void_p
libssl.SSL_CTX_new.argtypes = [ctypes.c_void_p]
libssl.SSL_CTX_new.restype = ctypes.c_void_p
libssl.SSL_CTX_free.argtypes = [ctypes.c_void_p]
libssl.SSL_CONF_CTX_new.restype = ctypes.c_void_p
libssl.SSL_CONF_CTX_free.argtypes = [ctypes.c_void_p]
libssl.SSL_CONF_CTX_set_flags.argtypes = [ctypes.c_void_p, ctypes.c_uint]
libssl.SSL_CONF_CTX_set_flags.restype = ctypes.c_uint
libssl.SSL_CONF_CTX_set_ssl_ctx.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
libssl.SSL_CONF_cmd.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p]
libssl.SSL_CONF_cmd.restype = ctypes.c_int
libssl.SSL_CONF_CTX_finish.argtypes = [ctypes.c_void_p]
libssl.SSL_CONF_CTX_finish.restype = ctypes.c_int

ctx = libssl.SSL_CTX_new(libssl.TLS_method())
cctx = libssl.SSL_CONF_CTX_new()
if not ctx or not cctx:
    sys.stderr.write('ceph tls_policy: failed to initialize OpenSSL probe context\n')
    sys.exit(1)
try:
    # SSL_CONF_FLAG_FILE (0x2) | SSL_CONF_FLAG_CLIENT (0x4) | SSL_CONF_FLAG_SERVER (0x8)
    libssl.SSL_CONF_CTX_set_flags(cctx, 0x0002 | 0x0004 | 0x0008)
    libssl.SSL_CONF_CTX_set_ssl_ctx(cctx, ctx)
    for directive, value in pairs:
        rc = libssl.SSL_CONF_cmd(cctx, directive.encode('utf-8'), value.encode('utf-8'))
        if rc <= 0:
            sys.stderr.write(
                f'ceph tls_policy: OpenSSL rejected {directive}={value!r} (rc={rc})\n'
            )
            sys.exit(1)
    if libssl.SSL_CONF_CTX_finish(cctx) != 1:
        sys.stderr.write('ceph tls_policy: OpenSSL SSL_CONF_CTX_finish failed\n')
        sys.exit(1)
finally:
    libssl.SSL_CONF_CTX_free(cctx)
    libssl.SSL_CTX_free(ctx)

# Locate the container's native openssl.cnf so providers (e.g. FIPS) stay intact.
src_candidates = []
if os.environ.get('OPENSSL_CONF'):
    src_candidates.append(os.environ['OPENSSL_CONF'])
try:
    out = subprocess.check_output(['openssl', 'version', '-d'], text=True, stderr=subprocess.DEVNULL)
    m = re.search(r'OPENSSLDIR:\s*"([^"]+)"', out)
    if m:
        src_candidates.append(os.path.join(m.group(1), 'openssl.cnf'))
except Exception:
    pass
src_candidates.extend(['/etc/pki/tls/openssl.cnf', '/etc/ssl/openssl.cnf'])

base_text = ''
for cand in src_candidates:
    if cand and os.path.isfile(cand):
        with open(cand, 'r', encoding='utf-8') as f:
            base_text = f.read()
        break

sections = {}
cur = ''
for raw in base_text.splitlines():
    line = raw.split('#', 1)[0].strip()
    if not line:
        continue
    m = re.match(r'^\[([^\]]+)\]$', line)
    if m:
        cur = m.group(1).strip()
        sections.setdefault(cur, {})
        continue
    if '=' in line:
        k, v = line.split('=', 1)
        sections.setdefault(cur, {})[k.strip()] = v.strip()

init_sect = sections.get('', {}).get('openssl_conf', '')
ssl_sect = sections.get(init_sect, {}).get('ssl_conf', '') if init_sect else ''
sys_sect = sections.get(ssl_sect, {}).get('system_default', '') if ssl_sect else ''

overlay = ['', '# Ceph global TLS policy overlay']
if not init_sect:
    init_sect = 'ceph_openssl_init'
    ssl_sect = 'ceph_ssl_sect'
    sys_sect = 'ceph_system_default_sect'
    base_text = f'openssl_conf = {init_sect}\n' + base_text
    overlay += [
        f'[{init_sect}]',
        f'ssl_conf = {ssl_sect}',
        '',
        f'[{ssl_sect}]',
        f'system_default = {sys_sect}',
        '',
    ]
elif not ssl_sect:
    ssl_sect = 'ceph_ssl_sect'
    sys_sect = 'ceph_system_default_sect'
    overlay += [
        f'[{init_sect}]',
        f'ssl_conf = {ssl_sect}',
        '',
        f'[{ssl_sect}]',
        f'system_default = {sys_sect}',
        '',
    ]
elif not sys_sect:
    sys_sect = 'ceph_system_default_sect'
    overlay += [
        f'[{ssl_sect}]',
        f'system_default = {sys_sect}',
        '',
    ]

overlay.append(f'[{sys_sect}]')
for directive, value in pairs:
    overlay.append(f'{directive} = {value}')

tmp_path = out_path + '.tmp'
with open(tmp_path, 'w', encoding='utf-8') as f:
    if base_text:
        f.write(base_text.rstrip('\n') + '\n')
    f.write('\n'.join(overlay) + '\n')
os.chmod(tmp_path, 0o644)
os.replace(tmp_path, out_path)
""".strip()


def normalize_tls_policy(raw: Any) -> Dict[str, str]:
    """Validate and return only non-empty OpenSSL TLS policy directives."""
    if not raw:
        return {}
    if not isinstance(raw, dict):
        raise Error('tls_policy must be a mapping')
    cleaned: Dict[str, str] = {}
    for key, _ in TLS_POLICY_DIRECTIVES:
        val = raw.get(key)
        if val is None:
            continue
        if not isinstance(val, str):
            raise Error(f'tls_policy.{key} must be a string')
        val = val.strip()
        if not val:
            continue
        if any(ch in val for ch in ('\n', '\r', '\x00')):
            raise Error(f'tls_policy.{key} contains invalid control characters')
        cleaned[key] = val
    return cleaned


def openssl_conf_overlay_shell_block(
    policy: Optional[Dict[str, str]],
    out_path: str = DEFAULT_OPENSSL_OVERLAY_PATH,
) -> str:
    """Build a POSIX shell block that creates and exports a FIPS-safe OPENSSL_CONF overlay.

    Returns an empty string when no policy directives are set so callers preserve
    their default entrypoint unchanged.
    """
    cleaned = normalize_tls_policy(policy)
    if not cleaned:
        return ''
    payload = shlex.quote(json.dumps(cleaned, sort_keys=True))
    out_q = shlex.quote(out_path)
    return (
        f"CEPH_TLS_POLICY={payload} CEPH_OPENSSL_CONF_OUT={out_q} "
        "python3 - <<'__CEPH_TLS_POLICY_EOF__'\n"
        f"{_OVERLAY_PY}\n"
        "__CEPH_TLS_POLICY_EOF__\n"
        f"export OPENSSL_CONF={out_q}\n"
    )


def openssl_wrapper_script(
    policy: Optional[Dict[str, str]],
    target_cmd: List[str],
    default_args: Optional[List[str]] = None,
    out_path: str = DEFAULT_OPENSSL_OVERLAY_PATH,
) -> str:
    """Build a complete POSIX sh entrypoint wrapper applying an OPENSSL_CONF overlay."""
    overlay = openssl_conf_overlay_shell_block(policy, out_path=out_path)
    cmd_str = ' '.join(shlex.quote(arg) for arg in target_cmd)
    if default_args:
        def_str = ' '.join(shlex.quote(arg) for arg in default_args)
        exec_block = (
            'if [ "$#" -eq 0 ]; then\n'
            f'    exec {cmd_str} {def_str}\n'
            'fi\n'
            f'exec {cmd_str} "$@"\n'
        )
    else:
        exec_block = f'exec {cmd_str} "$@"\n'
    return f"#!/bin/sh\nset -e\n{overlay}{exec_block}"
