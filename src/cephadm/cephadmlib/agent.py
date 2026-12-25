import gzip
from urllib.error import HTTPError, URLError
from urllib.request import urlopen, Request
from typing import Optional, Any, Dict, Tuple
import importlib
import logging

from .net_utils import wrap_ipv6

logger = logging.getLogger()


def make_json_request(
    url: str,
    json_bytes: bytes,
    compress: bool,
    headers: Optional[Dict[str, str]] = None,
) -> Optional[Request]:
    """
    Create a JSON POST request, optionally gzip-compressed. `json_bytes` must be JSON-encoded bytes.
    """
    if not json_bytes:
        logger.error(
            'Cannot send empty JSON payload — returning empty Request.'
        )
        return None

    request_headers = dict(headers or {})

    if compress:
        original_size = len(json_bytes)
        json_bytes = gzip.compress(json_bytes)
        compressed_size = len(json_bytes)
        compression_ratio = 100 * (1 - compressed_size / original_size)
        logger.debug(
            f'Compression reduced payload size by {compression_ratio:.1f}% ({original_size} → {compressed_size} bytes)'
        )
        request_headers.update(
            {
                'Content-Type': 'application/json',
                'Content-Encoding': 'gzip',
                'Accept-Encoding': 'gzip',
            }
        )
    else:
        request_headers['Content-Type'] = 'application/json'
    return Request(url, json_bytes, request_headers)


def http_query(
    addr: str = '',
    port: str = '',
    data: Optional[bytes] = None,
    endpoint: str = '',
    ssl_ctx: Optional[Any] = None,
    timeout: Optional[int] = 10,
    compress: bool = False,
    headers: Optional[Dict[str, str]] = None,
) -> Tuple[int, str]:
    """
    Perform an HTTPS POST request with optional gzip-compressed JSON payload.

    `data` should be a JSON-encoded bytes object (not already compressed).
    """
    url = f'https://{wrap_ipv6(addr)}:{port}{endpoint}'
    logger.debug(f'Sending query to {url} (compression={compress})')
    try:
        req = (
            make_json_request(url, data, compress, headers)
            if data
            else Request(url, headers=headers or {})
        )
        if req is not None:
            with urlopen(req, context=ssl_ctx, timeout=timeout) as response:
                response_str = response.read()
                response_status = response.status
        else:
            return (-1, 'Empty payload — request not sent')

    except HTTPError as e:
        logger.debug(f'{e.code} {e.reason}')
        response_status = e.code
        response_str = e.reason
    except URLError as e:
        logger.debug(f'{e.reason}')
        response_status = -1
        response_str = str(e.reason)
    except Exception as e:
        logger.error(f'Unexpected error: {e}')
        raise

    return (
        response_status,
        response_str.decode('utf-8')
        if isinstance(response_str, bytes)
        else response_str,
    )


def _load_version_module() -> Optional[object]:
    """Import and return the cephadm version module.

    Tries ``_cephadmmeta.version`` first (the current bundled location),
    then falls back to the legacy ``_version`` module.  Returns ``None``
    when neither is importable.

    Note: the ``zmod``/zipimport path used by ``command_version`` for
    verbose output is intentionally omitted here; we only need the version
    string.
    """
    try:
        return importlib.import_module('_cephadmmeta.version')
    except ImportError:
        pass
    try:
        return importlib.import_module('_version')
    except ImportError:
        return None


def get_agent_version() -> Optional[str]:
    """Return the ``CEPH_GIT_NICE_VER`` string for the running cephadm.

    Uses :func:`_load_version_module` to locate the version module.
    Returns ``None`` when the version cannot be determined.
    """
    vmod = _load_version_module()
    if vmod is not None:
        return getattr(vmod, 'CEPH_GIT_NICE_VER', None)
    return None
