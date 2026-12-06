# -*- coding: utf-8 -*-
"""JWKS and OIDC discovery cache for a single configured issuer."""

import logging
import time
from typing import Any, Callable, Dict, Optional
from urllib.parse import urljoin, urlparse

import requests

logger = logging.getLogger(__name__)

Fetcher = Callable[[str, bool], Dict[str, Any]]

CONNECT_TIMEOUT = 5
READ_TIMEOUT = 10
DISCOVERY_TTL = 3600
JWKS_TTL = 3600
KID_REFETCH_INTERVAL = 60


def _default_fetcher(url: str, ssl_verify: bool) -> Dict[str, Any]:
    response = requests.get(
        url,
        timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
        verify=ssl_verify,
        allow_redirects=False,
    )
    response.raise_for_status()
    return response.json()


class JwksCache:
    """Fetch and cache discovery + JWKS for one configured issuer only."""

    def __init__(
            self,
            issuer_url: str,
            ssl_verify: bool = True,
            fetcher: Optional[Fetcher] = None,
            clock: Optional[Callable[[], float]] = None,
    ):
        self.issuer_url = issuer_url.rstrip('/')
        self.ssl_verify = ssl_verify
        self._fetcher = fetcher or _default_fetcher
        self._clock = clock or time.time
        self._discovery: Optional[Dict[str, Any]] = None
        self._discovery_fetched_at = 0.0
        self._jwks: Optional[Dict[str, Any]] = None
        self._jwks_fetched_at = 0.0
        self._last_kid_refetch = 0.0
        self._keys_by_kid: Dict[str, Dict[str, Any]] = {}

    def get_discovery(self) -> Dict[str, Any]:
        now = self._clock()
        if self._discovery is None or now - self._discovery_fetched_at >= DISCOVERY_TTL:
            url = urljoin(self.issuer_url + '/', '.well-known/openid-configuration')
            self._assert_same_host(url)
            self._discovery = self._fetcher(url, self.ssl_verify)
            self._discovery_fetched_at = now
            discovery_issuer = (self._discovery.get('issuer') or '').rstrip('/')
            if discovery_issuer and discovery_issuer != self.issuer_url:
                raise ValueError(
                    f'discovery issuer {discovery_issuer!r} does not match '
                    f'configured issuer {self.issuer_url!r}'
                )
        return self._discovery

    def get_key(self, kid: Optional[str]) -> Dict[str, Any]:
        self._ensure_jwks()
        if kid and kid in self._keys_by_kid:
            return self._keys_by_kid[kid]
        if kid is None and len(self._keys_by_kid) == 1:
            return next(iter(self._keys_by_kid.values()))

        now = self._clock()
        if kid and now - self._last_kid_refetch >= KID_REFETCH_INTERVAL:
            self._last_kid_refetch = now
            self._fetch_jwks(force=True)
            if kid in self._keys_by_kid:
                return self._keys_by_kid[kid]
        raise KeyError(f'unknown kid: {kid!r}')

    def _ensure_jwks(self) -> None:
        now = self._clock()
        if self._jwks is None or now - self._jwks_fetched_at >= JWKS_TTL:
            self._fetch_jwks(force=True)

    def _fetch_jwks(self, force: bool = False) -> None:
        discovery = self.get_discovery()
        jwks_uri = discovery.get('jwks_uri')
        if not jwks_uri:
            raise ValueError('discovery document has no jwks_uri')
        self._assert_same_host(jwks_uri)
        now = self._clock()
        if not force and self._jwks is not None and now - self._jwks_fetched_at < JWKS_TTL:
            return
        self._jwks = self._fetcher(jwks_uri, self.ssl_verify)
        self._jwks_fetched_at = now
        self._keys_by_kid = {}
        for key in self._jwks.get('keys', []):
            if key.get('kty') != 'RSA':
                continue
            use = key.get('use')
            if use is not None and use != 'sig':
                continue
            kid = key.get('kid')
            if kid is None:
                # allow a single key without kid
                if '' not in self._keys_by_kid:
                    self._keys_by_kid[''] = key
                continue
            self._keys_by_kid[kid] = key

    def _assert_same_host(self, url: str) -> None:
        issuer_host = urlparse(self.issuer_url).netloc.lower()
        url_host = urlparse(url).netloc.lower()
        if not issuer_host or url_host != issuer_host:
            raise ValueError(
                f'refusing to fetch {url!r}: host does not match issuer {self.issuer_url!r}'
            )
