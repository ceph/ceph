# -*- coding: utf-8 -*-
"""Standard-library RS256/384/512 JWT verification for OIDC ID tokens."""

import base64
import hashlib
import hmac
import json
import logging
import time
from typing import Any, Dict, Optional, Sequence, Tuple, Union

from .jwks import JwksCache

logger = logging.getLogger(__name__)

SUPPORTED_ALGS = frozenset({'RS256', 'RS384', 'RS512'})
_RS_ALGS = {
    'RS256': (hashlib.sha256, bytes.fromhex('3031300d060960864801650304020105000420')),
    'RS384': (hashlib.sha384, bytes.fromhex('3041300d060960864801650304020205000430')),
    'RS512': (hashlib.sha512, bytes.fromhex('3051300d060960864801650304020305000440')),
}
MIN_MODULUS_BYTES = 256  # 2048-bit
CLOCK_SKEW = 60


class TokenError(Exception):
    """Raised when an OIDC token fails verification."""

    def __init__(self, reason: str, message: str = ''):
        super().__init__(message or reason)
        self.reason = reason


def _b64url_decode(data: str) -> bytes:
    padding = '=' * (-len(data) % 4)
    return base64.urlsafe_b64decode(data + padding)


def _b64url_json(data: str) -> Dict[str, Any]:
    return json.loads(_b64url_decode(data))


def decode_unverified(token: str) -> Tuple[Dict[str, Any], Dict[str, Any], bytes, str, str]:
    """Split and decode a compact JWS without verifying the signature."""
    parts = token.split('.')
    if len(parts) == 5:
        raise TokenError('jwe', 'JWE tokens are not supported')
    if len(parts) != 3:
        raise TokenError('malformed', 'token must have three segments')
    header_b64, payload_b64, signature_b64 = parts
    try:
        header = _b64url_json(header_b64)
        payload = _b64url_json(payload_b64)
        signature = _b64url_decode(signature_b64)
    except (ValueError, json.JSONDecodeError) as exc:
        raise TokenError('malformed', str(exc)) from exc
    return header, payload, signature, header_b64, payload_b64


def _jwk_rsa_params(jwk: Dict[str, Any]) -> Tuple[int, int]:
    try:
        n = int.from_bytes(_b64url_decode(jwk['n']), 'big')
        e = int.from_bytes(_b64url_decode(jwk['e']), 'big')
    except (KeyError, ValueError) as exc:
        raise TokenError('bad_key', 'invalid RSA JWK') from exc
    return n, e


def verify_rs(alg: str, n: int, e: int, signing_input: bytes, signature: bytes) -> bool:
    """PKCS#1 v1.5 RSA signature verification (constant-time compare of EM)."""
    if alg not in _RS_ALGS:
        return False
    hash_fn, digest_info = _RS_ALGS[alg]
    k = (n.bit_length() + 7) // 8
    if k < MIN_MODULUS_BYTES or len(signature) != k or e < 3 or e % 2 == 0:
        return False
    s = int.from_bytes(signature, 'big')
    if s >= n:
        return False
    em = pow(s, e, n).to_bytes(k, 'big')
    t = digest_info + hash_fn(signing_input).digest()
    expected = b'\x00\x01' + b'\xff' * (k - len(t) - 3) + b'\x00' + t
    return hmac.compare_digest(em, expected)


def _aud_contains(aud: Union[str, Sequence[str], None], client_id: str) -> bool:
    if aud is None:
        return False
    if isinstance(aud, str):
        return aud == client_id
    return client_id in aud


def _check_time_claims(payload: Dict[str, Any], now: float) -> None:
    exp = payload.get('exp')
    if exp is None:
        raise TokenError('missing_exp', 'exp claim is required')
    if float(exp) <= now - CLOCK_SKEW:
        raise TokenError('expired', 'token has expired')
    nbf = payload.get('nbf')
    if nbf is not None and float(nbf) > now + CLOCK_SKEW:
        raise TokenError('nbf', 'token not yet valid')
    iat = payload.get('iat')
    if iat is not None and float(iat) > now + CLOCK_SKEW:
        raise TokenError('iat', 'token issued in the future')


def verify_id_token(
        token: str,
        issuer_url: str,
        client_id: str,
        jwks_cache: JwksCache,
        now: Optional[float] = None,
        expected_nonce: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Verify an OIDC ID token: RS signature via JWKS, iss, aud/azp, time claims.
    """
    if now is None:
        now = time.time()
    header, payload, signature, header_b64, payload_b64 = decode_unverified(token)

    alg = header.get('alg')
    if alg not in SUPPORTED_ALGS:
        raise TokenError(
            'unsupported_alg',
            f'algorithm {alg!r} is not supported; configure RS256 on the IdP'
        )

    kid = header.get('kid')
    try:
        jwk = jwks_cache.get_key(kid if kid is not None else None)
    except KeyError as exc:
        raise TokenError('unknown_kid', str(exc)) from exc

    n, e = _jwk_rsa_params(jwk)
    signing_input = f'{header_b64}.{payload_b64}'.encode('ascii')
    if not verify_rs(alg, n, e, signing_input, signature):
        raise TokenError('bad_signature', 'signature verification failed')

    configured_issuer = issuer_url.rstrip('/')
    token_iss = (payload.get('iss') or '').rstrip('/')
    if token_iss != configured_issuer:
        raise TokenError('bad_iss', 'iss does not match configured issuer')

    discovery = jwks_cache.get_discovery()
    discovery_issuer = (discovery.get('issuer') or '').rstrip('/')
    if discovery_issuer and token_iss != discovery_issuer:
        raise TokenError('bad_iss', 'iss does not match discovery issuer')

    aud = payload.get('aud')
    if not _aud_contains(aud, client_id):
        raise TokenError('bad_aud', 'aud does not contain client_id')
    if isinstance(aud, (list, tuple)) and len(aud) > 1:
        if payload.get('azp') != client_id:
            raise TokenError('bad_azp', 'azp must equal client_id for multi-aud tokens')

    _check_time_claims(payload, now)

    if expected_nonce is not None and payload.get('nonce') != expected_nonce:
        raise TokenError('bad_nonce', 'nonce mismatch')

    return payload


def verify_bound_access_token(
        token: str,
        id_claims: Dict[str, Any],
        issuer_url: str,
        jwks_cache: JwksCache,
        now: Optional[float] = None,
) -> Optional[Dict[str, Any]]:
    """
    Optionally verify an access token used only as an extra claim source.
    Returns None (not an error) if the token is opaque or fails checks.
    """
    if not token or token.count('.') != 2:
        return None
    try:
        if now is None:
            now = time.time()
        header, payload, signature, header_b64, payload_b64 = decode_unverified(token)
        alg = header.get('alg')
        if alg not in SUPPORTED_ALGS:
            return None
        kid = header.get('kid')
        jwk = jwks_cache.get_key(kid if kid is not None else None)
        n, e = _jwk_rsa_params(jwk)
        signing_input = f'{header_b64}.{payload_b64}'.encode('ascii')
        if not verify_rs(alg, n, e, signing_input, signature):
            return None
        configured_issuer = issuer_url.rstrip('/')
        token_iss = (payload.get('iss') or '').rstrip('/')
        if token_iss != configured_issuer:
            return None
        _check_time_claims(payload, now)
        if payload.get('sub') != id_claims.get('sub'):
            return None
        return payload
    except (TokenError, KeyError, ValueError, TypeError):
        return None
