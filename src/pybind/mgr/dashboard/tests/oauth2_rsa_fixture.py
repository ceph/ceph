# -*- coding: utf-8 -*-
"""Static 2048-bit RSA keypair and JWT helpers for OAuth2 unit tests (stdlib only)."""

import base64
import hashlib
import json
import time
from typing import Any, Dict, Optional

# Generated once with a deterministic Miller-Rabin search (seed=42).
TEST_RSA_N = int(
    "173337003685777909437567210317710918332859862195703181522915458481790905334255"
    "777609554718414155385814626353748768325420864399512947037066432059030225580911"
    "613092932114470134992426314881168723919546737481146000710356484291939003060659"
    "586727402341548808697106438927546310600911200450976724273923267500679710610748"
    "855122204829140210815388101849292353951047385098814417105633241442042733083587"
    "545141848151247170827649922353094315399466631596326548302583473276857219059505"
    "464492227071983483605924720232174791474092716328576242243461719633214837205584"
    "41808152699224349816639425257603075972285389044199382039491200712164579"
)
TEST_RSA_E = 65537
TEST_RSA_D = int(
    "129953161406488118197436979290330778970150242902843891556631034942769951976644"
    "084670764019325893933604160264661061429440297105538385030123778518827396794063"
    "066629661512006585786927606624827869464012838540040398536744976108154645107076"
    "126985736097924213292088862326106785862416206462887992591588657176532293223959"
    "784560532905118251663574191121542174275752247289438125799442535412279836034967"
    "749424016560252266227142847181504272537721527345349316823086224461554970449562"
    "434436757274339220501615845905995324844677664694277175736785011033785897697747"
    "74829443057679223427747445236338980643374635772759847155270682565230705"
)

TEST_ISSUER = 'https://idp.example.test/realms/ceph'
TEST_CLIENT_ID = 'ceph-dashboard'
TEST_KID = 'test-key-1'


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode('ascii').rstrip('=')


def b64url_uint(value: int) -> str:
    length = (value.bit_length() + 7) // 8
    return _b64url(value.to_bytes(length, 'big'))


def jwk_dict(n: int = TEST_RSA_N, e: int = TEST_RSA_E, kid: str = TEST_KID) -> Dict[str, Any]:
    return {
        'kty': 'RSA',
        'use': 'sig',
        'alg': 'RS256',
        'kid': kid,
        'n': b64url_uint(n),
        'e': b64url_uint(e),
    }


def discovery_doc(issuer: str = TEST_ISSUER) -> Dict[str, Any]:
    return {
        'issuer': issuer,
        'jwks_uri': f'{issuer}/protocol/openid-connect/certs',
        'authorization_endpoint': f'{issuer}/protocol/openid-connect/auth',
        'token_endpoint': f'{issuer}/protocol/openid-connect/token',
        'end_session_endpoint': f'{issuer}/protocol/openid-connect/logout',
    }


def jwks_doc(keys=None) -> Dict[str, Any]:
    return {'keys': keys if keys is not None else [jwk_dict()]}


def _pkcs1_v15_sign(alg: str, signing_input: bytes, n: int, d: int) -> bytes:
    digests = {
        'RS256': (hashlib.sha256, bytes.fromhex('3031300d060960864801650304020105000420')),
        'RS384': (hashlib.sha384, bytes.fromhex('3041300d060960864801650304020205000430')),
        'RS512': (hashlib.sha512, bytes.fromhex('3051300d060960864801650304020305000440')),
    }
    hash_fn, digest_info = digests[alg]
    t = digest_info + hash_fn(signing_input).digest()
    k = (n.bit_length() + 7) // 8
    em = b'\x00\x01' + b'\xff' * (k - len(t) - 3) + b'\x00' + t
    s = pow(int.from_bytes(em, 'big'), d, n)
    return s.to_bytes(k, 'big')


def make_jwt(
        claims: Dict[str, Any],
        alg: str = 'RS256',
        kid: str = TEST_KID,
        n: int = TEST_RSA_N,
        d: int = TEST_RSA_D,
        header_extra: Optional[Dict[str, Any]] = None,
) -> str:
    header = {'alg': alg, 'typ': 'JWT', 'kid': kid}
    if header_extra:
        header.update(header_extra)
    header_b64 = _b64url(json.dumps(header, separators=(',', ':')).encode('utf-8'))
    payload_b64 = _b64url(json.dumps(claims, separators=(',', ':')).encode('utf-8'))
    signing_input = f'{header_b64}.{payload_b64}'.encode('ascii')
    if alg == 'none':
        return f'{header_b64}.{payload_b64}.'
    if alg.startswith('HS'):
        # deliberately wrong for confusion tests — HMAC with public modulus bytes
        import hmac
        sig = hmac.new(n.to_bytes((n.bit_length() + 7) // 8, 'big'),
                       signing_input, hashlib.sha256).digest()
        return f'{header_b64}.{payload_b64}.{_b64url(sig)}'
    sig = _pkcs1_v15_sign(alg, signing_input, n, d)
    return f'{header_b64}.{payload_b64}.{_b64url(sig)}'


def id_token_claims(
        sub: str = 'user-sub-1',
        roles=None,
        now: Optional[float] = None,
        **extra,
) -> Dict[str, Any]:
    if now is None:
        now = time.time()
    claims = {
        'iss': TEST_ISSUER,
        'sub': sub,
        'aud': TEST_CLIENT_ID,
        'exp': int(now) + 300,
        'iat': int(now),
        'name': 'Foo Bar',
        'preferred_username': 'Foo',
        'email': 'foobar@example.test',
    }
    if roles is not None:
        claims['roles'] = roles
    claims.update(extra)
    return claims


def make_id_token(**kwargs) -> str:
    claims = id_token_claims(**kwargs)
    return make_jwt(claims)
