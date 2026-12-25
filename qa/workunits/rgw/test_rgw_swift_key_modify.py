#!/usr/bin/env python3

import hashlib
import hmac
import http.client
import json
import logging as log
import ssl
import struct
import tempfile
import time
from urllib.parse import urlsplit
from common import exec_cmd, rgw_endpoints

"""
Tests that radosgw-admin key create on an existing Swift key changes only what
it is asked to change, and that Swift TempAuth refuses a key whose stored secret
is empty.
"""

UID = 'swift-key-tester'
SUBUSER = f'{UID}:swift'

endpoint = None


def swift_key():
    out = exec_cmd(f'radosgw-admin user info --uid {UID}')
    keys = [k for k in json.loads(out)['swift_keys'] if k['user'] == SUBUSER]
    assert len(keys) == 1, keys
    return keys[0]


def modify_key(*flags):
    exec_cmd(f'radosgw-admin key create --uid {UID} --subuser {SUBUSER} '
             f'--key-type swift {" ".join(flags)}')


def empty_secret():
    """Stores SUBUSER's Swift key with an empty secret, as key create on an
    existing Swift key could leave it before this was fixed."""
    info = json.loads(exec_cmd(f'radosgw-admin metadata get user:{UID}'))
    for k in info['data']['swift_keys']:
        if k['user'] == SUBUSER:
            k['secret_key'] = ''
    with tempfile.NamedTemporaryFile('w', suffix='.json') as f:
        json.dump(info, f)
        f.flush()
        exec_cmd(f'radosgw-admin metadata put user:{UID} --infile {f.name}')


def connect(url):
    url = urlsplit(url)
    if url.scheme == 'https':
        # like boto_connect(), don't verify the certificate
        return http.client.HTTPSConnection(
            url.hostname, url.port, timeout=30,
            context=ssl._create_unverified_context())
    return http.client.HTTPConnection(url.hostname, url.port, timeout=30)


def get(path, headers):
    """GET path from the first of rgw_endpoints() that accepts a connection;
    returns the response, its body read."""
    global endpoint
    urls = [endpoint] if endpoint else rgw_endpoints()
    for idx, url in enumerate(urls):
        conn = connect(url)
        try:
            conn.connect()
        except OSError as e:
            log.debug(f'{url}: {e}')
            if idx == len(urls) - 1:
                raise
            continue
        endpoint = url
        try:
            conn.request('GET', path, headers=headers)
            resp = conn.getresponse()
            resp.read()
        finally:
            conn.close()
        log.debug(f'GET {url}{path}: {resp.status}')
        return resp


def swift_auth(secret):
    """GET /auth/v1.0 as SUBUSER; returns the response."""
    return get('/auth/v1.0', {'X-Auth-User': SUBUSER, 'X-Auth-Key': secret})


def list_account(path, auth_token):
    """Lists the account's containers with auth_token; returns the status."""
    return get(path, {'X-Auth-Token': auth_token}).status


def token(secret):
    """A token for SUBUSER, signed with secret as radosgw signs one."""
    payload = (struct.pack('<I', len(SUBUSER)) + SUBUSER.encode() +
               struct.pack('<Q', 1) +                            # nonce
               struct.pack('<II', int(time.time()) + 600, 0))    # expiration
    # radosgw folds the secret into a 20-byte HMAC key, which is all zero
    # bytes for an empty secret
    key = bytearray(20)
    for i, c in enumerate(secret.encode()):
        key[i % len(key)] |= c
    mac = hmac.new(bytes(key), payload, hashlib.sha1).digest()
    return 'AUTH_rgwtk' + (payload + mac).hex()


def main():
    exec_cmd(f'radosgw-admin user rm --uid {UID}', check_retcode=False)
    exec_cmd(f'radosgw-admin user create --uid {UID} --display-name "Swift Key Tester"')
    exec_cmd(f'radosgw-admin subuser create --uid {UID} --subuser {SUBUSER} '
             '--access full --key-type swift --gen-secret')
    key = swift_key()
    secret = key['secret_key']
    create_date = key['create_date']
    assert secret
    assert key['active'] is True
    resp = swift_auth(secret)
    assert resp.status == 204
    account = urlsplit(resp.getheader('X-Storage-Url')).path
    assert list_account(account, resp.getheader('X-Auth-Token')) == 204
    assert swift_auth('').status == 401

    # TESTCASE 'deactivating a swift key keeps its secret and revokes it'
    log.debug('TEST: deactivating a swift key keeps its secret and revokes it\n')
    modify_key('--key-active=false')
    key = swift_key()
    assert key['secret_key'] == secret
    assert key['active'] is False
    assert key['create_date'] == create_date
    assert swift_auth(secret).status == 403
    assert swift_auth('').status == 403

    # TESTCASE 'modifying a deactivated swift key without --key-active keeps it inactive'
    log.debug('TEST: modifying a deactivated swift key without --key-active keeps it inactive\n')
    modify_key()
    key = swift_key()
    assert key['secret_key'] == secret
    assert key['active'] is False
    assert key['create_date'] == create_date
    assert swift_auth(secret).status == 403
    assert swift_auth('').status == 403

    # TESTCASE 'reactivating a swift key makes its secret work again'
    log.debug('TEST: reactivating a swift key makes its secret work again\n')
    modify_key('--key-active=true')
    key = swift_key()
    assert key['secret_key'] == secret
    assert key['active'] is True
    assert key['create_date'] == create_date
    assert swift_auth(secret).status == 204
    assert swift_auth('').status == 401

    # TESTCASE 'a swift key stored with an empty secret refuses an empty secret'
    log.debug('TEST: a swift key stored with an empty secret refuses an empty secret\n')
    assert list_account(account, token(secret)) == 204
    empty_secret()
    key = swift_key()
    assert key['secret_key'] == ''
    assert key['active'] is True
    assert swift_auth('').status == 401
    assert swift_auth(secret).status == 401
    assert list_account(account, token('')) == 401

    exec_cmd(f'radosgw-admin user rm --uid {UID}')


if __name__ == '__main__':
    main()
    log.info('Completed swift key modify tests')
