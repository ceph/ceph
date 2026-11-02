#!/usr/bin/env python3

import http.client
import json
import logging as log
from common import exec_cmd

"""
Tests that radosgw-admin key create on an existing Swift key changes only what
it is asked to change, and that Swift TempAuth refuses an empty X-Auth-Key.
"""

UID = 'swift-key-tester'
SUBUSER = f'{UID}:swift'


def swift_key():
    out = exec_cmd(f'radosgw-admin user info --uid {UID}')
    keys = [k for k in json.loads(out)['swift_keys'] if k['user'] == SUBUSER]
    assert len(keys) == 1, keys
    return keys[0]


def modify_key(*flags):
    exec_cmd(f'radosgw-admin key create --uid {UID} --subuser {SUBUSER} '
             f'--key-type swift {" ".join(flags)}')


def swift_auth(secret):
    """GET /auth/v1.0 as SUBUSER; returns the X-Auth-Token, or None."""
    for port in (80, 8000):
        conn = http.client.HTTPConnection('localhost', port, timeout=30)
        try:
            conn.request('GET', '/auth/v1.0', headers={
                'X-Auth-User': SUBUSER,
                'X-Auth-Key': secret,
            })
        except ConnectionRefusedError:
            continue
        resp = conn.getresponse()
        resp.read()
        conn.close()
        token = resp.getheader('X-Auth-Token')
        log.debug(f'GET /auth/v1.0 on port {port}: {resp.status}, '
                  f'token {"returned" if token else "absent"}')
        return token if 200 <= resp.status < 300 else None
    raise RuntimeError('no radosgw on localhost:80 or localhost:8000')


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
    assert swift_auth(secret) is not None

    # TESTCASE 'deactivating a swift key keeps its secret and revokes it'
    log.debug('TEST: deactivating a swift key keeps its secret and revokes it\n')
    modify_key('--key-active=false')
    key = swift_key()
    assert key['secret_key'] == secret
    assert key['active'] is False
    assert key['create_date'] == create_date
    assert swift_auth(secret) is None
    assert swift_auth('') is None

    # TESTCASE 'modifying a deactivated swift key without --key-active keeps it inactive'
    log.debug('TEST: modifying a deactivated swift key without --key-active keeps it inactive\n')
    modify_key()
    key = swift_key()
    assert key['secret_key'] == secret
    assert key['active'] is False
    assert key['create_date'] == create_date
    assert swift_auth(secret) is None
    assert swift_auth('') is None

    # TESTCASE 'reactivating a swift key restores its secret only'
    log.debug('TEST: reactivating a swift key restores its secret only\n')
    modify_key('--key-active=true')
    key = swift_key()
    assert key['secret_key'] == secret
    assert key['active'] is True
    assert swift_auth(secret) is not None
    assert swift_auth('') is None

    exec_cmd(f'radosgw-admin user rm --uid {UID}')


if __name__ == '__main__':
    main()
    log.info('Completed swift key modify tests')
