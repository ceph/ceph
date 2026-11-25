#!/usr/bin/env python3
"""Check Swift 401 responses include WWW-Authenticate (RFC 9110)."""

import subprocess
import time

import requests

POLL_INTERVAL = 0.1
POLL_TIMEOUT = 30
REQUEST_TIMEOUT = 10
USER_ID = 'wwwauth'
SWIFT_USER = USER_ID + ':swift'
SWIFT_SECRET = 'testing'
CONTAINER = 'wwwauth-qa-cors'


def run_command(*args, check=True):
    return subprocess.run(args, check=check, text=True, capture_output=True)


def discover_swift_base():
    """Match qa/workunits/rgw/common.py boto_connect() port order."""
    for port, ssl in (('80', False), ('8000', False), ('443', True)):
        proto = 'https' if ssl else 'http'
        base = f'{proto}://localhost:{port}'
        try:
            requests.get(
                base + '/swift/v1', timeout=REQUEST_TIMEOUT, verify=False
            )
        except requests.exceptions.RequestException:
            continue
        print('connected to', base)
        return base
    raise AssertionError(
        'could not connect to rgw on localhost:80, :8000, or :443'
    )


def assert_401_challenges(resp, expected_challenges):
    assert resp.status_code == 401, f'expected 401, got {resp.status_code}'
    auth = resp.headers.get('WWW-Authenticate')
    assert auth, 'missing WWW-Authenticate on 401'
    for challenge in expected_challenges:
        assert challenge in auth, f'expected {challenge!r} in {auth!r}'


def wait_for_config_change(host, path, headers, expected_substring):
    deadline = time.monotonic() + POLL_TIMEOUT
    while time.monotonic() < deadline:
        r = requests.get(
            host + path,
            headers=headers,
            timeout=REQUEST_TIMEOUT,
            verify=False,
        )
        auth = r.headers.get('WWW-Authenticate', '')
        if expected_substring in auth:
            return r
        time.sleep(POLL_INTERVAL)
    raise AssertionError(
        f'timed out waiting for challenge containing {expected_substring!r}'
    )


def setup_swift_user():
    run_command(
        'radosgw-admin',
        'user',
        'create',
        '--uid=' + USER_ID,
        '--display-name=' + USER_ID,
        '--subuser=' + SWIFT_USER,
        '--key-type=swift',
        '--access=full',
        '--secret=' + SWIFT_SECRET,
    )


def cleanup_swift_user(storage=None, token=None):
    if storage and token:
        requests.delete(
            storage + '/' + CONTAINER,
            headers={'X-Auth-Token': token},
            timeout=REQUEST_TIMEOUT,
            verify=False,
        )
    run_command(
        'radosgw-admin',
        'user',
        'rm',
        '--uid=' + USER_ID,
        '--purge-data',
        check=False,
    )


def swift_token_and_base(host):
    r = requests.get(
        host + '/auth/1.0',
        headers={'X-Auth-User': SWIFT_USER, 'X-Auth-Key': SWIFT_SECRET},
        timeout=REQUEST_TIMEOUT,
        verify=False,
    )
    token = r.headers.get('X-Auth-Token')
    storage = r.headers.get('X-Storage-Url', host + '/swift/v1')
    assert token, 'failed to get swift auth token'
    return token, storage.rstrip('/')


def setup_cors_container(storage, token, container, origin):
    requests.put(
        storage + '/' + container,
        headers={'X-Auth-Token': token},
        timeout=REQUEST_TIMEOUT,
        verify=False,
    ).raise_for_status()
    requests.post(
        storage + '/' + container,
        headers={
            'X-Auth-Token': token,
            'X-Container-Meta-Access-Control-Allow-Origin': origin,
            'X-Container-Meta-Access-Control-Allow-Methods': 'GET',
        },
        timeout=REQUEST_TIMEOUT,
        verify=False,
    ).raise_for_status()


BAD_TOKEN_CASES_DEFAULT = [
    ('/swift/v1', 'Swift realm="unknown"'),
    ('/swift/v1/AUTH_nobody', 'Swift realm="unknown"'),
]

BAD_TOKEN_CASES_ACCOUNT_IN_URL = [
    ('/swift/v1/AUTH_nobody', 'Swift realm="AUTH_nobody"'),
    ('/swift/v1/KEY_tester', 'Swift realm="KEY_tester"'),
    (
        '/swift/v1/AUTH_a%0d%0aX-Injected:%20y',
        'Swift realm="AUTH_a%0D%0AX-Injected%3A%20y"',
    ),
]


def main():
    host = discover_swift_base()
    headers_bad = {'X-Auth-Token': 'bogus'}

    for path, expected in BAD_TOKEN_CASES_DEFAULT:
        r = requests.get(
            host + path,
            headers=headers_bad,
            timeout=REQUEST_TIMEOUT,
            verify=False,
        )
        assert_401_challenges(r, [expected])

    run_command('ceph', 'config', 'set', 'client', 'rgw_swift_account_in_url', 'true')
    try:
        wait_for_config_change(
            host,
            '/swift/v1/AUTH_nobody',
            headers_bad,
            'AUTH_nobody',
        )
        for path, expected in BAD_TOKEN_CASES_ACCOUNT_IN_URL:
            r = requests.get(
                host + path,
                headers=headers_bad,
                timeout=REQUEST_TIMEOUT,
                verify=False,
            )
            assert_401_challenges(r, [expected])
            assert 'X-Injected' not in r.headers, (
                'CRLF realm must not inject response headers'
            )
    finally:
        run_command('ceph', 'config', 'rm', 'client', 'rgw_swift_account_in_url')
        wait_for_config_change(
            host,
            '/swift/v1/AUTH_nobody',
            headers_bad,
            'unknown',
        )

    storage = token = None
    cleanup_swift_user()
    try:
        setup_swift_user()
        r = requests.get(
            host + '/auth/1.0',
            headers={'X-Auth-User': SWIFT_USER, 'X-Auth-Key': 'wrong'},
            timeout=REQUEST_TIMEOUT,
            verify=False,
        )
        assert_401_challenges(r, ['Swift realm="unknown"'])

        token, storage = swift_token_and_base(host)
        origin = 'https://repro-example.test'
        setup_cors_container(storage, token, CONTAINER, origin)

        r = requests.get(
            storage + '/' + CONTAINER + '/missing',
            headers={'Origin': origin},
            timeout=REQUEST_TIMEOUT,
            verify=False,
        )
        assert_401_challenges(r, ['Swift realm="unknown"'])
        acao = r.headers.get('Access-Control-Allow-Origin')
        assert acao == origin, f'expected ACAO {origin!r}, got {acao!r}'

        boundary = '----73209boundary'
        body = (
            f'--{boundary}\r\n'
            'Content-Disposition: form-data; name="signature"\r\n\r\n'
            'not-a-valid-signature\r\n'
            f'--{boundary}\r\n'
            'Content-Disposition: form-data; name="expires"\r\n\r\n'
            '9999999999\r\n'
            f'--{boundary}\r\n'
            'Content-Disposition: form-data; name="max_file_size"\r\n\r\n'
            '1024\r\n'
            f'--{boundary}\r\n'
            'Content-Disposition: form-data; name="max_file_count"\r\n\r\n'
            '1\r\n'
            f'--{boundary}\r\n'
            'Content-Disposition: form-data; name="file"; filename="x.txt"\r\n'
            'Content-Type: text/plain\r\n\r\n'
            'hello\r\n'
            f'--{boundary}--\r\n'
        )
        r = requests.post(
            storage + '/' + CONTAINER + '/formpost-bad.txt',
            headers={'Content-Type': 'multipart/form-data; boundary=' + boundary},
            data=body.encode(),
            timeout=REQUEST_TIMEOUT,
            verify=False,
        )
        assert_401_challenges(r, ['Swift realm="unknown"'])
    finally:
        cleanup_swift_user(storage, token)

    print('OK')


if __name__ == '__main__':
    main()