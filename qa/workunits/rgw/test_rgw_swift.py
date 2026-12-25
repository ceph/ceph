#!/usr/bin/env python3
"""RGW-specific Swift API tests that tempest doesn't cover.

Runs against $RGW_HTTP_ENDPOINT_URL or, in teuthology, the endpoint in
$TESTDIR/url_file. With a vstart cluster, from its build directory:

  export PATH=$PWD/bin:$PATH RGW_HTTP_ENDPOINT_URL=http://localhost:8000
  ../qa/workunits/rgw/test_rgw_swift.py [-k PATTERN]

Requests without an X-Auth-Token header are anonymous.
"""
import base64
import hmac
import os
import subprocess
import time
import unittest
import uuid
from urllib.parse import urlsplit

# The system's requests, not a venv's: it trusts the CA teuthology installs.
import requests

# url_file has the hostname that teuthology's TLS certificate is issued for.
RGW = (os.environ.get('RGW_HTTP_ENDPOINT_URL')
       or open(f'{os.environ["TESTDIR"]}/url_file').read())
USER = 'test:tester'
KEY = 'testing'
TEMP_URL_KEY = 'tempurl-key'


def setUpModule():
    # vstart.sh's Swift user; this fails harmlessly where it exists.
    subprocess.run(['radosgw-admin', 'user', 'create', '--subuser', USER,
                    '--display-name', 'Tester-Subuser', '--key-type', 'swift',
                    '--secret', KEY, '--access', 'full'],
                   stdout=subprocess.DEVNULL)


def login():
    """Log in with TempAuth; return the storage URL and token."""
    r = requests.get(f'{RGW}/auth/v1.0',
                     headers={'X-Auth-User': USER, 'X-Auth-Key': KEY})
    r.raise_for_status()
    return r.headers['X-Storage-Url'], r.headers['X-Auth-Token']


def new_container():
    """Create a container with a unique name; return its URL and a token."""
    url, token = login()
    container = f'{url}/test-{uuid.uuid4().hex[:8]}'
    requests.put(container, headers={'X-Auth-Token': token}).raise_for_status()
    return container, token


def set_temp_url_key(container, token):
    """Set the account's TempURL key."""
    requests.post(container.rsplit('/', 1)[0], headers={
        'X-Auth-Token': token, 'X-Account-Meta-Temp-URL-Key': TEMP_URL_KEY,
    }).raise_for_status()


def named_sig(digest, msg, key=TEMP_URL_KEY):
    """An HMAC signature as <digest>:<url-safe base64>."""
    mac = hmac.new(key.encode(), msg.encode(), digest).digest()
    return f'{digest}:{base64.urlsafe_b64encode(mac).decode()}'


def hex_sig(digest, msg, key=TEMP_URL_KEY):
    """An HMAC signature as bare hex."""
    return hmac.new(key.encode(), msg.encode(), digest).hexdigest()


class SwiftTest(unittest.TestCase):

    def test_tempauth(self):
        url, token = login()
        r = requests.head(url, headers={'X-Auth-Token': token})
        self.assertEqual(r.status_code, 204)

    def test_tempauth_wrong_key(self):
        r = requests.get(f'{RGW}/auth/v1.0',
                         headers={'X-Auth-User': USER, 'X-Auth-Key': 'wrong'})
        self.assertEqual(r.status_code, 401)

    def test_cors_preflight(self):
        container, token = new_container()
        origin = 'http://example.com'

        r = requests.post(container, headers={
            'X-Auth-Token': token,
            'X-Container-Meta-Access-Control-Allow-Origin': origin})
        self.assertEqual(r.status_code, 204)

        r = requests.options(f'{container}/obj', headers={
            'Origin': origin, 'Access-Control-Request-Method': 'GET'})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.headers['Access-Control-Allow-Origin'], origin)

        r = requests.options(f'{container}/obj', headers={
            'Origin': 'http://other.example',
            'Access-Control-Request-Method': 'GET'})
        self.assertEqual(r.status_code, 403)  # Swift: 401

    def test_public_read(self):
        container, token = new_container()

        r = requests.put(f'{container}/public.txt', data=b'public',
                         headers={'X-Auth-Token': token})
        self.assertEqual(r.status_code, 201)

        r = requests.get(f'{container}/public.txt')
        self.assertEqual(r.status_code, 401)

        r = requests.post(container, headers={
            'X-Auth-Token': token, 'X-Container-Read': '.r:*'})
        self.assertEqual(r.status_code, 204)

        r = requests.get(f'{container}/public.txt')
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.content, b'public')

    def test_tempurl_signature(self):
        container, token = new_container()
        set_temp_url_key(container, token)

        r = requests.put(f'{container}/obj', data=b'obj',
                         headers={'X-Auth-Token': token})
        self.assertEqual(r.status_code, 201)

        expires = int(time.time()) + 600
        msg = f'GET\n{expires}\n{urlsplit(container).path}/obj'
        for digest in ('sha1', 'sha256', 'sha512'):
            for make_sig in (named_sig, hex_sig):
                with self.subTest(digest=digest, form=make_sig.__name__):
                    r = requests.get(f'{container}/obj', params={
                        'temp_url_sig': make_sig(digest, msg),
                        'temp_url_expires': expires})
                    self.assertEqual(r.status_code, 200)
                    self.assertEqual(r.content, b'obj')

                    r = requests.get(f'{container}/obj', params={
                        'temp_url_sig': make_sig(digest, msg, 'wrong'),
                        'temp_url_expires': expires})
                    self.assertEqual(r.status_code, 403)  # Swift: 401

        # no such digest
        r = requests.get(f'{container}/obj', params={
            'temp_url_sig': 'sha42:abc', 'temp_url_expires': expires})
        self.assertEqual(r.status_code, 403)  # Swift: 401

        # no digest with this hex length
        r = requests.get(f'{container}/obj', params={
            'temp_url_sig': 'abc', 'temp_url_expires': expires})
        self.assertEqual(r.status_code, 403)  # Swift: 401


if __name__ == '__main__':
    unittest.main()
