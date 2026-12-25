#!/usr/bin/env python3

import http.client
import json
import logging as log
import ssl
from urllib.parse import urlsplit
import botocore.exceptions
from common import boto_connect, exec_cmd, rgw_endpoints

"""
Tests that a Swift copy checks its source against the Swift account ACL of
the source's owner, not against the one of the destination's owner.
"""

OWNER = 'swift-copy-owner'
OTHER = 'swift-copy-other'
THIRD = 'swift-copy-third'
SRC = f'{OWNER}-src'
DST = f'{OTHER}-dst'
BODY = b'an object of swift-copy-owner\n'

endpoint = None


def connect(url):
    url = urlsplit(url)
    if url.scheme == 'https':
        # like boto_connect(), don't verify the certificate
        return http.client.HTTPSConnection(
            url.hostname, url.port, timeout=30,
            context=ssl._create_unverified_context())
    return http.client.HTTPConnection(url.hostname, url.port, timeout=30)


def request(method, path, headers, body=b''):
    """Sends a request to the first of rgw_endpoints() that accepts a
    connection; returns the status, the headers and the body."""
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
            conn.request(method, path, body=body, headers=headers)
            resp = conn.getresponse()
            data = resp.read()
        finally:
            conn.close()
        log.debug(f'{method} {url}{path}: {resp.status}')
        return resp.status, resp, data


class SwiftUser:
    def __init__(self, uid):
        exec_cmd(f'radosgw-admin user rm --uid {uid} --purge-data',
                 check_retcode=False)
        out = exec_cmd(f'radosgw-admin user create --uid {uid} '
                       f'--display-name "{uid}"')
        keys = json.loads(out)['keys'][0]
        self.access_key, self.secret_key = keys['access_key'], keys['secret_key']
        out = exec_cmd(f'radosgw-admin subuser create --uid {uid} '
                       f'--subuser {uid}:swift --access full '
                       '--key-type swift --gen-secret')
        secret = json.loads(out)['swift_keys'][0]['secret_key']
        status, resp, _ = request('GET', '/auth/v1.0',
                                  {'X-Auth-User': f'{uid}:swift',
                                   'X-Auth-Key': secret})
        assert status == 204
        self.uid = uid
        self.token = resp.getheader('X-Auth-Token')
        self.account = urlsplit(resp.getheader('X-Storage-Url')).path

    def swift(self, method, path, headers=None, body=b''):
        """A Swift request on the user's account; returns the status and
        the body."""
        headers = dict(headers or {}, **{'X-Auth-Token': self.token})
        status, _, data = request(method, self.account + path, headers, body)
        return status, data

    def account_acl(self, acl):
        status, _ = self.swift('POST', '', {
            'X-Account-Access-Control': json.dumps(acl)})
        assert status == 204

    def copy_from(self, src, dst):
        """PUT dst with X-Copy-From: src; returns the status."""
        return self.swift('PUT', dst, {'X-Copy-From': src,
                                       'Content-Length': '0'})[0]

    def copy(self, src, dst):
        """COPY src with Destination: dst; returns the status."""
        return self.swift('COPY', src, {'Destination': dst})[0]

    def amz_copy_source(self, src, dst):
        """PUT dst with X-Amz-Copy-Source: src; returns the status."""
        return self.swift('PUT', dst, {'X-Amz-Copy-Source': src,
                                       'Content-Length': '0'})[0]

    def s3_copy(self, src_key, dst_bucket, dst_key):
        """S3 CopyObject of SRC/src_key; returns the HTTP status."""
        client = boto_connect(self.access_key, self.secret_key).meta.client
        try:
            resp = client.copy_object(Bucket=dst_bucket, Key=dst_key,
                                      CopySource={'Bucket': SRC,
                                                  'Key': src_key})
        except botocore.exceptions.ClientError as e:
            return e.response['ResponseMetadata']['HTTPStatusCode']
        return resp['ResponseMetadata']['HTTPStatusCode']


def main():
    owner, other, third = SwiftUser(OWNER), SwiftUser(OTHER), SwiftUser(THIRD)
    assert owner.swift('PUT', f'/{SRC}')[0] == 201
    assert owner.swift('PUT', f'/{SRC}/obj', body=BODY)[0] == 201
    assert other.swift('PUT', f'/{DST}')[0] == 201
    assert other.swift('GET', f'/{SRC}/obj')[0] == 403

    # TESTCASE 'a swift copy of another user's object needs a grant on the source'
    log.debug('TEST: a swift copy of another user\'s object needs a grant on the source\n')
    assert other.copy_from(f'/{SRC}/obj', f'/{DST}/c1') == 403
    assert other.copy(f'/{SRC}/obj', f'/{DST}/c2') == 403
    assert other.amz_copy_source(f'/{SRC}/obj', f'/{DST}/c3') == 403
    # a missing source is refused like an existing one
    assert other.copy_from(f'/{SRC}/missing', f'/{DST}/c4') == 403
    assert other.swift('GET', f'/{DST}')[0] == 204

    # TESTCASE 'a grant in the source owner's account acl allows the copy'
    log.debug('TEST: a grant in the source owner\'s account acl allows the copy\n')
    owner.account_acl({'read-only': [OTHER]})
    assert other.copy_from(f'/{SRC}/obj', f'/{DST}/c1') == 201
    assert other.copy(f'/{SRC}/obj', f'/{DST}/c2') == 201
    assert other.amz_copy_source(f'/{SRC}/obj', f'/{DST}/c3') == 201
    for name in ('c1', 'c2', 'c3'):
        assert other.swift('GET', f'/{DST}/{name}') == (200, BODY)
    assert other.copy_from(f'/{SRC}/missing', f'/{DST}/c4') == 404
    owner.account_acl({})

    # TESTCASE 'a grant in the destination owner's account acl does not allow the copy'
    log.debug('TEST: a grant in the destination owner\'s account acl does not allow the copy\n')
    other.account_acl({'read-write': [THIRD]})
    assert third.swift('PUT', f'/{DST}/t0', body=b't0\n')[0] == 201
    assert third.copy_from(f'/{SRC}/obj', f'/{DST}/t1') == 403
    assert third.copy(f'/{SRC}/obj', f'/{DST}/t2') == 403
    assert third.amz_copy_source(f'/{SRC}/obj', f'/{DST}/t3') == 403
    other.account_acl({})

    # TESTCASE 'the owner copies its own object'
    log.debug('TEST: the owner copies its own object\n')
    assert owner.copy_from(f'/{SRC}/obj', f'/{SRC}/o1') == 201
    assert owner.copy(f'/{SRC}/obj', f'/{SRC}/o2') == 201
    for name in ('o1', 'o2'):
        assert owner.swift('GET', f'/{SRC}/{name}') == (200, BODY)

    # TESTCASE 's3 copyobject checks the source as before'
    log.debug('TEST: s3 copyobject checks the source as before\n')
    assert owner.s3_copy('obj', SRC, 'o3') == 200
    assert other.s3_copy('obj', DST, 's3') == 403

    for uid in (OWNER, OTHER, THIRD):
        exec_cmd(f'radosgw-admin user rm --uid {uid} --purge-data')


if __name__ == '__main__':
    main()
    log.info('Completed swift copy source tests')
