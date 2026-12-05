#!/usr/bin/env python3

import errno
import json
import logging as log
import os
import tempfile
import time

import botocore
from botocore.config import Config
from common import exec_cmd, create_user, boto_connect

"""
Tests the operator-managed platform bucket policy
(radosgw-admin bucket platform-policy get|set|rm).
"""

OWNER = 'platform-policy-owner'
OWNER_ACCESS_KEY = 'PLATFORMPOLICYOWNER1'
OWNER_SECRET_KEY = 'pLaTfOrMpOlIcYoWnErSeCrEtKeY0000000001'
OTHER = 'platform-policy-other'
OTHER_ACCESS_KEY = 'PLATFORMPOLICYOTHER1'
OTHER_SECRET_KEY = 'pLaTfOrMpOlIcYoThErSeCrEtKeY0000000001'
BUCKET_NAME = 'platform-policy-bucket'

PLATFORM_SID = 'PlatformGuardrail'

PLATFORM_POLICY = {
    'Version': '2012-10-17',
    'Statement': [{
        'Sid': PLATFORM_SID,
        'Effect': 'Deny',
        'Principal': '*',
        'Action': 's3:PutBucketRequestPayment',
        'Resource': f'arn:aws:s3:::{BUCKET_NAME}',
    }, {
        'Sid': PLATFORM_SID + 'Objects',
        'Effect': 'Deny',
        'Principal': '*',
        'Action': 's3:DeleteObject',
        'Resource': f'arn:aws:s3:::{BUCKET_NAME}/*',
    }],
}

USER_POLICY = {
    'Version': '2012-10-17',
    'Statement': [{
        'Sid': 'UserGrant',
        'Effect': 'Allow',
        'Principal': {'AWS': [f'arn:aws:iam:::user/{OWNER}',
                              f'arn:aws:iam:::user/{OTHER}']},
        'Action': ['s3:PutBucketRequestPayment', 's3:GetObject',
                   's3:PutObject', 's3:DeleteObject'],
        'Resource': [f'arn:aws:s3:::{BUCKET_NAME}',
                     f'arn:aws:s3:::{BUCKET_NAME}/*'],
    }],
}

ALLOW_POLICY = {
    'Version': '2012-10-17',
    'Statement': [{
        'Effect': 'Allow',
        'Principal': '*',
        'Action': 's3:GetObject',
        'Resource': f'arn:aws:s3:::{BUCKET_NAME}/*',
    }],
}


def admin(args, check_retcode=True):
    return exec_cmd(f'radosgw-admin bucket platform-policy {args} '
                    f'--bucket {BUCKET_NAME}', check_retcode=check_retcode)


def set_platform_policy(policy, check_retcode=True):
    with tempfile.NamedTemporaryFile('w', suffix='.json', delete=False) as f:
        json.dump(policy, f)
        path = f.name
    try:
        return admin(f'set --infile {path}', check_retcode=check_retcode)
    finally:
        os.unlink(path)


def error_code(fn):
    try:
        fn()
    except botocore.exceptions.ClientError as e:
        return e.response['Error']['Code']
    return None


def wait_for(expected, fn, timeout=10):
    """Retry until fn() returns the expected error code (None == success),
    to absorb bucket-info cache propagation from radosgw-admin to rgw."""
    deadline = time.time() + timeout
    while True:
        got = error_code(fn)
        if got == expected or time.time() >= deadline:
            assert got == expected, f'expected {expected!r}, got {got!r}'
            return
        time.sleep(0.5)


def request_payment(client):
    return lambda: client.put_bucket_request_payment(
        Bucket=BUCKET_NAME,
        RequestPaymentConfiguration={'Payer': 'BucketOwner'})


def cleanup(conn):
    exec_cmd(f'radosgw-admin bucket platform-policy rm --bucket {BUCKET_NAME}',
             check_retcode=False)
    try:
        bucket = conn.Bucket(BUCKET_NAME)
        bucket.objects.all().delete()
        bucket.delete()
    except botocore.exceptions.ClientError as e:
        if e.response['Error']['Code'] != 'NoSuchBucket':
            raise


def main():
    create_user(OWNER, 'Platform Policy Owner', OWNER_ACCESS_KEY,
                OWNER_SECRET_KEY)
    create_user(OTHER, 'Platform Policy Other', OTHER_ACCESS_KEY,
                OTHER_SECRET_KEY)
    config = Config(retries={'total_max_attempts': 1})
    owner = boto_connect(OWNER_ACCESS_KEY, OWNER_SECRET_KEY, config)
    other = boto_connect(OTHER_ACCESS_KEY, OTHER_SECRET_KEY, config)
    owner_client = owner.meta.client
    other_client = other.meta.client

    cleanup(owner)
    owner.create_bucket(Bucket=BUCKET_NAME)
    owner_client.put_bucket_policy(Bucket=BUCKET_NAME,
                                   Policy=json.dumps(USER_POLICY))
    owner_client.put_object(Bucket=BUCKET_NAME, Key='obj1', Body=b'data')

    # TESTCASE 'get without a platform policy returns ENOENT'
    log.debug('TEST: get without a platform policy returns ENOENT\n')
    _, ret = admin('get', check_retcode=False)
    assert ret == errno.ENOENT, ret

    # TESTCASE 'set rejects a policy with an Allow statement'
    log.debug('TEST: set rejects a policy with an Allow statement\n')
    _, ret = set_platform_policy(ALLOW_POLICY, check_retcode=False)
    assert ret == errno.EINVAL, ret
    _, ret = admin('get', check_retcode=False)
    assert ret == errno.ENOENT, ret

    # TESTCASE 'platform Deny overrides the user policy Allow'
    log.debug('TEST: platform Deny overrides the user policy Allow\n')
    wait_for(None, request_payment(owner_client))
    set_platform_policy(PLATFORM_POLICY)
    stored = json.loads(admin('get'))
    assert stored == PLATFORM_POLICY, stored
    wait_for('AccessDenied', request_payment(owner_client))

    # TESTCASE 'object-level Deny blocks only the denied action'
    log.debug('TEST: object-level Deny blocks only the denied action\n')
    owner_client.put_object(Bucket=BUCKET_NAME, Key='obj2', Body=b'data')
    assert error_code(lambda: owner_client.delete_object(
        Bucket=BUCKET_NAME, Key='obj2')) == 'AccessDenied'

    # TESTCASE 'other user granted by the user policy is still denied'
    log.debug('TEST: other user granted by the user policy is still denied\n')
    other_client.get_object(Bucket=BUCKET_NAME, Key='obj1')
    assert error_code(lambda: other_client.delete_object(
        Bucket=BUCKET_NAME, Key='obj1')) == 'AccessDenied'
    assert error_code(request_payment(other_client)) == 'AccessDenied'

    # TESTCASE 'GetBucketPolicy returns only the user policy'
    log.debug('TEST: GetBucketPolicy returns only the user policy\n')
    got = owner_client.get_bucket_policy(Bucket=BUCKET_NAME)['Policy']
    assert PLATFORM_SID not in got, got
    assert json.loads(got) == USER_POLICY

    # TESTCASE 'user policy changes preserve the platform policy'
    log.debug('TEST: user policy changes preserve the platform policy\n')
    owner_client.delete_bucket_policy(Bucket=BUCKET_NAME)
    assert error_code(lambda: owner_client.get_bucket_policy(
        Bucket=BUCKET_NAME)) == 'NoSuchBucketPolicy'
    assert json.loads(admin('get')) == PLATFORM_POLICY
    wait_for('AccessDenied', request_payment(owner_client))
    owner_client.put_bucket_policy(Bucket=BUCKET_NAME,
                                   Policy=json.dumps(USER_POLICY))
    assert json.loads(admin('get')) == PLATFORM_POLICY
    wait_for('AccessDenied', request_payment(owner_client))

    # TESTCASE 'rm restores the original behavior'
    log.debug('TEST: rm restores the original behavior\n')
    admin('rm')
    _, ret = admin('get', check_retcode=False)
    assert ret == errno.ENOENT, ret
    _, ret = admin('rm', check_retcode=False)
    assert ret == errno.ENOENT, ret
    wait_for(None, request_payment(owner_client))
    owner_client.delete_object(Bucket=BUCKET_NAME, Key='obj2')
    other_client.delete_object(Bucket=BUCKET_NAME, Key='obj1')

    cleanup(owner)


if __name__ == '__main__':
    main()
    log.info('Completed platform bucket policy tests')
