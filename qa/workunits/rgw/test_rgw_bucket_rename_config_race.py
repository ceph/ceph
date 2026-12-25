#!/usr/bin/env python3

import errno
import json
import logging as log
import subprocess
import botocore
from botocore.config import Config
from common import exec_cmd, create_user, boto_connect

"""
Renames a bucket with radosgw-admin bucket link --bucket-new-name while its
owner writes bucket policies through the old name. A policy write answered 200
must not be lost: after every attempt the bucket, under whichever name
survived, must carry the last policy the owner was told was stored.
"""

USER = 'rename-config-tester'
ACCESS_KEY = 'RENAMECONFIGRACE0001'
SECRET_KEY = 'renameconfigracesecret000000000000000001'
ATTEMPTS = 50


def policy(bucket, n):
    return json.dumps({
        'Version': '2012-10-17',
        'Statement': [{
            'Sid': f'write{n}',
            'Effect': 'Deny',
            'Principal': {'AWS': ['*']},
            'Action': 's3:GetObject',
            'Resource': f'arn:aws:s3:::{bucket}/*',
        }],
    })


def stored_sid(client, bucket):
    """The Sid of the bucket's stored policy, or None when it has none."""
    try:
        doc = json.loads(client.get_bucket_policy(Bucket=bucket)['Policy'])
    except botocore.exceptions.ClientError as e:
        if e.response['Error']['Code'] == 'NoSuchBucketPolicy':
            return None
        raise
    return doc['Statement'][0]['Sid']


def bucket_exists(name):
    _, ret = exec_cmd(f'radosgw-admin bucket stats --bucket {name}',
                      check_retcode=False)
    return ret == 0


def rename_while_writing(client, src, dst):
    """Rename src to dst while writing policies through src. Returns the
    rename's exit status and the Sid of the last policy answered 200."""
    rename = subprocess.Popen(
        ['radosgw-admin', 'bucket', 'link', '--bucket', src,
         '--bucket-new-name', dst, '--uid', USER],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    acked = None
    n = 0
    while rename.poll() is None:
        n += 1
        try:
            client.put_bucket_policy(Bucket=src, Policy=policy(src, n))
            acked = f'write{n}'
        except botocore.exceptions.ClientError as e:
            log.debug(f'policy write {n}: {e.response["Error"]["Code"]}')
    return rename.wait(), acked


def main():
    create_user(USER, 'Bucket Rename Config Race Testing', ACCESS_KEY, SECRET_KEY)
    client = boto_connect(ACCESS_KEY, SECRET_KEY, Config(retries={
        'total_max_attempts': 1,
    })).meta.client

    refused = 0
    for i in range(ATTEMPTS):
        src = f'rename-config-src-{i}'
        dst = f'rename-config-dst-{i}'
        client.create_bucket(Bucket=src)

        # TESTCASE 'a rename does not drop a policy write answered 200'
        status, acked = rename_while_writing(client, src, dst)
        if status == 0:
            survivor = dst
            assert not bucket_exists(src)
        else:
            assert status == errno.ECANCELED, status
            refused += 1
            survivor = src
            assert not bucket_exists(dst)
        assert stored_sid(client, survivor) == acked, (survivor, acked)

        client.delete_bucket(Bucket=survivor)

    log.info(f'{refused} of {ATTEMPTS} renames raced a policy write and were refused')
    exec_cmd(f'radosgw-admin user rm --uid {USER}')


if __name__ == '__main__':
    main()
    log.info('Completed bucket rename config race tests')
