#!/usr/bin/env python3

import errno
import json
import logging as log
import subprocess
import botocore
from botocore.config import Config
from common import exec_cmd, create_user, boto_connect

"""
Renames a bucket to another owner with radosgw-admin bucket link
--bucket-new-name while its owner writes bucket policies through the old name.
A policy write that lands while the rename runs makes the rename's removal of
the old bucket instance fail, and the rename must then roll back. After every
attempt exactly one of the two names must exist, owned and listed by the owner
that goes with it: never both, which would give two owners one bucket's data.
"""

OLD_OWNER = 'rename-rollback-old'
NEW_OWNER = 'rename-rollback-new'
ACCESS_KEY = 'RENAMEROLLBACK000001'
SECRET_KEY = 'renamerollbacksecret0000000000000000001x'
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


def bucket_owner(name):
    """The owner of the bucket the name resolves to, or None."""
    out, ret = exec_cmd(f'radosgw-admin bucket stats --bucket {name}',
                        check_retcode=False)
    if ret != 0:
        return None
    return json.loads(out)['owner']


def listed_buckets(uid):
    return json.loads(exec_cmd(f'radosgw-admin bucket list --uid {uid}'))


def rename_while_writing(client, src, dst):
    """Rename src to dst for NEW_OWNER while writing policies through src."""
    rename = subprocess.Popen(
        ['radosgw-admin', 'bucket', 'link', '--bucket', src,
         '--bucket-new-name', dst, '--uid', NEW_OWNER],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    n = 0
    while rename.poll() is None:
        n += 1
        try:
            client.put_bucket_policy(Bucket=src, Policy=policy(src, n))
        except botocore.exceptions.ClientError as e:
            log.debug(f'policy write {n}: {e.response["Error"]["Code"]}')
    return rename.wait()


def main():
    create_user(OLD_OWNER, 'Rename Rollback Old Owner', ACCESS_KEY, SECRET_KEY)
    exec_cmd(f'radosgw-admin user create --uid {NEW_OWNER} '
             '--display-name "Rename Rollback New Owner"', check_retcode=False)
    client = boto_connect(ACCESS_KEY, SECRET_KEY, Config(retries={
        'total_max_attempts': 1,
    })).meta.client

    rolled_back = 0
    for i in range(ATTEMPTS):
        src = f'rename-rollback-src-{i}'
        dst = f'rename-rollback-dst-{i}'
        client.create_bucket(Bucket=src)

        # TESTCASE 'a raced cross-owner rename leaves one name and one owner'
        status = rename_while_writing(client, src, dst)
        if status == 0:
            survivor = dst
            assert bucket_owner(dst) == NEW_OWNER
            assert bucket_owner(src) is None
            assert dst in listed_buckets(NEW_OWNER)
            assert src not in listed_buckets(OLD_OWNER)
        else:
            assert status == errno.ECANCELED, status
            rolled_back += 1
            survivor = src
            assert bucket_owner(src) == OLD_OWNER
            assert bucket_owner(dst) is None
            assert src in listed_buckets(OLD_OWNER)
            assert dst not in listed_buckets(NEW_OWNER)

        exec_cmd(f'radosgw-admin bucket rm --bucket {survivor}')

    log.info(f'{rolled_back} of {ATTEMPTS} renames lost the race and rolled back')
    exec_cmd(f'radosgw-admin user rm --uid {NEW_OWNER}')
    exec_cmd(f'radosgw-admin user rm --uid {OLD_OWNER}')


if __name__ == '__main__':
    main()
    log.info('Completed bucket rename rollback tests')
