#!/usr/bin/env python3

import base64
import hashlib
import json
import logging as log
import os
from botocore.config import Config
from botocore.exceptions import ClientError
from common import exec_cmd, create_user, boto_connect

"""
Tests that UploadParts refused with BadDigest don't lower the bucket usage
that the quota check reads: each refused part's head is written and removed
again, but it was never counted.
"""

USER = 'failed-part-quota-tester'
DISPLAY_NAME = 'Failed Part Quota Testing'
ACCESS_KEY = 'FAILEDPARTQUOTAKEY01'
SECRET_KEY = 'failedpartquotasecretkey0000000000000001'
BUCKET = 'failed-part-quota'

MIB = 1024 * 1024
QUOTA = 15 * MIB
STORED = 10 * MIB
# a part's head holds up to one stripe (rgw_obj_stripe_size, 4 MiB by default)
PART_SIZE = 4 * MIB


def expect_error(code, call, **kwargs):
    try:
        call(**kwargs)
    except ClientError as e:
        actual = e.response['Error']['Code']
        assert actual == code, f'expected {code}, got {actual}'
        return
    raise AssertionError(f'expected {code}, but the request succeeded')


def cleanup(s3client):
    try:
        uploads = s3client.list_multipart_uploads(Bucket=BUCKET)
        for upload in uploads.get('Uploads', []):
            s3client.abort_multipart_upload(Bucket=BUCKET, Key=upload['Key'],
                                            UploadId=upload['UploadId'])
        for obj in s3client.list_objects_v2(Bucket=BUCKET).get('Contents', []):
            s3client.delete_object(Bucket=BUCKET, Key=obj['Key'])
        s3client.delete_bucket(Bucket=BUCKET)
    except ClientError as e:
        if e.response['Error']['Code'] != 'NoSuchBucket':
            raise


def main():
    create_user(USER, DISPLAY_NAME, ACCESS_KEY, SECRET_KEY)
    connection = boto_connect(ACCESS_KEY, SECRET_KEY, Config(retries={
        'total_max_attempts': 1,
    }))
    s3client = connection.meta.client

    cleanup(s3client)
    exec_cmd(f'radosgw-admin quota set --quota-scope=bucket --uid={USER} --max-size={QUOTA}')
    exec_cmd(f'radosgw-admin quota enable --quota-scope=bucket --uid={USER}')
    try:
        s3client.create_bucket(Bucket=BUCKET)
        # random bodies, so that compression can't shrink what is stored
        s3client.put_object(Bucket=BUCKET, Key='stored', Body=os.urandom(STORED))

        # TESTCASE 'refused parts leave the cached bucket usage alone'
        log.debug('TEST: refused parts leave the cached bucket usage alone\n')
        upload_id = s3client.create_multipart_upload(Bucket=BUCKET, Key='mp')['UploadId']
        wrong_md5 = base64.b64encode(hashlib.md5(b'not the body').digest()).decode()
        for part_num in (1, 2, 3):
            expect_error('BadDigest', s3client.upload_part,
                         Bucket=BUCKET, Key='mp', UploadId=upload_id,
                         PartNumber=part_num, Body=os.urandom(PART_SIZE),
                         ContentMD5=wrong_md5)

        # 10 MiB stored + 10 MiB is over the 15 MiB quota, unless the heads of
        # the refused parts were subtracted from the cached usage
        expect_error('QuotaExceeded', s3client.put_object,
                     Bucket=BUCKET, Key='extra', Body=os.urandom(STORED))

        stats = json.loads(exec_cmd(f'radosgw-admin bucket stats --bucket {BUCKET}'))
        usage = stats['usage']
        stored = usage.get('rgw.main', {}).get('num_objects', 0)
        assert stored == 1, f'expected rgw.main.num_objects=1, got {stored}'
        parts = usage.get('rgw.multipart', {}).get('num_objects', 0)
        assert parts == 0, f'expected rgw.multipart.num_objects=0, got {parts}'
    finally:
        cleanup(s3client)
        exec_cmd(f'radosgw-admin quota disable --quota-scope=bucket --uid={USER}')


if __name__ == '__main__':
    main()
    log.info('Completed failed part quota tests')
