#!/usr/bin/env python3

import logging as log
import json
import subprocess
from common import exec_cmd, create_user, boto_connect, put_objects

"""
Tests that admin operations which walk a user's bucket list leave alone a
stale entry: one that names a bucket the user no longer owns.

A stale entry is left by a bucket removal that stops between deleting the
entry point and unlinking the owner, and by a bucket link that races the old
owner's CreateBucket. Here both shapes are set up directly: the owner's list
entry is saved with rados and written back after the bucket was linked to
another user, or after its entry point was removed and another user created
a bucket of the same name.
"""

OWNER = 'stale-entry-owner'
OWNER_DISPLAY_NAME = 'StaleEntryOwner'
OWNER_ACCESS_KEY = 'STALEENTRYOWNER00001'
OWNER_SECRET_KEY = 'staleentryownersecret0000000000000000001'
OTHER = 'stale-entry-other'
OTHER_DISPLAY_NAME = 'StaleEntryOther'
OTHER_ACCESS_KEY = 'STALEENTRYOTHER00001'
OTHER_SECRET_KEY = 'staleentryothersecret0000000000000000001'
RENAME_OWNER = 'stale-entry-rename-owner'
RENAME_OWNER_DISPLAY_NAME = 'StaleEntryRenameOwner'
RENAME_OWNER_ACCESS_KEY = 'STALEENTRYRENAME0001'
RENAME_OWNER_SECRET_KEY = 'staleentryrenamesecret000000000000000001'
RENAMED = 'stale-entry-renamed'
ACCOUNT_NAME = 'stale-entry-account'

OWN_BUCKET = 'stale-entry-own'
LINKED_BUCKET = 'stale-entry-linked'
RECREATED_BUCKET = 'stale-entry-recreated'


def rgwadmin(args):
    return exec_cmd(f'radosgw-admin {args}')


def bucket_stats(bucket):
    return json.loads(rgwadmin(f'bucket stats --bucket {bucket}'))


def listed(uid):
    return json.loads(rgwadmin(f'bucket list --uid {uid}'))


def user_uid_pool():
    zone = json.loads(rgwadmin('zone get'))
    pool, _, ns = zone['user_uid_pool'].partition(':')
    return pool, ns


def get_entry(pool, ns, uid, bucket):
    return exec_cmd(f'rados -p {pool} -N {ns} getomapval {uid}.buckets {bucket} -')


def set_entry(pool, ns, uid, bucket, value):
    cmd = ['rados', '-p', pool, '-N', ns, 'setomapval', f'{uid}.buckets', bucket]
    log.info(cmd)
    subprocess.run(cmd, input=value, check=True)


def make_linked_entry(pool, ns, owner, owner_conn, other, bucket):
    """the owner's bucket, linked to the other user, still in the owner's
    list"""
    owner_conn.create_bucket(Bucket=bucket)
    entry = get_entry(pool, ns, owner, bucket)
    rgwadmin(f'bucket link --bucket {bucket} --uid {other}')
    set_entry(pool, ns, owner, bucket, entry)


def make_recreated_entry(pool, ns, owner, owner_conn, other_conn, bucket):
    """the owner's bucket lost its entry point but kept its instance, and the
    other user created a bucket of the same name; the owner's list still
    names it"""
    owner_conn.create_bucket(Bucket=bucket)
    entry = get_entry(pool, ns, owner, bucket)
    old_id = bucket_stats(bucket)['id']
    rgwadmin(f'metadata rm bucket:{bucket}')
    other_conn.create_bucket(Bucket=bucket)
    set_entry(pool, ns, owner, bucket, entry)
    assert bucket_stats(bucket)['id'] != old_id
    return old_id


def assert_other_keeps(other_conn, buckets):
    for bucket, bucket_id in buckets.items():
        stats = bucket_stats(bucket)
        assert stats['owner'] == OTHER, stats['owner']
        assert stats['id'] == bucket_id, (stats['id'], bucket_id)
        assert stats['suspended'] is False
        assert [o.key for o in other_conn.Bucket(bucket).objects.all()] == ['obj']


def main():
    create_user(OWNER, OWNER_DISPLAY_NAME, OWNER_ACCESS_KEY, OWNER_SECRET_KEY)
    create_user(OTHER, OTHER_DISPLAY_NAME, OTHER_ACCESS_KEY, OTHER_SECRET_KEY)
    owner_conn = boto_connect(OWNER_ACCESS_KEY, OWNER_SECRET_KEY)
    other_conn = boto_connect(OTHER_ACCESS_KEY, OTHER_SECRET_KEY)
    pool, ns = user_uid_pool()

    owner_conn.create_bucket(Bucket=OWN_BUCKET)
    make_linked_entry(pool, ns, OWNER, owner_conn, OTHER, LINKED_BUCKET)
    recreated_id = make_recreated_entry(pool, ns, OWNER, owner_conn,
                                        other_conn, RECREATED_BUCKET)
    for bucket in (LINKED_BUCKET, RECREATED_BUCKET):
        put_objects(other_conn.Bucket(bucket), ['obj'])
    assert set(listed(OWNER)) == {OWN_BUCKET, LINKED_BUCKET, RECREATED_BUCKET}
    other_buckets = {b: bucket_stats(b)['id']
                     for b in (LINKED_BUCKET, RECREATED_BUCKET)}

    # TESTCASE 'user suspend suspends only the buckets the user owns'
    log.debug('TEST: user suspend suspends only the buckets the user owns\n')
    rgwadmin(f'user suspend --uid {OWNER}')
    assert bucket_stats(OWN_BUCKET)['suspended'] is True
    assert_other_keeps(other_conn, other_buckets)
    rgwadmin(f'user enable --uid {OWNER}')
    assert bucket_stats(OWN_BUCKET)['suspended'] is False

    # TESTCASE 'moving a user into an account adopts only the buckets it owns'
    log.debug('TEST: moving a user into an account adopts only its buckets\n')
    account_id = json.loads(rgwadmin(
        f'account create --account-name {ACCOUNT_NAME}'))['id']
    rgwadmin(f'user modify --uid {OWNER} --account-id {account_id}')
    assert bucket_stats(OWN_BUCKET)['owner'] == account_id
    assert_other_keeps(other_conn, other_buckets)

    # TESTCASE 'user rm --purge-data removes only the buckets the user owns'
    log.debug('TEST: user rm --purge-data removes only the buckets it owns\n')
    rgwadmin(f'user rm --uid {OWNER} --purge-data')
    assert_other_keeps(other_conn, other_buckets)
    rgwadmin(f'account rm --account-id {account_id} --purge-data')

    # TESTCASE 'user rename moves only the buckets the user owns'
    log.debug('TEST: user rename moves only the buckets the user owns\n')
    create_user(RENAME_OWNER, RENAME_OWNER_DISPLAY_NAME, RENAME_OWNER_ACCESS_KEY,
                RENAME_OWNER_SECRET_KEY)
    rename_conn = boto_connect(RENAME_OWNER_ACCESS_KEY, RENAME_OWNER_SECRET_KEY)
    rename_conn.create_bucket(Bucket=OWN_BUCKET)
    rename_linked = LINKED_BUCKET + '-2'
    make_linked_entry(pool, ns, RENAME_OWNER, rename_conn, OTHER, rename_linked)
    put_objects(other_conn.Bucket(rename_linked), ['obj'])
    other_buckets = {rename_linked: bucket_stats(rename_linked)['id']}
    rgwadmin(f'user rename --uid {RENAME_OWNER} --new-uid {RENAMED}')
    assert bucket_stats(OWN_BUCKET)['owner'] == RENAMED
    assert_other_keeps(other_conn, other_buckets)

    # cleanup
    rgwadmin(f'user rm --uid {RENAMED} --purge-data')
    for bucket in (LINKED_BUCKET, RECREATED_BUCKET, LINKED_BUCKET + '-2'):
        rgwadmin(f'bucket rm --bucket {bucket} --purge-objects')
    rgwadmin(f'user rm --uid {OTHER} --purge-data')
    # no entry point names the owner's first RECREATED_BUCKET any more, so
    # bucket rm cannot reach it: purge its index, then remove the instance
    # object, which metadata rm keeps
    rgwadmin(f'bi purge --bucket {RECREATED_BUCKET} '
             f'--bucket-id {recreated_id}')
    zone = json.loads(rgwadmin('zone get'))
    root_pool, _, root_ns = zone['domain_root'].partition(':')
    exec_cmd(f'rados -p {root_pool} -N {root_ns} rm '
             f'.bucket.meta.{RECREATED_BUCKET}:{recreated_id}')
    # the bucket lists that hold the entries set_entry() wrote outlive their
    # users: user rm keeps an account user's, user rename the old uid's
    for uid in (OWNER, RENAME_OWNER):
        exec_cmd(f'rados -p {pool} -N {ns} rm {uid}.buckets',
                 check_retcode=False)


if __name__ == '__main__':
    main()
    log.info('Completed stale bucket list entry tests')
