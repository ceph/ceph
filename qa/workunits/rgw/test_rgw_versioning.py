#!/usr/bin/env python3

import errno
import logging as log
import json
import os
import subprocess
import uuid
import botocore
import time
import threading
from common import exec_cmd, create_user, boto_connect
from botocore.config import Config

"""
Tests behavior of bucket versioning.
"""
# The test cases in this file have been annotated for inventory.
# To extract the inventory (in csv format) use the command:
#
#   grep '^ *# TESTCASE' | sed 's/^ *# TESTCASE //'
#
#

""" Constants """
USER = 'versioning-tester'
DISPLAY_NAME = 'Versioning Testing'
ACCESS_KEY = 'LTA662PVVDTDWX6M2AB0'
SECRET_KEY = 'pvtchqajgzqx5581t6qbddbkj0bgf3a69qdkjcea'
BUCKET_NAME = 'versioning-bucket'
DATA_POOL = 'default.rgw.buckets.data'
CEPH_CFG_PROPAGATION_WAIT = 5  # seconds for 'ceph config set/rm' to reach radosgw
FLAG_CURRENT = 0x2  # rgw_bucket_dir_entry::FLAG_CURRENT
FLAG_DELETE_MARKER = 0x4  # rgw_bucket_dir_entry::FLAG_DELETE_MARKER

def head_objects(key):
    """ the key's head object in the data pool, if any (not its version instances) """
    out = exec_cmd(f'rados -p {DATA_POOL} ls')
    return [o for o in out.decode().split() if o.endswith(f'_{key}') and '__:' not in o]

def create_versioned_bucket(connection, prefix):
    name = f'{prefix}-{uuid.uuid4().hex[:8]}'
    connection.create_bucket(Bucket=name)
    connection.BucketVersioning(name).enable()
    return name

def delete_versioned_bucket(connection, name):
    bucket = connection.Bucket(name)
    bucket.object_versions.all().delete()
    bucket.delete()

def put_version(client, bucket_name, key, body):
    return client.put_object(Bucket=bucket_name, Key=key, Body=body)['VersionId']

def latest_versions(client, bucket_name, key):
    """ the version ids of the key that are listed as latest """
    resp = client.list_object_versions(Bucket=bucket_name, Prefix=key)
    entries = resp.get('Versions', []) + resp.get('DeleteMarkers', [])
    return [v['VersionId'] for v in entries if v['Key'] == key and v['IsLatest']]

def version_count(client, bucket_name, key):
    """ the number of versions and delete markers of the key """
    resp = client.list_object_versions(Bucket=bucket_name, Prefix=key)
    entries = resp.get('Versions', []) + resp.get('DeleteMarkers', [])
    return len([v for v in entries if v['Key'] == key])

def version_tag(bucket_name, key, version_id='null'):
    """ the write tag of a version of the key, which a rewrite changes """
    out = exec_cmd(f'radosgw-admin object stat --bucket {bucket_name} '
                   f'--object {key} --object-version {version_id}')
    # other attrs are dumped as raw bytes, which may not be utf-8
    return json.loads(out.decode('utf-8', errors='replace'), strict=False)['tag']

def storage_class_pool(storage_class):
    """ the data pool of a storage class of the default placement """
    zone = json.loads(exec_cmd('radosgw-admin zone get'))
    for p in zone.get('placement_pools', []):
        if p['key'] == 'default-placement':
            classes = p.get('val', {}).get('storage_classes', {})
            return classes.get(storage_class, {}).get('data_pool')
    return None

def version_placement(bucket_name, key, version_id='null'):
    """ the storage class attr, the tail placement rule and the tail prefix of
    a version of the key """
    out = exec_cmd(f'radosgw-admin object stat --bucket {bucket_name} '
                   f'--object {key} --object-version {version_id}')
    stat = json.loads(out.decode('utf-8', errors='replace'), strict=False)
    manifest = stat['manifest']
    return (stat['attrs'].get('user.rgw.storage_class'),
            manifest['tail_placement']['placement_rule'], manifest['prefix'])

def pool_has_prefix(pool, prefix):
    """ whether the pool has a rados object with the tail prefix """
    return any(prefix in o for o in exec_cmd(f'rados -p {pool} ls').decode().split())

def bucket_rewrite(bucket_name):
    """ runs bucket rewrite, checks that it rewrote every entry but the delete
    markers, and returns the (name, instance) of each rewritten entry """
    out = exec_cmd(f'radosgw-admin bucket rewrite --bucket {bucket_name} --min-rewrite-size 0')
    rewritten = []
    for o in json.loads(out)['objects']:
        entry = (o['name'], o['instance'])
        if o['flags'] & FLAG_DELETE_MARKER:
            assert o['status'] == 'Skipped', f'bucket rewrite did not skip delete marker {entry}: {out}'
        else:
            assert o['status'] == 'Success', f'bucket rewrite failed to rewrite {entry}: {out}'
            rewritten.append(entry)
    return rewritten

def bi_list(bucket_name, key):
    """ the key's bucket index entries. the index stores a name that starts
    with _ escaped, with another _ in front """
    name = '_' + key if key.startswith('_') else key
    out = exec_cmd(f'radosgw-admin bi list --bucket {bucket_name} --object {name}')
    return json.loads(out.replace(b'\x80', b'0x80'))

def index_entry_types(bucket_name, key):
    """ the types of the key's bucket index entries (plain, instance, olh) """
    return sorted(e['type'] for e in bi_list(bucket_name, key))

def index_entries(bucket_name, key):
    """ the key's bucket index entries as (type, instance, flags, exists,
    delete marker, versioned epoch or olh epoch) """
    entries = []
    for e in bi_list(bucket_name, key):
        d = e['entry']
        if e['type'] == 'olh':
            entries.append(('olh', d['key']['instance'], -1, d['exists'],
                            d['delete_marker'], d['epoch']))
        else:
            entries.append((e['type'], d['instance'], d['flags'], d['exists'],
                            False, d['versioned_epoch']))
    return sorted(entries)

def ignore_instance_current(entries):
    """ index_entries() without the current flag of instance entries. a write
    to a version (a rewrite, or e.g. a tagging) clears it on the version's
    instance entry, but not on its list entry, which the listings read """
    return [(t, i, f & ~FLAG_CURRENT if t == 'instance' else f, *rest)
            for t, i, f, *rest in entries]

def version_entries(bucket_name, key, instance):
    """ the list entry and the instance entry of a version of the key """
    list_entry, instance_entry = None, None
    for e in bi_list(bucket_name, key):
        d = e['entry']
        if e['type'] == 'instance' and d['instance'] == instance:
            instance_entry = d
        elif e['type'] == 'plain' and d['instance'] == instance and '\0v' in e['idx']:
            list_entry = d
    return list_entry, instance_entry

def held_rewrite(args, write, hold=60, wait=60):
    """ runs radosgw-admin with args, holds it after it read the object and
    before its head write, runs write() meanwhile, and returns its (exit
    status, stderr, stdout) """
    path = f'/tmp/versioning-rewrite-{uuid.uuid4().hex[:8]}'
    log_file, err_file, out_file = f'{path}.log', f'{path}.err', f'{path}.out'
    # log to the file only: a full stderr pipe would block radosgw-admin
    cmd = ['radosgw-admin'] + args + [
        '--log-file', log_file, '--log-to-stderr=false',
        '--rgw-inject-delay-sec', str(hold),
        '--rgw-inject-delay-pattern', 'delay_copy_obj_data_complete']
    try:
        with open(err_file, 'wb') as err, open(out_file, 'wb') as out:
            proc = subprocess.Popen(cmd, stdout=out, stderr=err)
        try:
            # the injection point logs the delay when it starts holding the rewrite
            deadline = time.time() + wait
            seen = b''
            while not os.path.exists(log_file):
                assert proc.poll() is None, f'{cmd} exited before it was held'
                assert time.time() < deadline, f'{cmd} was not held'
                time.sleep(0.1)
            with open(log_file, 'rb') as log_in:
                while b'injecting delay' not in seen:
                    assert proc.poll() is None, f'{cmd} exited before it was held'
                    assert time.time() < deadline, f'{cmd} was not held'
                    chunk = log_in.read()
                    if not chunk:
                        time.sleep(0.1)
                    seen = seen[-64:] + chunk
            held = time.time()
            write()
            # the hold started before it was seen, so leave a margin
            assert time.time() - held < hold - 5, f'the write took longer than the hold of {cmd}'
            assert proc.poll() is None, f'{cmd} was not held during the write'
            proc.wait(timeout=hold + wait)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
        with open(err_file, 'rb') as err, open(out_file, 'rb') as out:
            return proc.returncode, err.read(), out.read()
    finally:
        for f in (log_file, err_file, out_file):
            if os.path.exists(f):
                os.remove(f)

def get_version(client, bucket_name, key, version_id=None):
    """ (version id, data) of a GET of the key, or None if it is not found """
    kwargs = {'VersionId': version_id} if version_id else {}
    try:
        resp = client.get_object(Bucket=bucket_name, Key=key, **kwargs)
    except botocore.exceptions.ClientError as e:
        if e.response['Error']['Code'] in ('NoSuchKey', 'NoSuchVersion'):
            return None
        raise
    # a null version that is current is returned without a version id
    return resp.get('VersionId', 'null'), resp['Body'].read()

def main():
    """
    execute versioning tests
    """
    create_user(USER, DISPLAY_NAME, ACCESS_KEY, SECRET_KEY)

    connection = boto_connect(ACCESS_KEY, SECRET_KEY, Config(retries = {
        'total_max_attempts': 1,
    }))

    # pre-test cleanup
    try:
        bucket = connection.Bucket(BUCKET_NAME)
        bucket.objects.all().delete()
        bucket.object_versions.all().delete()
        bucket.delete()
    except botocore.exceptions.ClientError as e:
        if not e.response['Error']['Code'] == 'NoSuchBucket':
            raise

    bucket = connection.create_bucket(Bucket=BUCKET_NAME)
    connection.BucketVersioning(BUCKET_NAME).enable()

    # reproducer for bug from https://tracker.ceph.com/issues/59663
    # TESTCASE 'verify that index entries and OLH objects are cleaned up after redundant deletes'
    log.debug('TEST: verify that index entries and OLH objects are cleaned up after redundant deletes\n')
    key = str(uuid.uuid4())
    resp = bucket.Object(key).delete()
    assert 'DeleteMarker' in resp, 'DeleteMarker key not present in response'
    assert resp['DeleteMarker'], 'DeleteMarker value not True in response'
    assert 'VersionId' in resp, 'VersionId key not present in response'
    version_id_1 = resp['VersionId']
    log.info(f"first delete marker has version id {version_id_1}")

    resp = bucket.Object(key).delete()
    assert 'DeleteMarker' in resp, 'DeleteMarker key not present in response'
    assert resp['DeleteMarker'], 'DeleteMarker value not True in response'
    assert 'VersionId' in resp, 'VersionId key not present in response'
    version_id_2 = resp['VersionId']
    log.info(f"second delete marker has version id {version_id_2}")

    connection.ObjectVersion(bucket.name, key, version_id_2).delete()
    # bucket index should only contain entries for one version of one object
    out = exec_cmd(f'radosgw-admin bi list --bucket {BUCKET_NAME}')
    json_out = json.loads(out.replace(b'\x80', b'0x80'))
    log.info(f"json_out has length of { len(json_out) }")
    idx_list = list(map(lambda v: v['idx'], json_out))
    log.info(f"json_out has idx's of { idx_list }")
    assert len(json_out) == 4, "bucket index did not only contain entries for one version of one object; expecting two plain, one instance, and one OLH entry"

    connection.ObjectVersion(bucket.name, key, version_id_1).delete()
    # bucket index should now be empty
    out = exec_cmd(f'radosgw-admin bi list --bucket {BUCKET_NAME}')
    json_out = json.loads(out.replace(b'\x80', b'0x80'))
    assert len(json_out) == 0, 'bucket index was not empty after all objects were deleted'

    (_out, ret) = exec_cmd(f'rados -p {DATA_POOL} ls | grep {key}', check_retcode=False)
    assert ret != 0, 'olh object was not cleaned up'

    # TESTCASE 'verify that index entries and OLH objects are cleaned up after index linking error'
    log.debug('TEST: verify that index entries and OLH objects are cleaned up after index linking error\n')
    key = str(uuid.uuid4())
    try:
        exec_cmd('ceph config set client rgw_debug_inject_set_olh_err 2')
        time.sleep(1)
        bucket.Object(key).delete()
    finally:
        exec_cmd('ceph config rm client rgw_debug_inject_set_olh_err')
    out = exec_cmd(f'radosgw-admin bi list --bucket {BUCKET_NAME}')
    json_out = json.loads(out.replace(b'\x80', b'0x80'))
    assert len(json_out) == 0, 'bucket index was not empty after op failed'
    (_out, ret) = exec_cmd(f'rados -p {DATA_POOL} ls | grep {key}', check_retcode=False)
    assert ret != 0, 'olh object was not cleaned up'

    # TESTCASE 'verify that original null object version is intact after failed olh upgrade'
    log.debug('TEST: verify that original null object version is intact after failed olh upgrade\n')
    connection.BucketVersioning(BUCKET_NAME).suspend()
    key = str(uuid.uuid4())
    put_resp = bucket.put_object(Key=key, Body=b"data")
    connection.BucketVersioning(BUCKET_NAME).enable()
    try:
        exec_cmd('ceph config set client rgw_debug_inject_set_olh_err 2')
        time.sleep(1)
        # expected to fail due to the above error injection
        bucket.put_object(Key=key, Body=b"new data")
    except Exception as e:
        log.debug(e)
    finally:
        exec_cmd('ceph config rm client rgw_debug_inject_set_olh_err')
    get_resp = bucket.Object(key).get()
    assert put_resp.e_tag == get_resp['ETag'], 'get did not return null version with correct etag'
    # the rollback of the failed olh upgrade must not change the null version's mtime
    head_resp = connection.meta.client.head_object(Bucket=BUCKET_NAME, Key=key, VersionId='null')
    list_resp = connection.meta.client.list_object_versions(Bucket=BUCKET_NAME, Prefix=key)
    null_version = [v for v in list_resp['Versions'] if v['VersionId'] == 'null'][0]
    assert head_resp['LastModified'] == null_version['LastModified'], \
      'null version mtime changed after failed olh upgrade'

    # TESTCASE 'verify that null object version mtime matches its index entry after a failed olh upgrade races with an overwrite'
    log.debug('TEST: verify that null object version mtime matches its index entry after a failed olh upgrade races with an overwrite\n')
    connection.BucketVersioning(BUCKET_NAME).suspend()
    key = str(uuid.uuid4())
    bucket.put_object(Key=key, Body=b"data")  # "null" version
    connection.BucketVersioning(BUCKET_NAME).enable()

    put_errors = []
    def failed_put():
        try:
            bucket.put_object(Key=key, Body=b"versioned data")
        except Exception as e:
            log.debug(e)
            put_errors.append(e)

    try:
        exec_cmd('ceph config set client rgw_debug_inject_set_olh_err 2')
        # hold the rollback longer than the two waits and the overwrite below
        exec_cmd(f'ceph config set client rgw_inject_delay_sec {6 * CEPH_CFG_PROPAGATION_WAIT}')
        exec_cmd('ceph config set client rgw_inject_delay_pattern delay_olh_cancel_modification')
        time.sleep(CEPH_CFG_PROPAGATION_WAIT)

        # trigger rollback by failed put; the put doesn't return until its delayed
        # rollback is done
        t = threading.Thread(target=failed_put)
        t.start()
        time.sleep(CEPH_CFG_PROPAGATION_WAIT)

        # overwrite the null version while the rollback is delayed
        exec_cmd('ceph config rm client rgw_debug_inject_set_olh_err')
        time.sleep(CEPH_CFG_PROPAGATION_WAIT)
        connection.BucketVersioning(BUCKET_NAME).suspend()
        put_resp = connection.meta.client.put_object(Bucket=BUCKET_NAME, Key=key, Body=b"new data")
        assert t.is_alive(), 'rollback was not held during the overwrite'
        t.join()
        assert put_errors, 'versioned put did not fail as expected'
    finally:
        exec_cmd('ceph config rm client rgw_debug_inject_set_olh_err')
        exec_cmd('ceph config rm client rgw_inject_delay_sec')
        exec_cmd('ceph config rm client rgw_inject_delay_pattern')
        time.sleep(CEPH_CFG_PROPAGATION_WAIT)

    # the rollback must not leave its pending olh entry on the head
    xattrs = exec_cmd(f'rados -p {DATA_POOL} listxattr {head_objects(key)[0]}')
    assert b'user.rgw.olh.pending.' not in xattrs, 'pending olh entry left on the head after the rollback'
    # the overwrite's mtime must survive the delayed rollback
    get_resp = bucket.Object(key).get()
    assert put_resp['ETag'] == get_resp['ETag'], 'get did not return the overwritten null version'
    head_resp = connection.meta.client.head_object(Bucket=BUCKET_NAME, Key=key, VersionId='null')
    list_resp = connection.meta.client.list_object_versions(Bucket=BUCKET_NAME, Prefix=key)
    null_version = [v for v in list_resp['Versions'] if v['VersionId'] == 'null'][0]
    assert head_resp['LastModified'] == null_version['LastModified'], \
      'null version mtime changed after failed olh upgrade raced with an overwrite'

    # TESTCASE 'verify that null object version mtime matches its index entry after a stale pending olh entry is removed'
    log.debug('TEST: verify that null object version mtime matches its index entry after a stale pending olh entry is removed\n')
    connection.BucketVersioning(BUCKET_NAME).suspend()
    key = str(uuid.uuid4())
    bucket.put_object(Key=key, Body=b"data")  # "null" version
    connection.BucketVersioning(BUCKET_NAME).enable()
    try:
        # leave the pending olh entry on the head, as if the rollback never ran,
        # and let it time out right away
        exec_cmd('ceph config set client rgw_debug_inject_set_olh_err 2')
        exec_cmd('ceph config set client rgw_debug_inject_olh_cancel_modification_err true')
        exec_cmd('ceph config set client rgw_olh_pending_timeout_sec 1')
        time.sleep(CEPH_CFG_PROPAGATION_WAIT)
        try:
            bucket.put_object(Key=key, Body=b"new data")
        except Exception as e:
            log.debug(e)
        else:
            raise AssertionError('versioned put did not fail as expected')
        # wait past rgw_olh_pending_timeout_sec
        time.sleep(2)
        # reading the key removes the timed out pending entry from the head
        bucket.Object(key).get()
    finally:
        exec_cmd('ceph config rm client rgw_debug_inject_set_olh_err')
        exec_cmd('ceph config rm client rgw_debug_inject_olh_cancel_modification_err')
        exec_cmd('ceph config rm client rgw_olh_pending_timeout_sec')
        time.sleep(CEPH_CFG_PROPAGATION_WAIT)
    # the read must have removed the timed out pending entry
    xattrs = exec_cmd(f'rados -p {DATA_POOL} listxattr {head_objects(key)[0]}')
    assert b'user.rgw.olh.pending.' not in xattrs, 'timed out pending olh entry was not removed'
    # removing the timed out pending entry must not change the null version's mtime
    head_resp = connection.meta.client.head_object(Bucket=BUCKET_NAME, Key=key, VersionId='null')
    list_resp = connection.meta.client.list_object_versions(Bucket=BUCKET_NAME, Prefix=key)
    null_version = [v for v in list_resp['Versions'] if v['VersionId'] == 'null'][0]
    assert head_resp['LastModified'] == null_version['LastModified'], \
      'null version mtime changed after a stale pending olh entry was removed'

    # TESTCASE 'verify that the olh object is cleaned up after deleting the last version with a stale pending olh entry'
    log.debug('TEST: verify that the olh object is cleaned up after deleting the last version with a stale pending olh entry\n')
    connection.BucketVersioning(BUCKET_NAME).suspend()
    key = str(uuid.uuid4())
    bucket.put_object(Key=key, Body=b"data")  # "null" version
    connection.BucketVersioning(BUCKET_NAME).enable()
    try:
        exec_cmd('ceph config set client rgw_debug_inject_set_olh_err 2')
        exec_cmd('ceph config set client rgw_debug_inject_olh_cancel_modification_err true')
        exec_cmd('ceph config set client rgw_olh_pending_timeout_sec 1')
        time.sleep(CEPH_CFG_PROPAGATION_WAIT)
        try:
            bucket.put_object(Key=key, Body=b"new data")
        except Exception as e:
            log.debug(e)
        else:
            raise AssertionError('versioned put did not fail as expected')
        # wait past rgw_olh_pending_timeout_sec
        time.sleep(2)
        # deleting the only linked version clears the olh, removing the timed out pending entry first
        connection.ObjectVersion(bucket.name, key, 'null').delete()
    finally:
        exec_cmd('ceph config rm client rgw_debug_inject_set_olh_err')
        exec_cmd('ceph config rm client rgw_debug_inject_olh_cancel_modification_err')
        exec_cmd('ceph config rm client rgw_olh_pending_timeout_sec')
        time.sleep(CEPH_CFG_PROPAGATION_WAIT)
    assert not head_objects(key), 'olh object was not cleaned up'

    # TESTCASE 'verify that concurrent delete requests do not leave behind olh entries'
    log.debug('TEST: verify that concurrent delete requests do not leave behind olh entries\n')
    bucket.object_versions.all().delete()
    
    key = 'concurrent-delete'
    # create a delete marker
    resp = bucket.Object(key).delete()
    version_id = resp['ResponseMetadata']['HTTPHeaders']['x-amz-version-id']
    try:
        exec_cmd('ceph config set client rgw_debug_inject_latency_bi_unlink 2')
        time.sleep(1)

        def do_delete():
            connection.ObjectVersion(bucket.name, key, version_id).delete()
            
        t2 = threading.Thread(target=do_delete)
        t2.start()
        do_delete()
        t2.join()
    finally:
        exec_cmd('ceph config rm client rgw_debug_inject_latency_bi_unlink')
    out = exec_cmd(f'radosgw-admin bucket check olh --bucket {bucket.name} --dump-keys')
    num_leftover_olh_entries = len(json.loads(out))
    assert num_leftover_olh_entries == 0, \
      'Found leftover olh entries after concurrent deletes'

    # TESTCASE 'verify that bucket radoslist names the olh object of a key starting with an underscore'
    log.debug('TEST: verify that bucket radoslist names the olh object of a key starting with an underscore\n')
    key = '_' + str(uuid.uuid4())
    bucket.put_object(Key=key, Body=b"data")
    out = exec_cmd(f'radosgw-admin bucket radoslist --bucket {BUCKET_NAME}')
    listed = sorted(oid for oid in out.decode().splitlines() if key in oid)
    out = exec_cmd(f'rados -p {DATA_POOL} ls')
    # rados ls prints the locator after the oid
    stored = sorted(line.split('\t')[0] for line in out.decode().splitlines() if key in line)
    assert listed == stored, f'radoslist {listed} does not match rados objects {stored}'

    # TESTCASE 'verify that reads recover after a canceled olh replay'
    log.debug('TEST: verify that reads recover after a canceled olh replay\n')
    key = 'olh-replay-race'
    current_version = bucket.Object(key).put(Body=b'b')['VersionId']
    marker = json.loads(exec_cmd(f'radosgw-admin bucket stats --bucket {BUCKET_NAME}'))['marker']
    olh_oid = f'{marker}_{key}'
    olh_ver = exec_cmd(f'rados -p {DATA_POOL} getxattr {olh_oid} user.rgw.olh.ver').decode()
    try:
        # force the replay's version check to fail
        exec_cmd(f'rados -p {DATA_POOL} setxattr {olh_oid} user.rgw.olh.ver 9223372036854775807')
        connection.ObjectVersion(bucket.name, key, current_version).delete()
        assert 'Errors' not in bucket.delete_objects(Delete={'Objects': [{'Key': key}]})
        new_version = bucket.Object(key).put(Body=b'c')['VersionId']
        bucket.Object(key).get()
        assert False, 'expected 503 while the olh replay is canceled'
    except botocore.exceptions.ClientError as e:
        assert e.operation_name == 'GetObject'
        assert e.response['ResponseMetadata']['HTTPStatusCode'] == 503
    finally:
        exec_cmd(f'rados -p {DATA_POOL} setxattr {olh_oid} user.rgw.olh.ver {olh_ver}')
    assert bucket.Object(key).get()['VersionId'] == new_version

    # TESTCASE 'verify that a delete writes a delete marker after its olh replay removes the head'
    log.debug('TEST: verify that a delete writes a delete marker after its olh replay removes the head\n')
    key = 'olh-replay-remove'
    version = bucket.Object(key).put(Body=b'a')['VersionId']
    olh_oid = f'{marker}_{key}'
    olh_ver = exec_cmd(f'rados -p {DATA_POOL} getxattr {olh_oid} user.rgw.olh.ver').decode()
    try:
        # leave the unlink pending in the olh log
        exec_cmd(f'rados -p {DATA_POOL} setxattr {olh_oid} user.rgw.olh.ver 9223372036854775807')
        connection.ObjectVersion(bucket.name, key, version).delete()
    finally:
        exec_cmd(f'rados -p {DATA_POOL} setxattr {olh_oid} user.rgw.olh.ver {olh_ver}')
    assert bucket.Object(key).delete().get('DeleteMarker'), 'expected a delete marker'

    # TESTCASE 'verify an UNORDERED listing resumes correctly after a null version'
    log.debug('TEST: unordered listing resumes correctly after a null version\n')
    null_bucket_name = BUCKET_NAME + '-null-resume'
    null_bucket = connection.create_bucket(Bucket=null_bucket_name)
    keys = [f'k{i:02d}' for i in range(6)]
    try:
        connection.BucketVersioning(null_bucket_name).enable()
        for k in keys:
            null_bucket.Object(k).put(Body=b'v1')      # a noncurrent version
        connection.BucketVersioning(null_bucket_name).suspend()
        for k in keys:
            null_bucket.Object(k).put(Body=b'null')    # a current null version
        exec_cmd(f'radosgw-admin bucket reshard --bucket {null_bucket_name} --num-shards 1 --yes-i-really-mean-it')
        # 'tell' applies the limit on every OSD before returning, so the
        # listing below always pages within the index shard
        exec_cmd('ceph tell osd.* config set osd_max_omap_entries_per_request 1')
        try:
            listing = json.loads(exec_cmd(f'radosgw-admin bucket list --bucket {null_bucket_name} --allow-unordered'))
        finally:
            exec_cmd('ceph tell osd.* config unset osd_max_omap_entries_per_request')
        entries = [(e['name'], e.get('instance', '')) for e in listing]
        dups = sorted(e for e in set(entries) if entries.count(e) > 1)
        assert not dups, f'entries listed more than once: {dups}'
    finally:
        null_bucket.object_versions.all().delete()
        null_bucket.delete()

    # TESTCASE 'ordered and unordered outer pages resume after a null version'
    outer_name = BUCKET_NAME + '-outer-null-resume'
    outer_bucket = connection.create_bucket(Bucket=outer_name)
    try:
        connection.BucketVersioning(outer_name).enable()
        for key in [f'k{i:02d}' for i in range(99)] + ['z']:
            outer_bucket.Object(key).put(Body=b'old')
        connection.BucketVersioning(outer_name).suspend()
        outer_bucket.Object('z').put(Body=b'null')
        exec_cmd(f'radosgw-admin bucket reshard --bucket {outer_name} '
                 '--num-shards 1 --yes-i-really-mean-it')

        # Both commands use outer pages of 100 entries. The current null
        # version is entry 100, with z's older version still to be listed.
        command = (f'radosgw-admin bucket radoslist --bucket {outer_name} '
                   '--rgw-obj-fs ,')
        def radoslist(skip=None):
            # oid,bucket,key; match on the key so tail oids are skipped too
            lines = [l.split(b',', 2) for l in exec_cmd(command).splitlines()]
            return [oid for oid, _, key in lines
                    if skip is None or key.split(b'[')[0] != skip]
        actual = radoslist()
        resync = (f'radosgw-admin bucket resync encrypted multipart '
                  f'--bucket {outer_name} --yes-i-really-mean-it')
        progress = json.loads(exec_cmd(resync))['progress']
        processed = progress[-1]['total processed']

        # A numbered version immediately before z moves the page boundary
        # off the null version without changing any existing object.
        connection.BucketVersioning(outer_name).enable()
        outer_bucket.Object('padding').put(Body=b'padding')
        expected = radoslist(skip=b'padding')
        control = json.loads(exec_cmd(resync))['progress']
        assert control[-1]['total processed'] == 102
        log.info(f'outer pages: radoslist={len(actual)}, '
                 f'control={len(expected)}, resync={processed}')
        assert sorted(actual) == sorted(expected), \
            'radoslist differs at the null-version page boundary'
        assert processed == 101, f'resync processed {processed} entries, not 101'
    finally:
        outer_bucket.object_versions.all().delete()
        outer_bucket.delete()

    client = connection.meta.client

    # TESTCASE 'verify that object rewrite of a noncurrent version keeps it noncurrent'
    log.debug('TEST: verify that object rewrite of a noncurrent version keeps it noncurrent\n')
    rewrite_bucket = create_versioned_bucket(connection, 'versioning-rewrite')
    try:
        key = 'obj'
        v1 = put_version(client, rewrite_bucket, key, b'v1 data')
        v2 = put_version(client, rewrite_bucket, key, b'v2 data')
        v1_tag = version_tag(rewrite_bucket, key, v1)
        exec_cmd(f'radosgw-admin object rewrite --bucket {rewrite_bucket} --object {key} --object-version {v1}')
        assert version_tag(rewrite_bucket, key, v1) != v1_tag, \
          f'object rewrite did not rewrite noncurrent {v1}'
        latest = latest_versions(client, rewrite_bucket, key)
        assert latest == [v2], f'object rewrite of noncurrent {v1} changed the latest version to {latest}'
        assert get_version(client, rewrite_bucket, key) == (v2, b'v2 data'), \
          'get did not return the latest version after object rewrite of a noncurrent version'
        assert get_version(client, rewrite_bucket, key, v1) == (v1, b'v1 data'), \
          'object rewrite changed the data of the noncurrent version'
        assert version_count(client, rewrite_bucket, key) == 2, \
          'object rewrite of a noncurrent version changed the number of versions'
    finally:
        delete_versioned_bucket(connection, rewrite_bucket)

    # TESTCASE 'verify that object rewrite without a version rewrites the latest version in place'
    log.debug('TEST: verify that object rewrite without a version rewrites the latest version in place\n')
    rewrite_bucket = create_versioned_bucket(connection, 'versioning-rewrite')
    try:
        key = 'obj'
        v1 = put_version(client, rewrite_bucket, key, b'v1 data')
        v2 = put_version(client, rewrite_bucket, key, b'v2 data')
        tags = {v: version_tag(rewrite_bucket, key, v) for v in (v1, v2)}
        exec_cmd(f'radosgw-admin object rewrite --bucket {rewrite_bucket} --object {key}')
        assert version_tag(rewrite_bucket, key, v2) != tags[v2], \
          f'object rewrite without a version did not rewrite the latest version {v2}'
        assert version_tag(rewrite_bucket, key, v1) == tags[v1], \
          f'object rewrite without a version rewrote noncurrent {v1}'
        latest = latest_versions(client, rewrite_bucket, key)
        assert latest == [v2], f'object rewrite without a version changed the latest version to {latest}'
        assert version_count(client, rewrite_bucket, key) == 2, \
          'object rewrite without a version changed the number of versions'
        assert get_version(client, rewrite_bucket, key) == (v2, b'v2 data'), \
          'get did not return the latest version after object rewrite without a version'
        assert get_version(client, rewrite_bucket, key, v1) == (v1, b'v1 data'), \
          'object rewrite without a version changed the data of the noncurrent version'
    finally:
        delete_versioned_bucket(connection, rewrite_bucket)

    # TESTCASE 'verify that bucket rewrite keeps the latest version and delete marker of each key'
    log.debug('TEST: verify that bucket rewrite keeps the latest version and delete marker of each key\n')
    rewrite_bucket = create_versioned_bucket(connection, 'versioning-rewrite')
    try:
        versions = {}
        for key in ('obj', '_obj'):
            versions[key] = (put_version(client, rewrite_bucket, key, b'v1 data'),
                             put_version(client, rewrite_bucket, key, b'v2 data'))
        deleted_v1 = put_version(client, rewrite_bucket, 'deleted', b'v1 data')
        dm = client.delete_object(Bucket=rewrite_bucket, Key='deleted')['VersionId']
        entries = index_entries(rewrite_bucket, 'deleted')
        rewritten = bucket_rewrite(rewrite_bucket)
        expected = [(k, v) for k, vs in versions.items() for v in vs] + [('deleted', deleted_v1)]
        for version in expected:
            assert version in rewritten, f'bucket rewrite did not rewrite {version}: {rewritten}'
        for key, (v1, v2) in versions.items():
            latest = latest_versions(client, rewrite_bucket, key)
            assert latest == [v2], f'bucket rewrite changed the latest version of {key} from {v2} to {latest}'
            assert get_version(client, rewrite_bucket, key) == (v2, b'v2 data'), \
              f'get of {key} did not return the latest version after bucket rewrite'
            assert get_version(client, rewrite_bucket, key, v1) == (v1, b'v1 data'), \
              f'bucket rewrite changed the data of the noncurrent version of {key}'
            assert version_count(client, rewrite_bucket, key) == 2, \
              f'bucket rewrite changed the number of versions of {key}'
        latest = latest_versions(client, rewrite_bucket, 'deleted')
        assert latest == [dm], f'bucket rewrite changed the latest version from delete marker {dm} to {latest}'
        assert get_version(client, rewrite_bucket, 'deleted') is None, \
          'bucket rewrite brought back a key hidden by a delete marker'
        assert version_count(client, rewrite_bucket, 'deleted') == 2, \
          'bucket rewrite changed the number of versions of a deleted key'
        after = index_entries(rewrite_bucket, 'deleted')
        assert after == entries, \
          f'bucket rewrite changed the index entries of a deleted key from {entries} to {after}'
    finally:
        delete_versioned_bucket(connection, rewrite_bucket)

    # TESTCASE 'verify that bucket rewrite skips a null delete marker'
    log.debug('TEST: verify that bucket rewrite skips a null delete marker\n')
    rewrite_bucket = create_versioned_bucket(connection, 'versioning-rewrite')
    try:
        key = 'obj'
        v1 = put_version(client, rewrite_bucket, key, b'v1 data')
        connection.BucketVersioning(rewrite_bucket).suspend()
        assert client.delete_object(Bucket=rewrite_bucket, Key=key).get('DeleteMarker'), \
          'expected a null delete marker'
        entries = index_entries(rewrite_bucket, key)
        rewritten = bucket_rewrite(rewrite_bucket)
        assert rewritten == [(key, v1)], f'bucket rewrite rewrote {rewritten}, expected only {v1}'
        after = index_entries(rewrite_bucket, key)
        assert after == entries, f'bucket rewrite changed the index entries from {entries} to {after}'
        latest = latest_versions(client, rewrite_bucket, key)
        assert latest == ['null'], f'bucket rewrite changed the latest version from the null delete marker to {latest}'
        assert get_version(client, rewrite_bucket, key) is None, \
          'bucket rewrite brought back a key hidden by a null delete marker'
        assert get_version(client, rewrite_bucket, key, v1) == (v1, b'v1 data'), \
          f'bucket rewrite changed the data of {v1}'
        assert version_count(client, rewrite_bucket, key) == 2, \
          'bucket rewrite changed the number of versions'
    finally:
        delete_versioned_bucket(connection, rewrite_bucket)

    # TESTCASE 'verify that a rewrite of the null version keeps its place and data'
    log.debug('TEST: verify that a rewrite of the null version keeps its place and data\n')
    null_cases = [
        # (key, versions older than the null version, newer ones, versioning
        #  enabled at the end, a sibling key, rewrite)
        ('obj', 0, 2, True, False, 'bucket rewrite'),
        ('obj', 0, 1, True, True, 'bucket rewrite'),
        ('obj', 2, 0, False, False, 'object rewrite --object {key}'),
        ('obj', 0, 2, True, False, 'object rewrite --object {key} --object-version null'),
        ('_obj', 0, 2, True, False, 'object rewrite --object {key} --object-version null'),
        # written before versioning, so it has no olh
        ('obj', 0, 0, True, False, 'bucket rewrite'),
        ('obj', 0, 0, True, False, 'object rewrite --object {key}'),
        ('obj', 0, 0, True, False, 'object rewrite --object {key} --object-version null'),
        ('obj', 0, 0, False, False, 'bucket rewrite'),
        ('obj', 0, 0, False, False, 'object rewrite --object {key} --object-version null'),
    ]
    for key, older, newer, enabled, sibling, rewrite in null_cases:
        rewrite = rewrite.format(key=key)
        case = f'{rewrite} of {key} with {older} older and {newer} newer versions' + \
            (', versioning enabled' if enabled else ', versioning suspended') + \
            (' and a sibling key' if sibling else '')
        rewrite_bucket = f'versioning-rewrite-{uuid.uuid4().hex[:8]}'
        connection.create_bucket(Bucket=rewrite_bucket)
        try:
            data = {}
            if older:
                connection.BucketVersioning(rewrite_bucket).enable()
                for i in range(older):
                    body = f'older {i} data'.encode()
                    data[put_version(client, rewrite_bucket, key, body)] = body
                connection.BucketVersioning(rewrite_bucket).suspend()
            client.put_object(Bucket=rewrite_bucket, Key=key, Body=b'null data')
            data['null'] = b'null data'
            if enabled:
                connection.BucketVersioning(rewrite_bucket).enable()
            else:
                connection.BucketVersioning(rewrite_bucket).suspend()
            for i in range(newer):
                body = f'newer {i} data'.encode()
                data[put_version(client, rewrite_bucket, key, body)] = body
            if sibling:
                client.put_object(Bucket=rewrite_bucket, Key=f'{key}.x', Body=b'sibling data')
            last = list(data)[-1]
            null_tag = version_tag(rewrite_bucket, key)
            entries = index_entries(rewrite_bucket, key)
            # with an olh, the null version has a list entry
            has_olh = older or newer
            if has_olh:
                null_before, _ = version_entries(rewrite_bucket, key, '')
            if rewrite == 'bucket rewrite':
                rewritten = bucket_rewrite(rewrite_bucket)
                assert (key, '') in rewritten, f'{case} did not rewrite the null version: {rewritten}'
            else:
                exec_cmd(f'radosgw-admin {rewrite} --bucket {rewrite_bucket}')
            # a rewrite doesn't relink a version: its epochs, and the flags of
            # its list entry, stay as they were
            after = index_entries(rewrite_bucket, key)
            assert ignore_instance_current(after) == ignore_instance_current(entries), \
              f'{case} changed the index entries from {entries} to {after}'
            assert version_tag(rewrite_bucket, key) != null_tag, \
              f'{case} did not rewrite the null version'
            if has_olh:
                # the listings read the list entry: the rewrite refreshed it
                list_entry, instance_entry = version_entries(rewrite_bucket, key, '')
                assert instance_entry['tag'] != null_before['tag'], \
                  f'{case} did not write the instance entry of the null version'
                assert list_entry['tag'] == instance_entry['tag'], \
                  f'{case} left the tag of the null list entry {list_entry["tag"]}, ' \
                  f'not {instance_entry["tag"]}'
                for field in ('flags', 'versioned_epoch'):
                    assert list_entry[field] == null_before[field], \
                      f'{case} changed the {field} of the null list entry from ' \
                      f'{null_before[field]} to {list_entry[field]}'
            latest = latest_versions(client, rewrite_bucket, key)
            assert latest == [last], f'{case} changed the latest version from {last} to {latest}'
            assert version_count(client, rewrite_bucket, key) == len(data), \
              f'{case} changed the number of versions'
            assert get_version(client, rewrite_bucket, key) == (last, data[last]), \
              f'{case}: get did not return the latest version'
            assert get_version(client, rewrite_bucket, key, 'null') == ('null', b'null data'), \
              f'{case} changed the data of the null version'
            if sibling:
                assert get_version(client, rewrite_bucket, f'{key}.x')[1] == b'sibling data', \
                  f'{case} changed the sibling key'
            if not older and not newer:
                types = index_entry_types(rewrite_bucket, key)
                assert types == ['plain'], f'{case} linked the plain entry to an olh: {types}'
            if enabled:
                # a version written after the rewrite must become the latest
                new = put_version(client, rewrite_bucket, key, b'new data')
                latest = latest_versions(client, rewrite_bucket, key)
                assert latest == [new], f'{case}: a version written after it is not the latest: {latest}'
                assert get_version(client, rewrite_bucket, key) == (new, b'new data'), \
                  f'{case}: get did not return a version written after it'
        finally:
            delete_versioned_bucket(connection, rewrite_bucket)

    # TESTCASE 'verify that a rewrite after a tagging of the latest version keeps it the latest'
    log.debug('TEST: verify that a rewrite after a tagging of the latest version keeps it the latest\n')
    # the tagging clears the current flag of the version's instance entry, but
    # not of its list entry
    for rewrite in ('object rewrite --object {key}', 'bucket rewrite'):
        rewrite_bucket = create_versioned_bucket(connection, 'versioning-rewrite')
        try:
            key = 'obj'
            case = f'{rewrite.format(key=key)} after a tagging of the latest version'
            v1 = put_version(client, rewrite_bucket, key, b'v1 data')
            v2 = put_version(client, rewrite_bucket, key, b'v2 data')
            tag_set = [{'Key': 'k', 'Value': 'v'}]
            client.put_object_tagging(Bucket=rewrite_bucket, Key=key, VersionId=v2,
                                      Tagging={'TagSet': tag_set})
            v2_tag = version_tag(rewrite_bucket, key, v2)
            entries = index_entries(rewrite_bucket, key)
            if rewrite == 'bucket rewrite':
                bucket_rewrite(rewrite_bucket)
            else:
                exec_cmd(f'radosgw-admin {rewrite.format(key=key)} --bucket {rewrite_bucket}')
            assert version_tag(rewrite_bucket, key, v2) != v2_tag, f'{case} did not rewrite {v2}'
            latest = latest_versions(client, rewrite_bucket, key)
            assert latest == [v2], f'{case} changed the latest version to {latest}'
            listed = [o['Key'] for o in client.list_objects_v2(Bucket=rewrite_bucket).get('Contents', [])]
            assert listed == [key], f'{case}: ListObjects listed {listed}, not {key}'
            assert get_version(client, rewrite_bucket, key) == (v2, b'v2 data'), \
              f'{case}: get did not return the latest version'
            assert get_version(client, rewrite_bucket, key, v1) == (v1, b'v1 data'), \
              f'{case} changed the data of {v1}'
            tags = client.get_object_tagging(Bucket=rewrite_bucket, Key=key, VersionId=v2)['TagSet']
            assert tags == tag_set, f'{case} changed the tags of {v2} to {tags}'
            after = index_entries(rewrite_bucket, key)
            assert ignore_instance_current(after) == ignore_instance_current(entries), \
              f'{case} changed the index entries from {entries} to {after}'
        finally:
            delete_versioned_bucket(connection, rewrite_bucket)

    # TESTCASE 'verify that a rewrite of older versions keeps the order of the versions'
    log.debug('TEST: verify that a rewrite of older versions keeps the order of the versions\n')
    rewrite_bucket = create_versioned_bucket(connection, 'versioning-rewrite')
    try:
        key = 'obj'
        data = {}
        for i in range(4):
            body = f'v{i} data'.encode()
            data[put_version(client, rewrite_bucket, key, body)] = body
        versions = list(data)  # oldest first
        def listed_versions():
            resp = client.list_object_versions(Bucket=rewrite_bucket, Prefix=key)
            return [(v['VersionId'], v['IsLatest']) for v in resp.get('Versions', [])]
        listed = listed_versions()
        assert listed == [(v, v == versions[-1]) for v in reversed(versions)], \
          f'versions listed as {listed}, not newest first'
        entries = index_entries(rewrite_bucket, key)
        # a middle version, the oldest one, then the other middle one
        for v in (versions[1], versions[0], versions[2]):
            tag = version_tag(rewrite_bucket, key, v)
            exec_cmd(f'radosgw-admin object rewrite --bucket {rewrite_bucket} '
                     f'--object {key} --object-version {v}')
            assert version_tag(rewrite_bucket, key, v) != tag, f'object rewrite did not rewrite {v}'
        after = listed_versions()
        assert after == listed, f'rewrites of older versions changed their order from {listed} to {after}'
        after = index_entries(rewrite_bucket, key)
        assert after == entries, \
          f'rewrites of older versions changed the index entries from {entries} to {after}'
        # removing the latest version promotes the next newer one each time
        for i in range(len(versions) - 1, 0, -1):
            client.delete_object(Bucket=rewrite_bucket, Key=key, VersionId=versions[i])
            latest = latest_versions(client, rewrite_bucket, key)
            assert latest == [versions[i - 1]], \
              f'removing {versions[i]} made {latest} the latest, not {versions[i - 1]}'
            assert get_version(client, rewrite_bucket, key) == (versions[i - 1], data[versions[i - 1]]), \
              f'get did not return {versions[i - 1]} after removing {versions[i]}'
    finally:
        delete_versioned_bucket(connection, rewrite_bucket)

    # TESTCASE 'verify that a rewrite refreshes the listing entry of the version'
    log.debug('TEST: verify that a rewrite refreshes the listing entry of the version\n')
    rewrite_bucket = create_versioned_bucket(connection, 'versioning-rewrite')
    try:
        key = 'obj'
        v1 = put_version(client, rewrite_bucket, key, b'v1 data')
        v2 = put_version(client, rewrite_bucket, key, b'v2 data')
        before = {v: version_entries(rewrite_bucket, key, v)[0] for v in (v1, v2)}
        exec_cmd(f'radosgw-admin object rewrite --bucket {rewrite_bucket} --object {key} --object-version {v1}')
        exec_cmd(f'radosgw-admin object rewrite --bucket {rewrite_bucket} --object {key}')
        for v in (v1, v2):
            list_entry, instance_entry = version_entries(rewrite_bucket, key, v)
            assert instance_entry['tag'] != before[v]['tag'], f'rewrite of {v} did not write its instance entry'
            # the listings read the list entry: it has the rewritten data's
            # metadata, and keeps its place and flags
            for field in ('tag', 'ver', 'meta'):
                assert list_entry[field] == instance_entry[field], \
                  f'rewrite of {v} left the {field} of its list entry {list_entry[field]}, ' \
                  f'not {instance_entry[field]}'
            for field in ('flags', 'versioned_epoch', 'exists'):
                assert list_entry[field] == before[v][field], \
                  f'rewrite of {v} changed the {field} of its list entry from ' \
                  f'{before[v][field]} to {list_entry[field]}'
        # a rewrite keeps a version's storage class, if the zone has another
        # one than the default (the rgw/verify suite does)
        v3 = None
        if storage_class_pool('LUKEWARM'):
            v3 = client.put_object(Bucket=rewrite_bucket, Key=key, Body=b'v3 data',
                                   StorageClass='LUKEWARM')['VersionId']
        else:
            log.info('no LUKEWARM storage class, skipping the storage class check')
        if v3:
            exec_cmd(f'radosgw-admin object rewrite --bucket {rewrite_bucket} --object {key}')
            resp = client.list_object_versions(Bucket=rewrite_bucket, Prefix=key)
            listed = [(v['VersionId'], v['StorageClass'], v['IsLatest']) for v in resp['Versions']]
            expected = [(v3, 'LUKEWARM', True), (v2, 'STANDARD', False), (v1, 'STANDARD', False)]
            assert listed == expected, f'rewrite of {v3} listed the versions as {listed}, not {expected}'
            listed = [(o['Key'], o['StorageClass']) for o in client.list_objects_v2(Bucket=rewrite_bucket)['Contents']]
            assert listed == [(key, 'LUKEWARM')], f'rewrite of {v3}: ListObjects listed {listed}'
            assert get_version(client, rewrite_bucket, key) == (v3, b'v3 data'), \
              f'get did not return {v3} after its rewrite'
    finally:
        delete_versioned_bucket(connection, rewrite_bucket)

    # TESTCASE 'verify that a rewrite keeps the storage class of an object, a version and the null version'
    log.debug('TEST: verify that a rewrite keeps the storage class of an object, a version and the null version\n')
    lukewarm_pool = storage_class_pool('LUKEWARM')
    if not lukewarm_pool:
        log.info('no LUKEWARM storage class, skipping the storage class test')
    for case in ('unversioned', 'version', 'null version') if lukewarm_pool else ():
        rewrite_bucket = f'versioning-rewrite-{uuid.uuid4().hex[:8]}'
        connection.create_bucket(Bucket=rewrite_bucket)
        try:
            key = 'obj'
            body = b'cold data' * 1000
            if case != 'unversioned':
                connection.BucketVersioning(rewrite_bucket).enable()
            if case == 'null version':
                connection.BucketVersioning(rewrite_bucket).suspend()
            resp = client.put_object(Bucket=rewrite_bucket, Key=key, Body=body,
                                     StorageClass='LUKEWARM')
            cold = resp.get('VersionId', 'null')
            if case == 'version':
                # a noncurrent version
                put_version(client, rewrite_bucket, key, b'new data')
            before = version_placement(rewrite_bucket, key, cold)
            for rewrite in ('object', 'bucket'):
                if rewrite == 'object':
                    exec_cmd(f'radosgw-admin object rewrite --bucket {rewrite_bucket} '
                             f'--object {key} --object-version {cold}')
                else:
                    bucket_rewrite(rewrite_bucket)
                storage_class, rule, prefix = version_placement(rewrite_bucket, key, cold)
                assert prefix != before[2], f'{rewrite} rewrite of the {case} did not rewrite it'
                assert (storage_class, rule) == ('LUKEWARM', 'default-placement/LUKEWARM'), \
                  f'{rewrite} rewrite of the {case} moved it from LUKEWARM to {storage_class}, {rule}'
                assert pool_has_prefix(lukewarm_pool, prefix), \
                  f'{rewrite} rewrite of the {case} did not write its data to {lukewarm_pool}'
                assert not pool_has_prefix(DATA_POOL, prefix), \
                  f'{rewrite} rewrite of the {case} wrote its data to {DATA_POOL}'
                before = (storage_class, rule, prefix)
                if case == 'unversioned':
                    listed = [(o['Key'], o['StorageClass']) for o in
                              client.list_objects_v2(Bucket=rewrite_bucket)['Contents']]
                    assert listed == [(key, 'LUKEWARM')], \
                      f'{rewrite} rewrite of the {case}: ListObjects listed {listed}'
                else:
                    resp = client.list_object_versions(Bucket=rewrite_bucket, Prefix=key)
                    listed = {v['VersionId']: v['StorageClass'] for v in resp['Versions']}
                    assert listed.get(cold) == 'LUKEWARM', \
                      f'{rewrite} rewrite of the {case} {cold}: ListObjectVersions listed {listed}'
                    assert len(listed) == (2 if case == 'version' else 1), \
                      f'{rewrite} rewrite of the {case} changed the versions to {listed}'
                assert get_version(client, rewrite_bucket, key, cold if case != 'unversioned' else None)[1] == body, \
                  f'{rewrite} rewrite of the {case} changed its data'
        finally:
            delete_versioned_bucket(connection, rewrite_bucket)

    # TESTCASE 'verify that a rewrite skips an object whose storage class isn't in the zone's placement'
    log.debug('TEST: verify that a rewrite skips an object whose storage class isn\'t in the zone\'s placement\n')
    if lukewarm_pool:
        rewrite_bucket = f'versioning-rewrite-{uuid.uuid4().hex[:8]}'
        connection.create_bucket(Bucket=rewrite_bucket)
        zone_file = f'/tmp/versioning-zone-{uuid.uuid4().hex[:8]}.json'
        try:
            key = 'obj'
            client.put_object(Bucket=rewrite_bucket, Key=key, Body=b'cold data',
                              StorageClass='LUKEWARM')
            before = version_placement(rewrite_bucket, key)
            with open(zone_file, 'wb') as f:
                f.write(exec_cmd('radosgw-admin zone get'))
            # as for an object synced from a zone that has the class: radosgw-admin
            # reads the zone when it starts, so the gateway doesn't need a restart
            exec_cmd('radosgw-admin zone placement rm --placement-id default-placement '
                     '--storage-class LUKEWARM')
            try:
                out, status = exec_cmd(f'radosgw-admin object rewrite --bucket {rewrite_bucket} '
                                       f'--object {key} 2>&1', check_retcode=False)
                assert status == errno.EINVAL, \
                  f'rewrite of an object in a storage class not in the zone returned {status}: {out}'
                assert b"isn't in the zone's placement" in out, \
                  f'rewrite of an object in a storage class not in the zone gave no reason: {out}'
                out = exec_cmd(f'radosgw-admin bucket rewrite --bucket {rewrite_bucket} '
                               '--min-rewrite-size 0')
                objects = {o['name']: o for o in json.loads(out)['objects']}
                assert objects.get(key, {}).get('status') == 'Skipped' and objects[key].get('reason'), \
                  f'bucket rewrite did not skip an object in a storage class not in the zone: {out}'
            finally:
                exec_cmd(f'radosgw-admin zone set --infile {zone_file}')
            assert version_placement(rewrite_bucket, key) == before, \
              'a skipped rewrite of an object in a storage class not in the zone rewrote it'
        finally:
            if os.path.exists(zone_file):
                os.remove(zone_file)
            delete_versioned_bucket(connection, rewrite_bucket)

    # TESTCASE 'verify that a rewrite of the null version fails if a write replaces it meanwhile'
    log.debug('TEST: verify that a rewrite of the null version fails if a write replaces it meanwhile\n')
    rewrite_bucket = create_versioned_bucket(connection, 'versioning-rewrite')
    try:
        key = 'obj'
        v1 = put_version(client, rewrite_bucket, key, b'v1 data')
        connection.BucketVersioning(rewrite_bucket).suspend()
        client.put_object(Bucket=rewrite_bucket, Key=key, Body=b'null data')
        status, err, _ = held_rewrite(
            ['object', 'rewrite', '--bucket', rewrite_bucket, '--object', key,
             '--object-version', 'null'],
            lambda: client.put_object(Bucket=rewrite_bucket, Key=key, Body=b'new null data'))
        assert status == errno.ECANCELED, \
          f'rewrite racing a write returned {status}, expected ECANCELED: {err}'
        latest = latest_versions(client, rewrite_bucket, key)
        assert latest == ['null'], f'rewrite racing a write changed the latest version to {latest}'
        assert get_version(client, rewrite_bucket, key) == ('null', b'new null data'), \
          'rewrite racing a write replaced the data of the write'
        assert get_version(client, rewrite_bucket, key, v1) == (v1, b'v1 data'), \
          f'rewrite racing a write changed the data of {v1}'
        assert version_count(client, rewrite_bucket, key) == 2, \
          'rewrite racing a write changed the number of versions'
    finally:
        delete_versioned_bucket(connection, rewrite_bucket)

    # TESTCASE 'verify that a rewrite of a version fails, and doesn't recreate it, if the version is deleted meanwhile'
    log.debug('TEST: verify that a rewrite of a version fails, and doesn\'t recreate it, if the version is deleted meanwhile\n')
    for case in ('noncurrent', 'current'):
        rewrite_bucket = create_versioned_bucket(connection, 'versioning-rewrite')
        try:
            key = 'obj'
            v1 = put_version(client, rewrite_bucket, key, b'v1 data')
            v2 = put_version(client, rewrite_bucket, key, b'v2 data')
            # the current version is rewritten as the key's, without its id
            deleted, kept, args = (v1, v2, ['--object-version', v1]) if case == 'noncurrent' \
                else (v2, v1, [])
            status, err, _ = held_rewrite(
                ['object', 'rewrite', '--bucket', rewrite_bucket, '--object', key] + args,
                lambda: client.delete_object(Bucket=rewrite_bucket, Key=key, VersionId=deleted))
            assert status == errno.ECANCELED, \
              f'rewrite of {case} {deleted} racing its delete returned {status}, expected ECANCELED: {err}'
            assert get_version(client, rewrite_bucket, key, deleted) is None, \
              f'rewrite of {case} {deleted} racing its delete recreated it'
            out = exec_cmd(f'rados -p {DATA_POOL} ls').decode().split()
            heads = [o for o in out if o.endswith(f'__:{deleted}_{key}')]
            assert not heads, f'rewrite of {case} {deleted} racing its delete recreated its head {heads}'
            entries = version_entries(rewrite_bucket, key, deleted)
            assert entries == (None, None), \
              f'rewrite of {case} {deleted} racing its delete left its index entries {entries}'
            latest = latest_versions(client, rewrite_bucket, key)
            assert latest == [kept], f'rewrite of {case} {deleted} racing its delete listed {latest} as latest'
            assert version_count(client, rewrite_bucket, key) == 1, \
              f'rewrite of {case} {deleted} racing its delete changed the number of versions'
            data = {v1: b'v1 data', v2: b'v2 data'}
            assert get_version(client, rewrite_bucket, key) == (kept, data[kept]), \
              f'rewrite of {case} {deleted} racing its delete: get did not return {kept}'
        finally:
            delete_versioned_bucket(connection, rewrite_bucket)

    # TESTCASE 'verify that a rewrite of a version fails, and keeps the tags, if the version's tags change meanwhile'
    log.debug('TEST: verify that a rewrite of a version fails, and keeps the tags, if the version\'s tags change meanwhile\n')
    rewrite_bucket = create_versioned_bucket(connection, 'versioning-rewrite')
    try:
        key = 'obj'
        v1 = put_version(client, rewrite_bucket, key, b'v1 data')
        v2 = put_version(client, rewrite_bucket, key, b'v2 data')
        tag_set = [{'Key': 'k', 'Value': 'v'}]
        tagged = []
        def tag_v1():
            client.put_object_tagging(Bucket=rewrite_bucket, Key=key, VersionId=v1,
                                      Tagging={'TagSet': tag_set})
            tagged.append(version_tag(rewrite_bucket, key, v1))
        status, err, _ = held_rewrite(
            ['object', 'rewrite', '--bucket', rewrite_bucket, '--object', key,
             '--object-version', v1], tag_v1)
        assert status == errno.ECANCELED, \
          f'rewrite of {v1} racing its tagging returned {status}, expected ECANCELED: {err}'
        assert version_tag(rewrite_bucket, key, v1) == tagged[0], \
          f'rewrite of {v1} racing its tagging wrote its head'
        tags = client.get_object_tagging(Bucket=rewrite_bucket, Key=key, VersionId=v1)['TagSet']
        assert tags == tag_set, f'rewrite of {v1} racing its tagging changed its tags to {tags}'
        assert get_version(client, rewrite_bucket, key, v1) == (v1, b'v1 data'), \
          f'rewrite of {v1} racing its tagging changed its data'
        latest = latest_versions(client, rewrite_bucket, key)
        assert latest == [v2], f'rewrite of {v1} racing its tagging changed the latest version to {latest}'
    finally:
        delete_versioned_bucket(connection, rewrite_bucket)

    # TESTCASE 'verify that a rewrite in an unversioned bucket returns ECANCELED if a write replaces the object meanwhile'
    log.debug('TEST: verify that a rewrite in an unversioned bucket returns ECANCELED if a write replaces the object meanwhile\n')
    # the head write was already guarded against the write; this checks that
    # the rewrite reports the race instead of success
    rewrite_bucket = f'versioning-rewrite-{uuid.uuid4().hex[:8]}'
    connection.create_bucket(Bucket=rewrite_bucket)
    try:
        key = 'obj'
        client.put_object(Bucket=rewrite_bucket, Key=key, Body=b'old data')
        status, err, _ = held_rewrite(
            ['object', 'rewrite', '--bucket', rewrite_bucket, '--object', key],
            lambda: client.put_object(Bucket=rewrite_bucket, Key=key, Body=b'new data'))
        assert status == errno.ECANCELED, \
          f'unversioned rewrite racing a write returned {status}, expected ECANCELED: {err}'
        assert get_version(client, rewrite_bucket, key)[1] == b'new data', \
          'unversioned rewrite racing a write replaced the data of the write'
    finally:
        delete_versioned_bucket(connection, rewrite_bucket)

    # TESTCASE 'verify that bucket rewrite skips a key that became versioned after it read the bucket'
    log.debug('TEST: verify that bucket rewrite skips a key that became versioned after it read the bucket\n')
    # this covers an olh head only. a version head is listed for a bucket
    # read as unversioned only from multisite sync (e.g. a sync policy
    # destination) or from a later listing batch (over 1000 entries), which
    # this test doesn't set up
    rewrite_bucket = f'versioning-rewrite-{uuid.uuid4().hex[:8]}'
    connection.create_bucket(Bucket=rewrite_bucket)
    try:
        # the rewrite lists both keys, then is held at the first one while
        # versioning is enabled and the second one gets a version
        held, key = 'held', 'obj'
        client.put_object(Bucket=rewrite_bucket, Key=held, Body=b'held data')
        client.put_object(Bucket=rewrite_bucket, Key=key, Body=b'null data')
        v1 = []
        def enable_and_put():
            connection.BucketVersioning(rewrite_bucket).enable()
            v1.append(put_version(client, rewrite_bucket, key, b'v1 data'))
        status, err, out = held_rewrite(
            ['bucket', 'rewrite', '--bucket', rewrite_bucket, '--min-rewrite-size', '0'],
            enable_and_put)
        assert status == 0, f'bucket rewrite racing versioning returned {status}: {err}'
        objects = {o['name']: o for o in json.loads(out)['objects']}
        assert objects.get(held, {}).get('status') == 'Success', \
          f'bucket rewrite did not rewrite {held}: {out}'
        assert objects.get(key, {}).get('status') == 'Skipped', \
          f'bucket rewrite did not skip a key that became versioned meanwhile: {out}'
        assert objects[key].get('reason'), \
          f'bucket rewrite did not give a reason for skipping {key}: {out}'
        latest = latest_versions(client, rewrite_bucket, key)
        assert latest == v1, f'bucket rewrite racing versioning changed the latest version from {v1} to {latest}'
        assert get_version(client, rewrite_bucket, key) == (v1[0], b'v1 data'), \
          'bucket rewrite racing versioning: get did not return the latest version'
        assert get_version(client, rewrite_bucket, key, 'null') == ('null', b'null data'), \
          'bucket rewrite racing versioning changed the data of the null version'
        assert version_count(client, rewrite_bucket, key) == 2, \
          'bucket rewrite racing versioning changed the number of versions'
    finally:
        delete_versioned_bucket(connection, rewrite_bucket)

    # Clean up
    log.debug("Deleting bucket {}".format(BUCKET_NAME))
    bucket.object_versions.all().delete()
    bucket.delete()

main()
log.info("Completed bucket versioning tests")
