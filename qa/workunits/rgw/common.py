#!/usr/bin/env python3

"""
Helpers shared by the rgw workunits. README.md says how they find radosgw.
"""

import errno
import io
import os
import subprocess
import logging as log
import boto3
import boto3.s3.transfer
import botocore.exceptions
import random
import json
import tempfile
from time import sleep

log.basicConfig(format = '%(message)s', level=log.DEBUG)
log.getLogger('botocore').setLevel(log.CRITICAL)
log.getLogger('boto3').setLevel(log.CRITICAL)
log.getLogger('urllib3').setLevel(log.CRITICAL)

def exec_cmd(cmd, wait = True, **kwargs):
    check_retcode = kwargs.pop('check_retcode', True)
    kwargs['shell'] = True
    kwargs['stdout'] = subprocess.PIPE
    proc = subprocess.Popen(cmd, **kwargs)
    log.info(proc.args)
    if wait:
        out, _ = proc.communicate()
        if check_retcode:
            assert(proc.returncode == 0)
            return out
        return (out, proc.returncode)
    return ''
    
def create_user(uid, display_name, access_key, secret_key):
    _, ret = exec_cmd(f'radosgw-admin user create --uid {uid} --display-name "{display_name}" --access-key {access_key} --secret {secret_key}', check_retcode=False)
    assert(ret == 0 or ret == errno.EEXIST)

def rgw_endpoints():
    """
    The radosgw endpoints to try, in order.

    Precedence:
      1. AWS_ENDPOINT_URL, if set (only that endpoint)
      2. RGW_HOST, if set: try host on port 80, then 8000, then 443 with ssl
      3. ${TESTDIR}/url_file, if present (teuthology rgw task)
      4. localhost on the same ports as (2)
    """
    url = os.environ.get('AWS_ENDPOINT_URL')
    if url:
        return [url]
    host = os.environ.get('RGW_HOST')
    if host:
        return [f'http://{host}:80', f'http://{host}:8000', f'https://{host}:443']
    testdir = os.environ.get('TESTDIR')
    if testdir:
        url_file = os.path.join(testdir, 'url_file')
        if os.path.isfile(url_file):
            with open(url_file) as f:
                url = f.read().strip()
            if url:
                return [url]
    return ['http://localhost:80', 'http://localhost:8000', 'https://localhost:443']

def boto_connect(access_key, secret_key, config=None):
    """
    A boto3 s3 resource for the first of rgw_endpoints() that answers.
    If none does, raises the connection error from the last one.
    """
    def try_connect(endpoint):
        conn = boto3.resource('s3',
                              aws_access_key_id=access_key,
                              aws_secret_access_key=secret_key,
                              use_ssl=endpoint.startswith('https://'),
                              endpoint_url=endpoint,
                              verify=False,
                              config=config,
                              )
        try:
            list(conn.buckets.limit(1)) # just verify we can list buckets
        except botocore.exceptions.ConnectionError as e:
            print(e)
            raise
        print('connected to', endpoint)
        return conn
    endpoints = rgw_endpoints()
    for idx, endpoint in enumerate(endpoints):
        try:
            return try_connect(endpoint)
        except botocore.exceptions.ConnectionError:
            if idx == len(endpoints) - 1:
                raise

def object_stat(bucket_name, object_key):
    """Run radosgw-admin object stat and return parsed JSON."""
    out = exec_cmd(
        f'radosgw-admin object stat --bucket={bucket_name} --object={object_key}'
    )
    # some attrs (e.g. crypt.keysel) contain raw binary that isn't valid UTF-8
    if isinstance(out, bytes):
        out = out.decode('utf-8', errors='replace')
    return json.loads(out)

def get_compression_type(stat):
    """
    Extract the compression_type from object stat output.
    Returns None if the object is not compressed.
    """
    compression = stat.get('compression')
    if compression is None:
        return None
    ct = compression.get('compression_type', 'none')
    if ct.lower() == 'none':
        return None
    return ct.lower()

def get_storage_class(stat):
    """
    Extract the storage class from object stat output.
    The storage class attr lives in attrs['user.rgw.storage_class'].
    If absent, the object is in the STANDARD storage class.
    """
    attrs = stat.get('attrs', {})
    sc = attrs.get('user.rgw.storage_class', '')
    # The value may be a raw string possibly with trailing null bytes
    sc = sc.strip().strip('\x00')
    if not sc:
        return 'STANDARD'
    return sc

def get_crypt_mode(stat):
    """
    Extract the encryption mode from object stat output.
    Returns None if the object is not encrypted.
    """
    attrs = stat.get('attrs', {})
    mode = attrs.get('user.rgw.crypt.mode', '')
    mode = mode.strip().strip('\x00')
    return mode if mode else None

def get_crypt_attr_raw(bucket_name, object_key, name):
    """
    Read a crypt attr whole, straight off the object's head rados object.

    Object stat can't be used where the exact bytes matter: it truncates
    an attr at the first null byte.
    """
    out = exec_cmd(f'radosgw-admin object manifest --bucket={bucket_name}'
                   f' --object={object_key}')
    # the head object is always the first entry
    head = json.loads(out)['objects'][0]['raw_obj']
    return exec_cmd(f'rados -p {head["pool"]} getxattr {head["oid"]}'
                    f' user.rgw.crypt.{name}')

def make_compressible_body(size_bytes):
    """Generate compressible data of the requested size."""
    pattern = b'The quick brown fox jumps over the lazy dog. '
    repeats = (size_bytes // len(pattern)) + 1
    return (pattern * repeats)[:size_bytes]

MULTIPART_THRESHOLD = 8 * 1024 * 1024

def upload_object(client, bucket_name, object_key, body, extra_args):
    """Upload body, using multipart above MULTIPART_THRESHOLD."""
    if len(body) > MULTIPART_THRESHOLD:
        transfer_config = boto3.s3.transfer.TransferConfig(
            multipart_threshold=MULTIPART_THRESHOLD,
            multipart_chunksize=MULTIPART_THRESHOLD,
        )
        client.upload_fileobj(io.BytesIO(body), bucket_name, object_key,
                              ExtraArgs=extra_args,
                              Config=transfer_config)
    else:
        client.put_object(Bucket=bucket_name, Key=object_key, Body=body,
                          **extra_args)

def put_objects(bucket, key_list):
    objs = []
    for key in key_list:
        o = bucket.put_object(Key=key, Body=b"some_data")
        objs.append((o.key, o.version_id))
    return objs

def index_key_name(key):
    # bucket index entries escape a leading '_', and that's the name that
    # 'radosgw-admin bi list --object' filters on
    return '_' + key if key.startswith('_') else key

def create_unlinked_objects(conn, bucket, key_list):
    # creates an unlinked/unlistable object for each key in key_list
    
    object_versions = []
    try:
        exec_cmd('ceph config set client rgw_debug_inject_set_olh_err 2')
        exec_cmd('ceph config set client rgw_debug_inject_olh_cancel_modification_err true')
        sleep(1)
        for key in key_list:
            tag = str(random.randint(0, 1_000_000))
            try:
                bucket.put_object(Key=key, Body=b"some_data", Metadata = {
                    'tag': tag,
                })
            except Exception as e:
                log.debug(e)
            out = exec_cmd(f'radosgw-admin bi list --bucket {bucket.name} --object {index_key_name(key)}')
            instance_entries = filter(
                lambda x: x['type'] == 'instance',
                json.loads(out.replace(b'\x80', b'0x80')))
            found = False
            for ie in instance_entries:
                instance_id = ie['entry']['instance']
                ov = conn.ObjectVersion(bucket.name, key, instance_id).head()
                if ov['Metadata'] and ov['Metadata']['tag'] == tag:
                    object_versions.append((key, instance_id))
                    found = True
                    break
            if not found:
                raise Exception(f'failed to create unlinked object for key={key}')
    finally:
        exec_cmd('ceph config rm client rgw_debug_inject_set_olh_err')
        exec_cmd('ceph config rm client rgw_debug_inject_olh_cancel_modification_err')
    return object_versions


def get_bucket_index_info(bucket_name):
    """Get the bucket index pool, bucket ID, and number of shards."""
    out = exec_cmd(f'radosgw-admin bucket stats --bucket {bucket_name}')
    stats = json.loads(out)
    bucket_id = stats['id']
    num_shards = stats.get('num_shards', 1)
    index_pool = 'default.rgw.buckets.index'
    return index_pool, bucket_id, num_shards


def create_orphaned_list_entries(conn, bucket, key_list):
    """
    Creates orphaned list entries for each key in key_list.
    An orphaned list entry is a plain (list) entry WITHOUT a corresponding
    instance entry. This simulates the corruption scenario where LC fails
    with ENOENT because bi_get_instance() cannot find the instance entry.

    Steps:
    1. Create a normal object (creates list + instance + olh entries)
    2. Delete the object via S3 (creates delete marker)
    3. Use rados to surgically remove the instance and olh entries directly

    Returns list of (key, version_id) tuples representing orphaned entries.
    """
    orphaned_entries = []
    index_pool, bucket_id, num_shards = get_bucket_index_info(bucket.name)

    for key in key_list:
        # Create object and then delete to create a delete marker
        bucket.put_object(Key=key, Body=b"orphan_test_data")
        bucket.Object(key).delete()

        # Get the bi list to find the delete marker's instance entry
        out = exec_cmd(f'radosgw-admin bi list --bucket {bucket.name} --object {key}')
        entries = json.loads(out.replace(b'\x80', b'0x80'))

        # Find ALL instance entries for this key
        # We need to remove all of them to create orphaned list entry
        FLAG_DELETE_MARKER = 0x4
        all_instances = []
        delete_marker_instance = None
        for entry in entries:
            if entry['type'] == 'instance':
                ent = entry['entry']
                instance_id = ent['instance']
                all_instances.append(instance_id)
                flags = ent.get('flags', 0)
                if (flags & FLAG_DELETE_MARKER) != 0:
                    delete_marker_instance = instance_id
                    log.debug(f'Found delete marker: {ent["name"]}:{instance_id} flags={flags}')

        if not delete_marker_instance:
            log.error(f'Could not identify delete marker instance for key={key}, skipping')
            continue

        orphaned_entries.append((key, delete_marker_instance))

        # Now, we need to remove these instance entries and the OLH entry
        # to create an orphaned list entry state
        olh_key_bytes = b'\x801001_' + key.encode()

        # Try all shards; object could be in any shard
        for shard_num in range(num_shards):
            shard_oid = f'.dir.{bucket_id}.{shard_num}'

            # Remove ALL instance entries for this key
            for instance_id in all_instances:
                instance_key_bytes = b'\x801000_' + key.encode() + b'\x00i' + instance_id.encode()
                with tempfile.NamedTemporaryFile(delete=False) as f:
                    f.write(instance_key_bytes)
                    instance_key_file = f.name
                try:
                    exec_cmd(f"rados -p {index_pool} rmomapkey {shard_oid} --omap-key-file {instance_key_file}",
                             check_retcode=False)
                finally:
                    os.unlink(instance_key_file)

            # Remove OLH entry
            with tempfile.NamedTemporaryFile(delete=False) as f:
                f.write(olh_key_bytes)
                olh_key_file = f.name
            try:
                exec_cmd(f"rados -p {index_pool} rmomapkey {shard_oid} --omap-key-file {olh_key_file}",
                         check_retcode=False)
            finally:
                os.unlink(olh_key_file)

    # Verify orphaned state - should only have plain entries now
    for key, instance in orphaned_entries:
        out = exec_cmd(f'radosgw-admin bi list --bucket {bucket.name} --object {key}')
        entries = json.loads(out.replace(b'\x80', b'0x80'))
        entry_types = [e['type'] for e in entries]
        if 'instance' in entry_types or 'olh' in entry_types:
            log.error(f'Key {key} still has instance/olh entries after removal attempt')
        else:
            log.info(f'Successfully created orphaned list entry for {key}:{instance}')

    return orphaned_entries


def create_orphaned_data_list_entries(conn, bucket, key_list):
    """
    Creates orphaned list entries that still reference object DATA (exists=true).

    This is the data-carrying counterpart of create_orphaned_list_entries (which
    orphans delete markers, exists=false). Here we leave a live (non-deleted)
    versioned object's plain (list) entry behind after removing its instance and
    OLH entries. Because these orphans still point at RADOS data, 'bucket check
    orphan --fix' must SKIP them rather than remove them, to avoid orphaning that
    data. Used to exercise the data-loss safeguard.

    Returns list of (key, version_id) tuples representing orphaned data entries.
    """
    orphaned_entries = []
    index_pool, bucket_id, num_shards = get_bucket_index_info(bucket.name)

    for key in key_list:
        # Create a live versioned object; do NOT delete, so the current version
        # is a data object (exists=true) rather than a delete marker.
        bucket.put_object(Key=key, Body=b"orphan_data")

        # Find all instance entries for this key, and the data version's instance
        out = exec_cmd(f'radosgw-admin bi list --bucket {bucket.name} --object {key}')
        entries = json.loads(out.replace(b'\x80', b'0x80'))
        all_instances = []
        data_instance = None
        for entry in entries:
            if entry['type'] == 'instance':
                ent = entry['entry']
                instance_id = ent['instance']
                all_instances.append(instance_id)
                if ent.get('exists', False):
                    data_instance = instance_id

        if not data_instance:
            log.error(f'Could not identify data instance for key={key}, skipping')
            continue

        orphaned_entries.append((key, data_instance))

        # Remove instance and OLH entries, leaving only the plain (list) entry
        olh_key_bytes = b'\x801001_' + key.encode()
        for shard_num in range(num_shards):
            shard_oid = f'.dir.{bucket_id}.{shard_num}'

            for instance_id in all_instances:
                instance_key_bytes = b'\x801000_' + key.encode() + b'\x00i' + instance_id.encode()
                with tempfile.NamedTemporaryFile(delete=False) as f:
                    f.write(instance_key_bytes)
                    instance_key_file = f.name
                try:
                    exec_cmd(f"rados -p {index_pool} rmomapkey {shard_oid} --omap-key-file {instance_key_file}",
                             check_retcode=False)
                finally:
                    os.unlink(instance_key_file)

            with tempfile.NamedTemporaryFile(delete=False) as f:
                f.write(olh_key_bytes)
                olh_key_file = f.name
            try:
                exec_cmd(f"rados -p {index_pool} rmomapkey {shard_oid} --omap-key-file {olh_key_file}",
                         check_retcode=False)
            finally:
                os.unlink(olh_key_file)

    # Verify orphaned state - should only have plain entries now
    for key, instance in orphaned_entries:
        out = exec_cmd(f'radosgw-admin bi list --bucket {bucket.name} --object {key}')
        entries = json.loads(out.replace(b'\x80', b'0x80'))
        entry_types = [e['type'] for e in entries]
        if 'instance' in entry_types or 'olh' in entry_types:
            log.error(f'Key {key} still has instance/olh entries after removal attempt')
        else:
            log.info(f'Successfully created orphaned data list entry for {key}:{instance}')

    return orphaned_entries
