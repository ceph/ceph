import logging
import random
import re
import time
import threading
import subprocess
import os
import string
import tempfile
from datetime import datetime, timedelta, timezone
import pytest
import boto3
import json
import contextlib

from . import(
    configfile,
    get_config_host,
    get_config_port,
    get_config_zonegroup,
    get_user_id,
    get_access_key,
    get_secret_key,
    get_config_host2,
    get_config_port2,
    get_config_cluster,
    get_config_cluster2,
    get_config_rgw_client,
    get_config_master_cluster,
    has_backing_bucket,
    get_s3vector_backend,
    get_s3vector_data_s3_bucket,
    get_s3vector_local_path
    )


# configure logging for the tests module
log = logging.getLogger(__name__)

num_buckets = 0
run_prefix=''.join(random.choice(string.ascii_lowercase) for _ in range(6))

test_path = os.path.normpath(os.path.dirname(os.path.realpath(__file__))) + '/../'

# seconds to wait for the ceph cluster before giving up on a command
cluster_connect_timeout = 10

def bash(cmd, **kwargs):
    log.debug('running command: %s', ' '.join(cmd))
    kwargs['stdout'] = subprocess.PIPE
    # errors are part of the output, so that they are reported when a command fails
    kwargs.setdefault('stderr', subprocess.STDOUT)
    process = subprocess.Popen(cmd, **kwargs)
    s = process.communicate()[0].decode('utf-8', errors='replace')
    return (s, process.returncode)


def installed_cluster_conf(cluster):
    """ the configuration file of an installed cluster, if it exists.
    "mrun" is always looking for a "ceph.conf", so it cannot be used when the
    clusters are named (which is the case in a multisite teuthology run) """
    conf = f'/etc/ceph/{cluster}.conf'
    return conf if os.path.exists(conf) else None


def admin(args, cluster=None, **kwargs):
    """ radosgw-admin command """
    cluster = cluster or get_config_cluster()
    if installed_cluster_conf(cluster):
        cmd = ['radosgw-admin', '--cluster', cluster,
               '-n', get_config_rgw_client() or 'client.0'] + args
    else:
        cmd = [test_path + 'test-rgw-call.sh', 'call_rgw_admin', cluster] + args
    return bash(cmd, **kwargs)


def ceph_admin(args, cluster=None, **kwargs):
    """ ceph command.
    the connect timeout prevents the command from blocking for the default 300
    seconds of "client_mount_timeout" when the cluster cannot be reached """
    cluster = cluster or get_config_cluster()
    timeout = ['--connect-timeout', str(cluster_connect_timeout)]
    if installed_cluster_conf(cluster):
        cmd = ['ceph', '--cluster', cluster] + timeout + args
    else:
        cmd = [test_path + 'test-rgw-call.sh', 'call_ceph', cluster] + timeout + args
    return bash(cmd, **kwargs)


def rgw_client_name(port=None):
    """ the name of the RGW client, as it is known to the cluster. it is set in the
    configuration when the RGW is not started by "vstart" """
    return get_config_rgw_client() or f'client.rgw.{port or get_config_port()}'


def try_set_rgw_config_option(option, value, port=None, cluster=None, client=None):
    """ change a config option of an RGW. returns the result of the command """
    client = client or rgw_client_name(port)
    out, ret = ceph_admin(['config', 'set', client, option, str(value)], cluster=cluster)
    if ret != 0:
        log.warning("could not set '%s' on '%s': %s", option, client, out)
    return out, ret


def set_rgw_config_option(option, value, port=None, cluster=None):
    """ change a config option of an RGW. skips the calling test if the cluster
    cannot be reached, since the test would run with the wrong value """
    out, ret = try_set_rgw_config_option(option, value, port, cluster)
    if ret != 0:
        pytest.skip(f"could not set '{option}': {out}")
    return out, ret


def _configured_local_path(port, cluster):
    """ the local path of the tested zone. each RGW must have its own directory,
    otherwise they would share the data, so "<cluster>" and "<port>" are replaced
    with the values of the tested zone """
    local_path = get_s3vector_local_path() or '/tmp/rgw-s3vector-<cluster>-<port>'
    return local_path.replace('<cluster>', cluster).replace('<port>', str(port))


def _backend_options(host, port, cluster):
    """ the s3vector backend options that fit the given zone """
    backend = get_s3vector_backend()
    options = {'rgw_s3vector_backend': backend}
    if backend == 'local':
        options['rgw_s3vector_local_path'] = _configured_local_path(port, cluster)
    else:
        options['rgw_s3vector_data_s3_bucket'] = str(
            get_s3vector_data_s3_bucket()).lower()
    return options


def backend_admin_args():
    """
    the s3vector backend options, as command line arguments of "radosgw-admin".
    the options are set on the RGWs of the tested zones, and radosgw-admin does not
    read them from there, so they have to be given to it explicitly whenever it has
    to reach the vector data itself (e.g. when purging the data of a user)
    """
    options = _backend_options(get_config_host(), get_config_port(), get_config_cluster())
    args = []
    for option, value in options.items():
        args += ['--' + option.replace('_', '-'), str(value)]
    return args


def _configure_backend(host, port, cluster):
    """ set the s3vector backend options on an RGW, so that it does not have to
    be started with them """
    backend = get_s3vector_backend()
    options = _backend_options(host, port, cluster)

    # the tests must run against the backend they were configured with: if it
    # cannot be set, the run is failed, and not done against another backend
    client = rgw_client_name(port)
    for option, value in options.items():
        out, ret = try_set_rgw_config_option(option, value, port=port, cluster=cluster, client=client)
        assert ret == 0, \
            f"failed to set '{option}' of the '{backend}' backend on '{client}' of cluster '{cluster}': {out}"
    log.info("configured the '%s' backend on '%s' of cluster '%s'", backend, client, cluster)


@pytest.fixture(autouse=True, scope="module")
def configure_backend(configfile):
    """ configure the s3vector backend on the RGWs of all zones """
    _configure_backend(get_config_host(), get_config_port(), get_config_cluster())
    if get_config_host2():
        _configure_backend(get_config_host2(), get_config_port2(), get_config_cluster2())


# the group is created on the zonegroup, and applies to all of its buckets. the
# teuthology task creates it before the run, with the same id
data_sync_group_id = 's3vector-tests-no-data-sync'


@pytest.fixture(autouse=True, scope="module")
def forbid_data_sync(configfile):
    """ forbid data sync between the zones of the zonegroup.
    the buckets backing the vector buckets hold LanceDB files, and each zone must
    have its own copy of them. this is done at the zonegroup level, and not per
    bucket, so that there is no window in which a bucket is created but its data
    may still be synced. note that the metadata of the entities is still synced.
    """
    if not get_config_host2() or not has_backing_bucket():
        # not a multisite configuration, or a backend that does not store the
        # vector data in S3 buckets, so there is nothing that may be synced
        yield
        return

    # the sync policy may be changed only on the master zone, and a change of the
    # zonegroup policy requires a period update
    cluster = get_config_master_cluster()
    _, ret = admin(['sync', 'group', 'get', '--group-id', data_sync_group_id],
                   cluster=cluster)
    if ret == 0:
        # already forbidden, e.g. by the teuthology task before the run started.
        # nothing is changed, so nothing is restored at the end either
        log.info("data sync is already forbidden on the zonegroup")
        yield
        return

    out, ret = admin(['sync', 'group', 'create',
                      '--group-id', data_sync_group_id,
                      '--status', 'forbidden'], cluster=cluster)
    if ret != 0:
        log.warning("failed to forbid data sync: %s. the data of the zones may be synced", out)
        yield
        return
    admin(['sync', 'group', 'pipe', 'create',
           '--group-id', data_sync_group_id, '--pipe-id', 'all',
           '--source-zones', '*', '--source-bucket', '*',
           '--dest-zones', '*', '--dest-bucket', '*'], cluster=cluster)
    admin(['period', 'update', '--commit'], cluster=cluster)
    log.info("data sync is forbidden on the zonegroup")

    # the period change makes the other zone reload its realm, which aborts
    # the metadata sync in progress and restarts it from scratch. until it
    # catches up again, the user of the tests is unknown there and all of its
    # requests are denied, so wait for it before the tests start
    _wait_for_user(get_user_id(), cluster=get_config_cluster2(), retries=60)

    yield

    admin(['sync', 'group', 'remove', '--group-id', data_sync_group_id], cluster=cluster)
    admin(['period', 'update', '--commit'], cluster=cluster)
    log.info("data sync is allowed again on the zonegroup")


def gen_bucket_name():
    global num_buckets

    num_buckets += 1
    return 'kaboom' + run_prefix + '-' + str(num_buckets)


def service_connection(service_name, access_key, secret_key, hostname=None, port_no=None):
    """ a connection with the given credentials, to the tested zone unless a
    host and a port are given """
    hostname = hostname or get_config_host()
    port_no = port_no or get_config_port()
    if port_no == 443 or port_no == 8443:
        scheme = 'https://'
    else:
        scheme = 'http://'

    return boto3.client(service_name,
            endpoint_url=scheme+hostname+':'+str(port_no),
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=get_config_zonegroup())


def connection(service_name='s3vectors'):
    """ a connection of the main user to the tested zone """
    return service_connection(service_name, get_access_key(), get_secret_key())


def connection2(service_name='s3vectors'):
    """ a connection of the main user to the second zone, None when it is not configured """
    hostname = get_config_host2()
    if not hostname:
        log.info("No second host configured")
        return None
    port_no = get_config_port2()
    if not port_no:
        log.info("No second port configured")
        return None
    return service_connection(service_name, get_access_key(), get_secret_key(), hostname, port_no)


def _wait_for_user(uid, tenant=None, cluster=None, retries=12, delay=5):
    """ wait for a user of the master zone to be synced to a zone: the tested
    one, unless another cluster is given """
    cluster = cluster or get_config_cluster()
    if cluster == (get_config_master_cluster() or get_config_cluster()):
        # the user was created on that zone
        return
    args = ['user', 'info', '--uid', uid]
    if tenant:
        args += ['--tenant', tenant]
    for _ in range(retries):
        _, result = admin(args, cluster=cluster)
        if result == 0:
            return
        time.sleep(delay)
    log.warning("user '%s' was not synced to cluster '%s'", uid, cluster)


def another_user(tenant=None):
    # users may be created only on the master zone, and are synced from there. so,
    # when the tests are running against another zone, no user can be created
    master_cluster = get_config_master_cluster()
    if master_cluster and master_cluster != get_config_cluster():
        pytest.skip(f"cannot create a user: the master zone is in cluster "
                    f"'{master_cluster}', and the tested zone is in '{get_config_cluster()}'")

    access_key = str(time.time())
    secret_key = str(time.time())
    uid = 'superman' + str(time.time())
    args = ['user', 'create', '--uid', uid,
            '--access-key', access_key, '--secret-key', secret_key,
            '--display-name', '"Super Man"']
    if tenant:
        args += ['--tenant', tenant]
    out, result = admin(args, cluster=master_cluster)
    assert result == 0, f"failed to create user '{uid}': {out}"
    _wait_for_user(uid, tenant)
    client = service_connection('s3vectors', access_key, secret_key)
    client.uid = uid
    client.tenant = tenant
    # the "s3" connection of the same user, to create the backing buckets
    client.s3 = service_connection('s3', access_key, secret_key)
    return client


num_accounts = 0


def another_account_user(account_id=None, tenant=None):
    """
    a root user of an account, in an account of its own when no account is given.
    the buckets of an account, vector buckets included, belong to the account and
    not to the user that created them.
    an account, and its users, may belong to a tenant. the tenant of an existing
    account must be given together with its ID
    """
    # accounts and users may be created only on the master zone, and are synced
    # from there
    master_cluster = get_config_master_cluster()
    if master_cluster and master_cluster != get_config_cluster():
        pytest.skip(f"cannot create a user: the master zone is in cluster "
                    f"'{master_cluster}', and the tested zone is in '{get_config_cluster()}'")

    global num_accounts
    num_accounts += 1
    if not account_id:
        name = 'account' + run_prefix + str(num_accounts)
        args = ['account', 'create', '--account-name', name, '--email', name + '@ceph.com']
        if tenant:
            args += ['--tenant', tenant]
        out, result = admin(args, cluster=master_cluster)
        assert result == 0, f"failed to create account '{name}': {out}"
        # the output of the command may be prefixed with warnings of the cluster
        account_id = json.loads(out[out.index('{'):])['id']

    access_key = str(time.time())
    secret_key = str(time.time())
    # the display name of an account user is its IAM user name, which allows no spaces
    uid = 'accountman' + run_prefix + str(num_accounts)
    args = ['user', 'create', '--uid', uid, '--display-name', uid,
            '--account-id', account_id, '--account-root',
            '--access-key', access_key, '--secret-key', secret_key]
    if tenant:
        args += ['--tenant', tenant]
    out, result = admin(args, cluster=master_cluster)
    assert result == 0, f"failed to create user '{uid}' of account '{account_id}': {out}"
    _wait_for_user(uid, tenant)

    client = service_connection('s3vectors', access_key, secret_key)
    client.uid = uid
    client.tenant = tenant
    client.account_id = account_id
    # the "s3" connection of the same user, to create the backing buckets
    client.s3 = service_connection('s3', access_key, secret_key)
    return client


#################
# s3vectors tests
#################

def _ensure_s3_bucket_for_vector_bucket(bucket_name, s3conn=None, retries=12, delay=5):
    """
    When using a separate S3 backing bucket, create it with the same name as
    the vector bucket. Native vector-bucket storage and local storage need no
    S3 backing bucket.
    In a multisite configuration, the connection of the second zone should be
    used to create the bucket there as well, since a vector bucket cannot be
    used in a zone before its backing bucket exists in it. Note that a creation
    request in a zone that is not the master zone is forwarded to the master,
    and the bucket is created locally afterwards.
    """
    if not has_backing_bucket():
        return
    if not s3conn:
        s3conn = connection('s3')
    for attempt in range(retries):
        try:
            s3conn.head_bucket(Bucket=bucket_name)
            log.info("S3 bucket '%s' already exists", bucket_name)
            return
        except s3conn.exceptions.ClientError as err:
            error_code = err.response['Error']['Code']
            if error_code in ('404', 'NoSuchBucket'):
                log.info("Creating S3 bucket '%s' for RGW backend", bucket_name)
                _create_s3bucket(s3conn, bucket_name)
                return
            if error_code not in ('403', 'AccessDenied', 'Forbidden'):
                raise
            # the bucket, or the user owning it, was created on another zone and
            # was not synced to this one yet, so it is not accessible here. this
            # is not a permission error, and is expected to resolve itself
            log.info("S3 bucket '%s' is not accessible yet (%s), attempt %d/%d",
                     bucket_name, error_code, attempt + 1, retries)
            time.sleep(delay)
    raise AssertionError(
        f"S3 bucket '{bucket_name}' was still not accessible after "
        f"{retries * delay} seconds")


def _allow_backing_bucket_access(bucket_name, principals, s3conn=None):
    """
    When using the RGW backend, every vector operation that reaches the backend
    is also verified against the backing S3 bucket. A user that is granted access
    by the policy of the vector bucket must therefore be allowed to use the
    backing bucket as well, by the policy of that bucket. The "s3" connection of
    the owner of the backing bucket must be given when it is not the main user
    """
    if not has_backing_bucket():
        return
    if not s3conn:
        s3conn = connection('s3')
    policy = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": list(principals)},
            "Action": ["s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
            "Resource": [
                f"arn:aws:s3:::{bucket_name}",
                f"arn:aws:s3:::{bucket_name}/*"
            ]
        }]
    })
    s3conn.put_bucket_policy(Bucket=bucket_name, Policy=policy)


def _clean_s3_objects_for_vector_bucket(bucket_name):
    """
    When using S3/SAL backend, delete all objects from the regular S3 bucket
    without deleting the bucket itself. This removes lock files and other
    artifacts left by the background process, so that the subsequent
    delete_vector_bucket call finds an empty bucket and succeeds.
    """
    if not has_backing_bucket():
        return
    s3conn = connection('s3')
    try:
        paginator = s3conn.get_paginator('list_objects_v2')
        for page in paginator.paginate(Bucket=bucket_name):
            if 'Contents' in page:
                objects = [{'Key': obj['Key']} for obj in page['Contents']]
                if objects:
                    s3conn.delete_objects(Bucket=bucket_name, Delete={'Objects': objects})
        log.info("Cleaned S3 objects from bucket '%s'", bucket_name)
    except s3conn.exceptions.ClientError as err:
        if err.response['Error']['Code'] in ('404', 'NoSuchBucket'):
            log.info("S3 bucket '%s' does not exist, nothing to clean", bucket_name)
        else:
            log.warning("Failed to clean S3 bucket '%s': %s", bucket_name, str(err))


def _delete_s3_bucket_for_vector_bucket(bucket_name, s3conn=None):
    """
    Delete the separate S3 backing bucket only when that mode is configured.
    The connection of the owner must be given when the
    bucket is not owned by the main user, since it is not visible to it.
    """
    if not has_backing_bucket():
        return
    if not s3conn:
        s3conn = connection('s3')
    try:
        paginator = s3conn.get_paginator('list_objects_v2')
        for page in paginator.paginate(Bucket=bucket_name):
            if 'Contents' in page:
                objects = [{'Key': obj['Key']} for obj in page['Contents']]
                if objects:
                    s3conn.delete_objects(Bucket=bucket_name, Delete={'Objects': objects})
        s3conn.delete_bucket(Bucket=bucket_name)
        log.info("Deleted S3 bucket '%s'", bucket_name)
    except s3conn.exceptions.ClientError as err:
        if err.response['Error']['Code'] in ('404', 'NoSuchBucket'):
            log.info("S3 bucket '%s' does not exist, nothing to delete", bucket_name)
        else:
            log.warning("Failed to delete S3 bucket '%s': %s", bucket_name, str(err))


def _delete_all_indexes(conn, bucket_name, retries=12, delay=5):
    """
    Delete all indexes of a vector bucket. must be done before the vector bucket
    itself is deleted, since deleting a vector bucket with indexes is not allowed.

    Tolerant of a concurrent background rebuild: DeleteIndex can transiently race
    an in-flight rebuild of the same index and return NoSuchKey/404 while the
    index still exists. We re-list and retry rather than assume success — so a
    genuinely-gone index drops out of the listing (loop ends), while an index
    that only raced is deleted for real once the rebuild settles.

    The same applies when DeleteIndex succeeds: a rebuild that was in flight
    while the table was dropped may still write to it, and the index is listed
    again. So the listing is always checked again after the deletions, and the
    helper returns only when no index is listed.
    """
    for _attempt in range(retries):
        indexes = conn.list_indexes(vectorBucketName=bucket_name)['indexes']
        if not indexes:
            return
        raced = False
        for index in indexes:
            name = index['indexName']
            try:
                conn.delete_index(vectorBucketName=bucket_name, indexName=name)
            except conn.exceptions.ClientError as err:
                code = err.response['Error']['Code']
                if code in ('404', 'NoSuchKey', 'NoSuchIndex'):
                    # raced an in-flight rebuild (or already gone) — re-list to tell
                    # the two apart on the next pass
                    log.info("index '%s' not deletable yet (%s), will re-check",
                             name, code)
                    raced = True
                    continue
                raise
        # when all deletions succeeded, list again immediately (a resurrected
        # index is listed within milliseconds); otherwise wait for the rebuild
        # that raced with the deletion to settle
        if raced:
            time.sleep(delay)
        elif _attempt > 0:
            time.sleep(1)
    # Best-effort: if an index is still listed but keeps refusing deletion
    # (delete_index returns NoSuchKey), it is a phantom from a corrupted or
    # interrupted rebuild that the test cannot remove. Warn rather than fail the
    # test — cleanup is best-effort, like the backing-bucket cleanup above.
    remaining = [i['indexName']
                 for i in conn.list_indexes(vectorBucketName=bucket_name)['indexes']]
    if remaining:
        log.warning("best-effort cleanup: indexes of '%s' still listed after %d "
                    "retries (undeletable phantom?): %s",
                    bucket_name, retries, remaining)


def _delete_vector_bucket(conn, bucket_name):
    """Delete a vector bucket together with all of its indexes"""
    _delete_all_indexes(conn, bucket_name)
    return conn.delete_vector_bucket(vectorBucketName=bucket_name)


def _create_vector_bucket(conn, bucket_name, s3conn=None):
    """
    Create a vector bucket, and its backing bucket. The "s3" connection of the
    owner must be given when it is not the main user
    """
    _ensure_s3_bucket_for_vector_bucket(bucket_name, s3conn)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200


def _delete_vector_bucket_if_exists(conn, bucket_name):
    """
    Best effort deletion of a vector bucket, with its indexes. The vector bucket
    may already be deleted by the test
    """
    try:
        _delete_vector_bucket(conn, bucket_name)
    except conn.exceptions.ClientError as err:
        if err.response['ResponseMetadata']['HTTPStatusCode'] == 404:
            log.info("vector bucket '%s' does not exist, nothing to delete", bucket_name)
        else:
            log.warning("failed to delete vector bucket '%s': %s", bucket_name, str(err))


def _cleanup_vector_bucket(conn, bucket_name, s3conn=None):
    """
    Best effort deletion of a vector bucket and its indexes, plus its separate
    S3 backing bucket when configured. The "s3" connection of the owner must
    be given when it is not the main user.
    """
    _delete_vector_bucket_if_exists(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name, s3conn)

def _vector_bucket_exists(conn, bucket_name):
    """ whether a vector bucket is listed. this does not use the backend of the
    bucket, and works also when the backend does not exist """
    result = conn.list_vector_buckets()
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    return any(b['vectorBucketName'] == bucket_name for b in result['vectorBuckets'])


def _delete_all_vector_buckets(conn, conn2=None):
    """
    Delete all vector buckets of a zone, and of the other zone when its
    connection is given. A backing bucket is shared by the zones, so it is
    deleted only after the vector buckets of both zones are gone.
    """
    bucket_names = []
    for c in filter(None, (conn, conn2)):
        result = c.list_vector_buckets()
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        for bucket in result['vectorBuckets']:
            bucket_name = bucket['vectorBucketName']
            if bucket_name not in bucket_names:
                bucket_names.append(bucket_name)
            try:
                _ = _delete_vector_bucket(c, bucket_name)
            except c.exceptions.ClientError as err:
                log.warning("Failed to delete vector bucket '%s': %s", bucket_name, str(err))

    for bucket_name in bucket_names:
        _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.vector_bucket_test
def test_create_vector_bucket():
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    log.info('create_vector_bucket result: %s', result)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert result['vectorBucketArn'] == 'arn:aws:s3vectors:::bucket/{}'.format(bucket_name)
    # creating a vector bucket with a name that is taken should fail with a conflict
    with pytest.raises(conn.exceptions.ClientError) as exc_info:
        conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 409
    assert exc_info.value.response['Error']['Code'] == 'BucketAlreadyExists'
    # the failed request should not harm the existing vector bucket
    assert _vector_bucket_exists(conn, bucket_name)
    result = conn.get_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    # cleanup
    _delete_all_vector_buckets(conn)


def _break_backend():
    """ point the s3vector backend of the tested zone at a path that cannot be
    created, so that its initialization fails. the backend is restored with
    _restore_backend() """
    set_rgw_config_option('rgw_s3vector_backend', 'local')
    set_rgw_config_option('rgw_s3vector_local_path', '/proc/no-such-s3vector-path')


def _restore_backend():
    """ set the backend options of the tested zone back to the tested ones """
    _configure_backend(get_config_host(), get_config_port(), get_config_cluster())
    # the local path is set back to the one of the tested zone. it is not restored by
    # _configure_backend() above, which sets it only when the local backend is tested
    set_rgw_config_option('rgw_s3vector_local_path',
        _configured_local_path(get_config_port(), get_config_cluster()))


@pytest.mark.vector_bucket_test
def test_create_vector_bucket_backend_failure():
    """A vector bucket should not be created when its backend cannot be used, and
    should be created once the backend is usable again"""
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)

    try:
        _break_backend()
        # the backend cannot be used, so the creation fails
        pytest.raises(conn.exceptions.ClientError, conn.create_vector_bucket,
                      vectorBucketName=bucket_name)

        # the backend is verified before the bucket is created, so the failed request
        # should not leave a bucket behind. listing the buckets does not use the
        # backend, and works while it is broken
        assert not _vector_bucket_exists(conn, bucket_name), \
            "no vector bucket should be created when the backend cannot be used"
    finally:
        _restore_backend()

    # the same request should succeed once the backend can be used
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert _vector_bucket_exists(conn, bucket_name)

    # and the bucket should be fully functional
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName='test-index',
        dataType='float32', dimension=4, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)
    assert not _vector_bucket_exists(conn, bucket_name)


@pytest.mark.vector_bucket_test
def test_vector_bucket_without_backend():
    """A vector bucket whose backend does not exist has no indexes, and should still
    be deleted, so that it does not stay around forever"""
    if not has_backing_bucket():
        pytest.skip("the backend of the bucket can be removed only when it is a bucket")

    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    index_name = 'test-index'
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=4, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # remove the bucket holding the data of the vector bucket
    _delete_s3_bucket_for_vector_bucket(bucket_name)

    # a vector bucket with no backend has no indexes
    result = conn.list_indexes(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['indexes']) == 0

    # and an index of such a bucket cannot be deleted, since it does not exist
    with pytest.raises(conn.exceptions.ClientError) as exc_info:
        conn.delete_index(vectorBucketName=bucket_name, indexName=index_name)
    assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 404

    # the metadata of the bucket should be deleted, even without a backend
    result = conn.delete_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert not _vector_bucket_exists(conn, bucket_name), \
        "a vector bucket with no backend should be deleted"


@pytest.mark.vector_bucket_test
@pytest.mark.parametrize('use_s3_bucket', [False, True])
@pytest.mark.parametrize('owner_type', ['user', 'account', 'tenant_account'])
def test_vector_bucket_storage_mode(use_s3_bucket, owner_type):
    """Storage choice survives config changes and same-name buckets stay isolated."""
    if get_s3vector_backend() != 'rgw' or get_config_host2():
        pytest.skip("requires the RGW backend in a single zone")

    if owner_type == 'user':
        conn = connection()
        s3conn = connection('s3')
    else:
        tenant = gen_tenant_name() if owner_type == 'tenant_account' else None
        conn = another_account_user(tenant=tenant)
        s3conn = conn.s3
    bucket_name = gen_bucket_name()
    index_name = 'test-index'
    vector_created = False
    s3_created = False
    index_created = False
    option = 'rgw_s3vector_data_s3_bucket'
    try:
        if not use_s3_bucket:
            # A failed creation must not pin a session to the discarded default.
            set_rgw_config_option(option, 'true')
            with pytest.raises(conn.exceptions.ClientError):
                conn.create_vector_bucket(vectorBucketName=bucket_name)
            assert not _vector_bucket_exists(conn, bucket_name)
        set_rgw_config_option(option, str(use_s3_bucket).lower())
        if use_s3_bucket:
            _create_s3bucket(s3conn, bucket_name)
            s3_created = True
        conn.create_vector_bucket(vectorBucketName=bucket_name)
        vector_created = True
        if not use_s3_bucket:
            with pytest.raises(s3conn.exceptions.ClientError) as exc_info:
                s3conn.head_bucket(Bucket=bucket_name)
            assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 404
            _create_s3bucket(s3conn, bucket_name)
            s3_created = True
        s3conn.put_object(Bucket=bucket_name, Key='probe', Body=b's3 data')

        conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                          dataType='float32', dimension=4, distanceMetric='euclidean')
        index_created = True
        # Both short-lived index sessions and cached vector sessions must continue
        # to use the bucket attribute after the creation default changes.
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                         vectors=generate_vectors(3, 4))
        set_rgw_config_option(option, str(not use_s3_bucket).lower())
        result = conn.list_indexes(vectorBucketName=bucket_name)
        assert [i['indexName'] for i in result['indexes']] == [index_name]
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                         vectors=generate_vectors(3, 4))
        result = conn.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                    queryVector=generate_data(4, 0), topK=3)
        assert len(result['vectors']) == 3
        keys = {o['Key'] for o in s3conn.list_objects_v2(Bucket=bucket_name).get('Contents', [])}
        if use_s3_bucket:
            assert keys - {'probe'}
            if owner_type != 'user':
                assert all(key.startswith(conn.account_id + '/')
                           for key in keys - {'probe'})
        else:
            assert keys == {'probe'}
            s3conn.delete_object(Bucket=bucket_name, Key='probe')
            s3conn.delete_bucket(Bucket=bucket_name)
            s3_created = False
            result = conn.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                        queryVector=generate_data(4, 0), topK=3)
            assert len(result['vectors']) == 3
    finally:
        try:
            if index_created:
                conn.delete_index(vectorBucketName=bucket_name, indexName=index_name)
            if vector_created:
                conn.delete_vector_bucket(vectorBucketName=bucket_name)
            if s3_created:
                for page in s3conn.get_paginator('list_objects_v2').paginate(Bucket=bucket_name):
                    objects = [{'Key': obj['Key']} for obj in page.get('Contents', [])]
                    if objects:
                        s3conn.delete_objects(Bucket=bucket_name, Delete={'Objects': objects})
                s3conn.delete_bucket(Bucket=bucket_name)
        finally:
            set_rgw_config_option(
                option, str(get_s3vector_data_s3_bucket()).lower())


@pytest.mark.vector_bucket_test
def test_get_vector_bucket():
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    bucket_arn = result['vectorBucketArn']
    result = conn.get_vector_bucket(vectorBucketName=bucket_name)
    log.info("get_vector_buckets result: %s", result)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert result['vectorBucket']['vectorBucketName'] == bucket_name
    assert result['vectorBucket']['vectorBucketArn'] == bucket_arn
    # creationTime must be a timestamp (seconds since the epoch on the wire), not a string
    assert result['vectorBucket']['creationTime'] > datetime.now(timezone.utc) - timedelta(days=1), "creationTime should be within the last day"
    result = conn.get_vector_bucket(vectorBucketArn=bucket_arn)
    log.info("get_vector_buckets result: %s", result)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    invalid_name = bucket_name + '-invalid'
    pytest.raises(conn.exceptions.ClientError, conn.get_vector_bucket, vectorBucketName=invalid_name)
    # cleanup
    _delete_all_vector_buckets(conn)


@pytest.mark.vector_bucket_test
@pytest.mark.parametrize('delete_first', ['vector', 's3'])
@pytest.mark.parametrize('owner_type', ['user', 'account', 'tenant_account'])
def test_vector_bucket_shared_instance_namespace(delete_first, owner_type):
    """Same-name buckets share instance storage, but resolve and delete independently."""
    if owner_type == 'user':
        conn = connection()
        s3conn = connection('s3')
    else:
        tenant = gen_tenant_name() if owner_type == 'tenant_account' else None
        conn = another_account_user(tenant=tenant)
        s3conn = conn.s3
    bucket_name = gen_bucket_name()
    s3_namespace = getattr(conn, 'tenant', None) or ''
    vector_namespace = getattr(conn, 'account_id', s3_namespace)
    s3_name = f'{s3_namespace}/{bucket_name}' if s3_namespace else bucket_name
    vector_name = (f'{vector_namespace}/{bucket_name}'
                   if vector_namespace else bucket_name)
    # --tenant qualifies a user ID; bucket-only commands use namespace/name.
    s3_args = ['--bucket', s3_name]
    vector_args = ['--bucket', vector_name]
    vector_created = False
    s3_created = False

    def admin_json(args):
        # Keep startup warnings on stderr out of the JSON response on stdout.
        out, ret = admin(args, stderr=None)
        assert ret == 0, out
        return json.loads(out)

    def metadata_get(key):
        return admin_json(['metadata', 'get', key])['data']

    try:
        _create_s3bucket(s3conn, bucket_name)
        s3_created = True
        result = conn.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        vector_created = True

        s3_entry = metadata_get(f'bucket:{s3_name}')
        vector_entry = metadata_get(f'vectorbucket:{vector_name}')
        assert s3_entry['bucket']['tenant'] == s3_namespace
        assert vector_entry['bucket']['tenant'] == vector_namespace
        s3_id = s3_entry['bucket']['bucket_id']
        vector_id = vector_entry['bucket']['bucket_id']
        assert s3_id != vector_id
        s3_key = f'{s3_name}:{s3_id}'
        vector_key = f'{vector_name}:{vector_id}'

        # These calls use the common bucket controller, including for the vector
        # instance. Name-only lookup must still resolve the S3 entrypoint.
        vector_index = ('Normal' if get_s3vector_backend() == 'rgw' and
                        not has_backing_bucket() else 'Indexless')
        for bucket_id, index_type, bucket_args in (
                (s3_id, 'Normal', s3_args),
                (vector_id, vector_index, vector_args)):
            result = admin_json(['bucket', 'layout'] + bucket_args +
                                ['--bucket-id', bucket_id])
            layout = result['layout']['current_index']['layout']
            assert layout['type'] == index_type
        result = admin_json(['bucket', 'stats'] + s3_args)
        assert result['id'] == s3_id

        # Both types use one instance metadata section. Metadata sync skips
        # vector instances when applying the decoded metadata on the peer.
        keys = admin_json(['metadata', 'list', 'bucket.instance'])
        assert s3_key in keys
        assert vector_key in keys
        for key in (s3_key, vector_key):
            metadata_get(f'bucket.instance:{key}')

        # A local metadata update must preserve the vector layout and initialize
        # its native index, while remaining valid for indexless storage too.
        # the vector instance is local to the zone, so the update is legitimate on
        # a non-master zone as well, where it has to be confirmed
        vector_metadata_key = f'bucket.instance:{vector_key}'
        vector_metadata = admin_json(['metadata', 'get', vector_metadata_key])
        s3_metadata = metadata_get(f'bucket.instance:{s3_key}')
        with tempfile.NamedTemporaryFile(mode='w+') as metadata_file:
            json.dump(vector_metadata, metadata_file)
            metadata_file.flush()
            out, ret = admin(['metadata', 'put', vector_metadata_key,
                              '--infile', metadata_file.name,
                              '--yes-i-really-mean-it'])
            assert ret == 0, out
        assert metadata_get(vector_metadata_key) == vector_metadata['data']
        # the S3 instance of the same name is not touched by the update
        assert metadata_get(f'bucket.instance:{s3_key}') == s3_metadata

        if delete_first == 'vector':
            # A vector bucket deletion must leave S3 objects untouched.
            s3conn.put_object(Bucket=bucket_name, Key='probe', Body=b's3 data')
            conn.delete_vector_bucket(vectorBucketName=bucket_name)
            vector_created = False
            obj = s3conn.get_object(Bucket=bucket_name, Key='probe')
            try:
                assert obj['Body'].read() == b's3 data'
            finally:
                obj['Body'].close()
            s3conn.delete_object(Bucket=bucket_name, Key='probe')
            metadata_get(f'bucket.instance:{s3_key}')
            _, ret = admin(['metadata', 'get', f'bucket.instance:{vector_key}'])
            assert ret != 0
            _, ret = admin(['bucket', 'layout'] + vector_args +
                           ['--bucket-id', vector_id])
            assert ret != 0

            # Reusing the vector bucket name allocates another instance id.
            conn.create_vector_bucket(vectorBucketName=bucket_name)
            vector_created = True
            new_entry = metadata_get(f'vectorbucket:{vector_name}')
            assert new_entry['bucket']['bucket_id'] not in (s3_id, vector_id)
            assert metadata_get(f'bucket:{s3_name}')['bucket']['bucket_id'] == s3_id
        else:
            s3conn.delete_bucket(Bucket=bucket_name)
            s3_created = False
            assert _vector_bucket_exists(conn, bucket_name)
            metadata_get(f'bucket.instance:{vector_key}')
            _, ret = admin(['metadata', 'get', f'bucket:{s3_name}'])
            assert ret != 0
            # Restore the backing bucket so the RGW backend can clean up normally.
            _create_s3bucket(s3conn, bucket_name)
            s3_created = True
    finally:
        if vector_created:
            try:
                conn.delete_vector_bucket(vectorBucketName=bucket_name)
            except conn.exceptions.ClientError as err:
                log.warning("failed to delete vector bucket '%s': %s", bucket_name, err)
        if s3_created:
            s3conn.delete_object(Bucket=bucket_name, Key='probe')
            s3conn.delete_bucket(Bucket=bucket_name)


def _admin_json(args, cluster=None):
    """ the JSON output of a "radosgw-admin" command. the startup warnings on
    stderr are kept out of the JSON on stdout """
    out, ret = admin(args, cluster=cluster, stderr=None)
    assert ret == 0, out
    return json.loads(out)


def _instance_keys(bucket_name):
    """ the instance metadata keys of a vector bucket of the main user, and of
    the S3 bucket of the same name when it exists """
    vector_id = _admin_json(['metadata', 'get', f'vectorbucket:{bucket_name}'])['data']['bucket']['bucket_id']
    keys = [f'{bucket_name}:{vector_id}']
    out, ret = admin(['metadata', 'get', f'bucket:{bucket_name}'], stderr=None)
    if ret == 0:
        s3_id = json.loads(out)['data']['bucket']['bucket_id']
        keys.append(f'{bucket_name}:{s3_id}')
    return keys


@pytest.mark.vector_bucket_test
def test_vector_bucket_not_stale_instance():
    """ the stale instances of resharding are told apart by their S3 entrypoint,
    which a vector bucket does not have. a vector bucket is listed with the S3
    instances, but must not be reported as stale, and must survive the deletion
    of the stale instances """
    conn = connection()
    s3conn = connection('s3')
    bucket_name = gen_bucket_name()
    index_name = 'test-index'
    dimension = 4
    # an S3 bucket of the same name has a different instance id. with a
    # separate backing bucket it is also the backing bucket of the vector bucket
    _create_s3bucket(s3conn, bucket_name)
    try:
        result = conn.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                   dataType='float32', dimension=dimension,
                                   distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        vectors = generate_vectors(3, dimension)
        result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                  vectors=vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        vector_key, s3_key = _instance_keys(bucket_name)
        keys = _admin_json(['metadata', 'list', 'bucket.instance'])
        assert vector_key in keys
        assert s3_key in keys

        # the listing has to be confirmed where resharding is disabled, i.e. in
        # a multisite configuration
        stale = _admin_json(['reshard', 'stale-instances', 'list',
                             '--yes-i-really-mean-it'])
        assert vector_key not in stale, f'vector bucket instance reported as stale: {stale}'
        assert s3_key not in stale, f'S3 bucket instance reported as stale: {stale}'

        # the deletion is refused where resharding is disabled, i.e. in a
        # multisite configuration. where it runs, it must leave the vector
        # bucket alone
        out, ret = admin(['reshard', 'stale-instances', 'delete'], stderr=None)
        if ret == 0:
            deleted = [d['bucket_instance'] for d in json.loads(out)]
            assert vector_key not in deleted, f'vector bucket instance deleted: {deleted}'
            assert s3_key not in deleted, f'S3 bucket instance deleted: {deleted}'
        else:
            log.info("stale instances are not deleted: %s", out)

        # the vector bucket, its index and its vectors are intact
        _admin_json(['metadata', 'get', f'bucket.instance:{vector_key}'])
        result = conn.list_indexes(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert index_name in [i['indexName'] for i in result['indexes']]
        result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                  keys=[v['key'] for v in vectors])
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert len(result['vectors']) == len(vectors)
    finally:
        _delete_vector_bucket_if_exists(conn, bucket_name)
        s3conn.delete_bucket(Bucket=bucket_name)


@pytest.mark.vector_bucket_test
def test_vector_bucket_instance_metadata_rm():
    """ "metadata rm bucket.instance:<key>" deletes the instance of a vector
    bucket. S3 instances are left to the bilog trimming of each zone, but vector
    instances are local to the zone, and nothing else removes them. the S3
    bucket of the same name is not affected """
    conn = connection()
    s3conn = connection('s3')
    bucket_name = gen_bucket_name()
    _create_s3bucket(s3conn, bucket_name)
    try:
        result = conn.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        vector_key, s3_key = _instance_keys(bucket_name)
        keys = _admin_json(['metadata', 'list', 'bucket.instance'])
        assert vector_key in keys
        assert s3_key in keys

        # the vector instance is local to the zone, so the removal is legitimate
        # on a non-master zone as well, where it has to be confirmed
        out, ret = admin(['metadata', 'rm', f'bucket.instance:{vector_key}',
                          '--yes-i-really-mean-it'], stderr=None)
        assert ret == 0, out
        keys = _admin_json(['metadata', 'list', 'bucket.instance'])
        assert vector_key not in keys, f'vector bucket instance still listed: {keys}'
        out, ret = admin(['metadata', 'get', f'bucket.instance:{vector_key}'], stderr=None)
        assert ret != 0, f'vector bucket instance still exists: {out}'
        # a missing instance is reported, as for any metadata key
        out, ret = admin(['metadata', 'rm', f'bucket.instance:{vector_key}',
                          '--yes-i-really-mean-it'], stderr=None)
        assert ret != 0, f'removing a missing vector bucket instance succeeded: {out}'

        # the S3 bucket of the same name is intact
        assert s3_key in keys
        _admin_json(['metadata', 'get', f'bucket.instance:{s3_key}'])
        s3conn.put_object(Bucket=bucket_name, Key='probe', Body=b'probe')
        s3conn.delete_object(Bucket=bucket_name, Key='probe')
    finally:
        # without its instance the vector bucket cannot be deleted through the
        # API any more, so its entrypoint is dropped directly
        _delete_vector_bucket_if_exists(conn, bucket_name)
        admin(['metadata', 'rm', f'vectorbucket:{bucket_name}',
               '--yes-i-really-mean-it'], stderr=None)
        s3conn.delete_bucket(Bucket=bucket_name)


@pytest.mark.vector_bucket_test
def test_delete_vector_bucket():
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.get_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.delete_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    _delete_s3_bucket_for_vector_bucket(bucket_name)
    pytest.raises(conn.exceptions.ClientError, conn.get_vector_bucket, vectorBucketName=bucket_name)
    pytest.raises(conn.exceptions.ClientError, conn.delete_vector_bucket, vectorBucketName=bucket_name)
    result = conn.list_vector_buckets()
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    # note that vector buckets of other tests, or of previous runs, may still exist
    assert bucket_name not in [b['vectorBucketName'] for b in result['vectorBuckets']]
    # cleanup
    _delete_all_vector_buckets(conn)


@pytest.mark.vector_bucket_test
def test_delete_vector_bucket_with_indexes():
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name, dataType='float32', dimension=128, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    # deleting a vector bucket which still has indexes should fail with a conflict
    with pytest.raises(conn.exceptions.ClientError) as exc_info:
        conn.delete_vector_bucket(vectorBucketName=bucket_name)
    assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 409
    assert exc_info.value.response['Error']['Code'] == 'BucketNotEmpty'
    # the vector bucket and its index should still exist
    result = conn.get_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.get_index(vectorBucketName=bucket_name, indexName=index_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    # once the index is deleted, the vector bucket could be deleted
    result = conn.delete_index(vectorBucketName=bucket_name, indexName=index_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.delete_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    _delete_s3_bucket_for_vector_bucket(bucket_name)
    # cleanup
    _delete_all_vector_buckets(conn)


@pytest.mark.vector_bucket_test
def test_list_vector_buckets():
    conn = connection()
    bucket_name1 = gen_bucket_name()
    bucket_name2 = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name1)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name1)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    _ensure_s3_bucket_for_vector_bucket(bucket_name2)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name2)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.list_vector_buckets()
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info("list_vector_buckets result: %s", result)
    bucket_names = [b['vectorBucketName'] for b in result['vectorBuckets']]
    assert bucket_name1 in bucket_names
    assert bucket_name2 in bucket_names
    for b in result['vectorBuckets']:
        # creationTime must be a timestamp (seconds since the epoch on the wire), not a string
        assert b['creationTime'] > datetime.now(timezone.utc) - timedelta(days=1), "creationTime should be within the last day"
    # list vector buckets with a prefix.
    # bucket_name3 sorts after the prefix range, and bucket_name4 is named exactly
    # like the prefix, which is the edge of the range the listing starts from
    prefix = 'kaboom' + run_prefix
    bucket_name3 = 'other' + run_prefix + '-1'
    bucket_name4 = prefix
    for bucket_name in (bucket_name3, bucket_name4):
        _ensure_s3_bucket_for_vector_bucket(bucket_name)
        result = conn.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.list_vector_buckets(prefix=prefix)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info("list_vector_buckets with prefix result: %s", result)
    bucket_names = [b['vectorBucketName'] for b in result['vectorBuckets']]
    assert bucket_name1 in bucket_names
    assert bucket_name2 in bucket_names
    assert bucket_name4 in bucket_names
    assert bucket_name3 not in bucket_names
    # a prefix that matches no bucket returns an empty list
    result = conn.list_vector_buckets(prefix=prefix + '-no-such-bucket')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectorBuckets']) == 0
    # cleanup
    _delete_all_vector_buckets(conn)


@pytest.mark.multisite_test
def test_vector_buckets_not_synced():
    """Test that vector buckets are not synced between the zones of a zonegroup."""
    conn = connection()
    conn2 = connection2()
    if not conn2:
        pytest.skip("skipping test_vector_buckets_not_synced since second connection is not configured")

    # the backing buckets are S3 buckets, and must exist in the zone in
    # which their vector bucket is used
    bucket_name1 = gen_bucket_name()
    bucket_name2 = gen_bucket_name()
    s3conn2 = connection2('s3')
    _ensure_s3_bucket_for_vector_bucket(bucket_name1)
    _ensure_s3_bucket_for_vector_bucket(bucket_name1, s3conn2)
    _ensure_s3_bucket_for_vector_bucket(bucket_name2, s3conn2)

    # create a vector bucket from each connection
    result = conn.create_vector_bucket(vectorBucketName=bucket_name1)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn2.create_vector_bucket(vectorBucketName=bucket_name2)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    time.sleep(5)

    # each zone sees only the vector buckets that were created in it
    result = conn.list_vector_buckets()
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info("list_vector_buckets result: %s", result)
    bucket_names = [b['vectorBucketName'] for b in result['vectorBuckets']]
    assert bucket_name1 in bucket_names
    assert bucket_name2 not in bucket_names

    result = conn2.list_vector_buckets()
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info("list_vector_buckets from conn2 result: %s", result)
    bucket_names = [b['vectorBucketName'] for b in result['vectorBuckets']]
    assert bucket_name2 in bucket_names
    assert bucket_name1 not in bucket_names

    # a vector bucket of the other zone cannot be used
    pytest.raises(conn.exceptions.ClientError, conn.get_vector_bucket, vectorBucketName=bucket_name2)
    pytest.raises(conn2.exceptions.ClientError, conn2.get_vector_bucket, vectorBucketName=bucket_name1)

    # the same name may be used for a different vector bucket in the other zone
    result = conn2.create_vector_bucket(vectorBucketName=bucket_name1)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    time.sleep(5)

    # deleting it in one zone does not affect the other
    result = conn2.delete_vector_bucket(vectorBucketName=bucket_name1)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    time.sleep(5)
    result = conn.get_vector_bucket(vectorBucketName=bucket_name1)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # cleanup
    _delete_all_vector_buckets(conn, conn2)


@pytest.mark.multisite_test
def test_vector_data_not_synced():
    """Test that a vector bucket of the same name in another zone is a different
    bucket, holding its own vectors."""
    conn = connection()
    conn2 = connection2()
    if not conn2:
        pytest.skip("skipping test_vector_data_not_synced since second connection is not configured")

    dimension = 4
    index_name = 'test-index'
    bucket_name = gen_bucket_name()
    # the backing bucket must exist in both zones. data sync is forbidden for the
    # entire zonegroup during the run, so each zone holds its own objects
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    _ensure_s3_bucket_for_vector_bucket(bucket_name, connection2('s3'))

    # the same vector bucket and index are created in both zones
    for c in (conn, conn2):
        result = c.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        result = c.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                dataType='float32', dimension=dimension,
                                distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # vectors are written only in the first zone
    num_vectors = 5
    vectors = generate_vectors(num_vectors, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    time.sleep(5)

    # the first zone has them
    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == num_vectors

    # and the second zone has none
    result = conn2.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info("list_vectors from conn2 result: %s", result)
    assert len(result['vectors']) == 0
    result = conn2.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                               keys=[v['key'] for v in vectors])
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == 0
    result = conn2.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                 queryVector=generate_data(dimension, 0), topK=num_vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == 0

    # cleanup
    for c in (conn2, conn):
        _ = _delete_vector_bucket(c, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.multisite_test
def test_vector_bucket_survives_bilog_autotrim():
    """ the automated trimming of the bucket index logs removes the instances of
    buckets that are deleted: no peer zone syncs them, and they have no
    entrypoint. a vector bucket is never synced and has no S3 entrypoint, and
    must be left alone by the trimming """
    conn = connection()
    conn2 = connection2()
    if not conn2:
        pytest.skip("skipping test_vector_bucket_survives_bilog_autotrim since second connection is not configured")

    dimension = 4
    index_name = 'test-index'
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    try:
        result = conn.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                   dataType='float32', dimension=dimension,
                                   distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        vectors = generate_vectors(3, dimension)
        result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                  vectors=vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        vector_key = _instance_keys(bucket_name)[0]
        # the instance is listed with the S3 instances, which the trim walks
        assert vector_key in _admin_json(['metadata', 'list', 'bucket.instance'])

        # the zone holding the vector bucket finds no peer syncing it. the other
        # zone has nothing of it, and is not trimmed: in teuthology, its keyring
        # is not installed on the node running the tests
        out, ret = admin(['bilog', 'autotrim'])
        assert ret == 0, out

        # the vector bucket, its index and its vectors are intact
        _admin_json(['metadata', 'get', f'bucket.instance:{vector_key}'])
        result = conn.get_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        result = conn.list_indexes(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert index_name in [i['indexName'] for i in result['indexes']]
        result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                  keys=[v['key'] for v in vectors])
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert len(result['vectors']) == len(vectors)
    finally:
        _delete_vector_bucket_if_exists(conn, bucket_name)
        _delete_s3_bucket_for_vector_bucket(bucket_name)


def _create_s3bucket(s3conn, bucket_name):
    try:
        result = s3conn.create_bucket(Bucket=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    except s3conn.exceptions.ClientError as err:
        log.warning("s3 bucket creation failed with: %s", str(err))
        assert err.response['ResponseMetadata']['HTTPStatusCode'] == 500


@pytest.mark.vector_bucket_test
def test_vector_buckets_creation_with_buckets():
    conn = connection()
    s3conn = connection('s3')
    bucket_name1 = gen_bucket_name()
    # create vector bucket
    _ensure_s3_bucket_for_vector_bucket(bucket_name1)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name1)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    # create s3 bucket with the same name
    _create_s3bucket(s3conn, bucket_name1)
    # create another s3 bucket
    bucket_name2 = gen_bucket_name()
    _create_s3bucket(s3conn, bucket_name2)
    # list vector buckets and verify only one bucket there
    result = conn.list_vector_buckets()
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info("list_vector_buckets result: %s", result)
    vector_bucket_names = [b['vectorBucketName'] for b in result['vectorBuckets']]
    assert bucket_name1 in vector_bucket_names
    assert bucket_name2 not in vector_bucket_names
    # list s3 buckets and verify both bucket there
    result = s3conn.list_buckets()
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info("list_buckets result: %s", result)
    s3_bucket_names = [b['Name'] for b in result['Buckets']]
    assert bucket_name1 in s3_bucket_names
    assert bucket_name2 in s3_bucket_names
    # now try to create a vector bucket with a name that already exists as an s3 bucket
    _ensure_s3_bucket_for_vector_bucket(bucket_name2)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name2)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    # list vector buckets and verify both bucket there
    result = conn.list_vector_buckets()
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info("list_vector_buckets result: %s", result)
    vector_bucket_names = [b['vectorBucketName'] for b in result['vectorBuckets']]
    assert bucket_name1 in vector_bucket_names
    assert bucket_name2 in vector_bucket_names
    # cleanup
    _delete_all_vector_buckets(conn)


@pytest.mark.vector_bucket_test
def test_vector_buckets_deletion_with_buckets():
    conn = connection()
    s3conn = connection('s3')
    bucket_name1 = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name1)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name1)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    # create s3 bucket with the same name
    _create_s3bucket(s3conn, bucket_name1)

    # verify vector bucket exists (via get and list)
    result = conn.get_vector_bucket(vectorBucketName=bucket_name1)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.list_vector_buckets()
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info("list_vector_buckets result: %s", result)
    vector_bucket_names = [b['vectorBucketName'] for b in result['vectorBuckets']]
    assert bucket_name1 in vector_bucket_names
    # verify s3 bucket exists (via get and list)
    result = s3conn.head_bucket(Bucket=bucket_name1)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = s3conn.list_buckets()
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info("list_buckets result: %s", result)
    bucket_names = [b['Name'] for b in result['Buckets']]
    assert bucket_name1 in bucket_names


    # delete vector bucket
    result = conn.delete_vector_bucket(vectorBucketName=bucket_name1)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    # verify vector bucket is not there (via get and list)
    pytest.raises(conn.exceptions.ClientError, conn.get_vector_bucket, vectorBucketName=bucket_name1)
    # verify s3 bucket still exists
    result = s3conn.head_bucket(Bucket=bucket_name1)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = s3conn.list_buckets()
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info("list_buckets result: %s", result)
    s3_bucket_names = [b['Name'] for b in result['Buckets']]
    assert bucket_name1 in s3_bucket_names
    # create another vector bucket
    bucket_name2 = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name2)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name2)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    # and an s3 bucket with the same name
    _create_s3bucket(s3conn, bucket_name2)
    # delete the s3 bucket: for RGW backend, empty it first (LanceDB data files);
    # for local backend, the bucket is empty since LanceDB uses local filesystem.
    if has_backing_bucket():
        paginator = s3conn.get_paginator('list_objects_v2')
        for page in paginator.paginate(Bucket=bucket_name2):
            if 'Contents' in page:
                objects = [{'Key': obj['Key']} for obj in page['Contents']]
                if objects:
                    s3conn.delete_objects(Bucket=bucket_name2, Delete={'Objects': objects})
    s3conn.delete_bucket(Bucket=bucket_name2)
    # verify s3 bucket is not there
    pytest.raises(s3conn.exceptions.ClientError, s3conn.head_bucket, Bucket=bucket_name2)
    # verify vector bucket still exists (via get and list)
    result = conn.get_vector_bucket(vectorBucketName=bucket_name2)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.list_vector_buckets()
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info("list_vector_buckets result: %s", result)
    vector_bucket_names = [b['vectorBucketName'] for b in result['vectorBuckets']]
    assert bucket_name2 in vector_bucket_names
    # cleanup: recreate the backing bucket, so that the vector bucket can be deleted
    # TODO: remove this once this is merged: https://github.com/ceph/ceph/pull/71377
    _ensure_s3_bucket_for_vector_bucket(bucket_name2)
    _delete_all_vector_buckets(conn)


@pytest.mark.index_test
def test_create_index():
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name, dataType='float32', dimension=128, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert result['indexArn'] == 'arn:aws:s3vectors:::bucket/{}/index/{}'.format(bucket_name, index_name)
    # create with same name should fail with ConflictException
    with pytest.raises(conn.exceptions.ClientError) as exc_info:
        conn.create_index(vectorBucketName=bucket_name, indexName=index_name, dataType='float32', dimension=128, distanceMetric='euclidean')
    assert exc_info.value.response['Error']['Code'] == 'BucketAlreadyExists'
    # create an index on bucket that does not exist
    invalid_bucket_name = bucket_name + '-invalid'
    pytest.raises(conn.exceptions.ClientError, conn.create_index, vectorBucketName=invalid_bucket_name, indexName=index_name, dataType='float32', dimension=128, distanceMetric='euclidean')
    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.index_test
def test_create_index_invalid_filterable_keys():
    """Test that invalid filterable metadata key names fail with ValidationException."""
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    common = dict(vectorBucketName=bucket_name, dataType='float32', dimension=4, distanceMetric='euclidean')

    # duplicate field names
    assert_create_index_validation_error(conn,
        'metadataConfiguration.filterableMetadataKeys[1].name',
        indexName='dup-fields',
        metadataConfiguration={'filterableMetadataKeys': [
            {'name': 'genre'}, {'name': 'genre'}
        ]}, **common)

    # duplicate field names, even when the declarations differ
    assert_create_index_validation_error(conn,
        'metadataConfiguration.filterableMetadataKeys[1].name',
        indexName='dup-fields-diff-type',
        metadataConfiguration={'filterableMetadataKeys': [
            {'name': 'year', 'type': 'Number'}, {'name': 'year', 'type': 'String'}
        ]}, **common)

    # duplicate non-filterable field names
    assert_create_index_validation_error(conn,
        'metadataConfiguration.nonFilterableMetadataKeys[2]',
        indexName='dup-nonfilterable',
        metadataConfiguration={'nonFilterableMetadataKeys': [
            'genre', 'year', 'genre'
        ]}, **common)

    # filterable key name starting with underscore
    assert_create_index_validation_error(conn,
        'metadataConfiguration.filterableMetadataKeys[0].name',
        indexName='underscore-key',
        metadataConfiguration={'filterableMetadataKeys': [
            {'name': '_internal'}
        ]}, **common)

    # the internal columns are all underscore prefixed, so the unprefixed
    # names are just regular metadata keys
    assert_create_index_validation_error(conn,
        'metadataConfiguration.filterableMetadataKeys[0].name',
        indexName='underscore-reserved-key',
        metadataConfiguration={'filterableMetadataKeys': [
            {'name': '_key'}
        ]}, **common)

    # non-filterable key name starting with underscore
    assert_create_index_validation_error(conn,
        'metadataConfiguration.nonFilterableMetadataKeys[1]',
        indexName='underscore-nonfilterable',
        metadataConfiguration={'nonFilterableMetadataKeys': [
            'genre', '_metadata'
        ]}, **common)

    # filterable key name with a '.'
    assert_create_index_validation_error(conn,
        'metadataConfiguration.filterableMetadataKeys[0].name',
        indexName='dot-filterable',
        metadataConfiguration={'filterableMetadataKeys': [
            {'name': 'a.b'}
        ]}, **common)

    # non-filterable key name with a '.'
    assert_create_index_validation_error(conn,
        'metadataConfiguration.nonFilterableMetadataKeys[0]',
        indexName='dot-nonfilterable',
        metadataConfiguration={'nonFilterableMetadataKeys': ['a.b']}, **common)

    # key names longer than 63 characters
    assert_create_index_validation_error(conn,
        'metadataConfiguration.filterableMetadataKeys[0].name',
        indexName='long-filterable',
        metadataConfiguration={'filterableMetadataKeys': [
            {'name': 'k'*64}
        ]}, **common)
    assert_create_index_validation_error(conn,
        'metadataConfiguration.nonFilterableMetadataKeys[0]',
        indexName='long-nonfilterable',
        metadataConfiguration={'nonFilterableMetadataKeys': ['k'*64]}, **common)

    # exactly 63 characters is allowed
    result = conn.create_index(indexName='max-length-keys',
        metadataConfiguration={
            'nonFilterableMetadataKeys': ['n'*63],
            'filterableMetadataKeys': [{'name': 'f'*63}]
        }, **common)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # the internal columns are all underscore prefixed, so the unprefixed names
    # are ordinary metadata keys and are accepted
    result = conn.create_index(indexName='unreserved-names',
        metadataConfiguration={
            'nonFilterableMetadataKeys': ['metadata'],
            'filterableMetadataKeys': [{'name': 'key'}, {'name': 'data'}]
        }, **common)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # overlap between filterable and non-filterable keys
    assert_create_index_validation_error(conn,
        'metadataConfiguration.filterableMetadataKeys[0].name',
        indexName='overlap-keys',
        metadataConfiguration={
            'nonFilterableMetadataKeys': ['genre', 'year'],
            'filterableMetadataKeys': [{'name': 'genre'}]
        }, **common)

    # up to 10 filterable keys are allowed
    result = conn.create_index(indexName='max-filterable',
        metadataConfiguration={'filterableMetadataKeys': [
            {'name': f'key-{i}'} for i in range(10)
        ]}, **common)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # more than 10 filterable keys are rejected
    assert_create_index_validation_error(conn,
        'metadataConfiguration.filterableMetadataKeys',
        indexName='too-many-filterable',
        metadataConfiguration={'filterableMetadataKeys': [
            {'name': f'key-{i}'} for i in range(11)
        ]}, **common)

    # up to 10 non-filterable keys are allowed
    result = conn.create_index(indexName='max-nonfilterable',
        metadataConfiguration={'nonFilterableMetadataKeys': [
            f'key-{i}' for i in range(10)
        ]}, **common)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # more than 10 non-filterable keys are rejected
    assert_create_index_validation_error(conn,
        'metadataConfiguration.nonFilterableMetadataKeys',
        indexName='too-many-nonfilterable',
        metadataConfiguration={'nonFilterableMetadataKeys': [
            f'key-{i}' for i in range(11)
        ]}, **common)

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.index_test
def test_get_index():
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 128
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name, dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    index_arn = result['indexArn']
    result = conn.get_index(vectorBucketName=bucket_name, indexName=index_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.get_index(indexArn=index_arn)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info('get_index result: %s', result)
    assert result["index"]["dimension"] == dimension
    assert result["index"]["indexName"] == index_name
    assert result["index"]['indexArn'] == 'arn:aws:s3vectors:::bucket/{}/index/{}'.format(bucket_name, index_name)
    assert result["index"]["creationTime"] > datetime.now(timezone.utc) - timedelta(days=1), "creationTime should be within the last day"
    assert result["index"]["distanceMetric"] == "euclidean"
    # get an index from bucket that does not exist
    invalid_bucket_name = bucket_name + '-invalid'
    pytest.raises(conn.exceptions.ClientError, conn.get_index, vectorBucketName=invalid_bucket_name, indexName=index_name)
    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.index_test
def test_non_filterable_metadata_keys():
    """Test that nonFilterableMetadataKeys is stored on CreateIndex and returned on GetIndex."""
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    nonfilterable_keys = ['key1', 'key2', 'key3']
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=128, distanceMetric='euclidean',
        metadataConfiguration={'nonFilterableMetadataKeys': nonfilterable_keys})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    result = conn.get_index(vectorBucketName=bucket_name, indexName=index_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    returned_keys = result['index']['metadataConfiguration']['nonFilterableMetadataKeys']
    assert set(returned_keys) == set(nonfilterable_keys), \
        f"expected {nonfilterable_keys} but got {returned_keys}"

    # create index without nonFilterableMetadataKeys
    index_name2 = 'test-index2'
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name2,
        dataType='float32', dimension=64, distanceMetric='cosine')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    result = conn.get_index(vectorBucketName=bucket_name, indexName=index_name2)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    returned_keys = result['index']['metadataConfiguration']['nonFilterableMetadataKeys']
    assert returned_keys == [], f"expected empty list but got {returned_keys}"

    log.info('test_non_filterable_metadata_keys: verified nonFilterableMetadataKeys round-trip')

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.index_test
def test_filterable_metadata_keys():
    """Test filterableMetadataKeys: store on CreateIndex, retrieve on GetIndex,
    and populate filterable columns via PutVectors."""
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    dimension = 8
    filterable_keys = [
        {'name': 'genre', 'type': 'String'},
        {'name': 'year', 'type': 'Number'},
        {'name': 'popular', 'type': 'Boolean'}
    ]
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={
            'filterableMetadataKeys': filterable_keys
        })
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # verify filterableMetadataKeys are returned on GetIndex
    result = conn.get_index(vectorBucketName=bucket_name, indexName=index_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    returned_filterable = result['index']['metadataConfiguration'].get('filterableMetadataKeys', [])
    assert len(returned_filterable) == len(filterable_keys), \
        f"expected {len(filterable_keys)} filterable keys but got {len(returned_filterable)}"
    returned_names = {k['name'] for k in returned_filterable}
    expected_names = {k['name'] for k in filterable_keys}
    assert returned_names == expected_names, \
        f"expected names {expected_names} but got {returned_names}"

    # put vectors with metadata that includes filterable fields plus extra keys not in the list
    vectors = []
    genres = ['rock', 'jazz', 'pop', 'rock', 'jazz']
    for i in range(5):
        v = {
            'key': f'vec-{i}',
            'data': generate_data(dimension, i),
            'metadata': json.dumps({
                'genre': genres[i],
                'year': 2000 + i,
                'popular': i % 2 == 0,
                'artist': f'artist-{i}',
                'rating': 4.5 + i * 0.1
            })
        }
        vectors.append(v)

    # vectors with metadata containing only keys NOT in the filterable list
    for i in range(5, 8):
        v = {
            'key': f'vec-{i}',
            'data': generate_data(dimension, i),
            'metadata': json.dumps({
                'artist': f'artist-{i}',
                'rating': 3.0 + i * 0.1
            })
        }
        vectors.append(v)

    # vectors with no metadata at all
    for i in range(8, 10):
        v = {
            'key': f'vec-{i}',
            'data': generate_data(dimension, i),
        }
        vectors.append(v)

    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # verify all vectors can be retrieved with correct metadata
    all_keys = [f'vec-{i}' for i in range(10)]
    result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                             keys=all_keys, returnMetadata=True)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == 10

    for vector in result['vectors']:
        key = vector['key']
        idx = int(key.split('-')[1])
        if idx < 5:
            assert 'metadata' in vector, f"{key} should have metadata"
            md = json.loads(vector['metadata'])
            assert md['genre'] == genres[idx], f"{key} genre mismatch"
            assert md['year'] == 2000 + idx, f"{key} year mismatch"
            assert md['popular'] == (idx % 2 == 0), f"{key} popular mismatch"
            assert md['artist'] == f'artist-{idx}', f"{key} artist mismatch"
        elif idx < 8:
            assert 'metadata' in vector, f"{key} should have metadata"
            md = json.loads(vector['metadata'])
            assert 'genre' not in md, f"{key} should not have genre"
            assert md['artist'] == f'artist-{idx}', f"{key} artist mismatch"
        else:
            assert 'metadata' not in vector, f"{key} should not have metadata"

    log.info('test_filterable_metadata_keys: verified filterable metadata round-trip')

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.index_test
def test_filterable_metadata_list_keys():
    """Test filterableMetadataKeys with list types: StringList, NumberList, BooleanList."""
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-list-index'
    dimension = 4
    filterable_keys = [
        {'name': 'genre', 'type': 'String'},
        {'name': 'tags', 'type': 'StringList'},
        {'name': 'scores', 'type': 'NumberList'},
        {'name': 'flags', 'type': 'BooleanList'}
    ]
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='cosine',
        metadataConfiguration={
            'filterableMetadataKeys': filterable_keys
        })
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # verify filterableMetadataKeys with list types are returned on GetIndex
    result = conn.get_index(vectorBucketName=bucket_name, indexName=index_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    returned_filterable = result['index']['metadataConfiguration'].get('filterableMetadataKeys', [])
    assert len(returned_filterable) == len(filterable_keys), \
        f"expected {len(filterable_keys)} filterable keys but got {len(returned_filterable)}"
    for rk in returned_filterable:
        expected = next(fk for fk in filterable_keys if fk['name'] == rk['name'])
        assert rk['type'] == expected['type'], \
            f"expected type {expected['type']} for {rk['name']} but got {rk['type']}"

    # put vectors with list-type metadata
    vectors = [
        {
            'key': 'vec-0',
            'data': generate_data(dimension, 0),
            'metadata': json.dumps({
                'tags': ['rock', 'pop'],
                'scores': [1.5, 2.5, 3.5],
                'flags': [True, False, True]
            })
        },
        {
            'key': 'vec-1',
            'data': generate_data(dimension, 1),
            'metadata': json.dumps({
                'genre': 'jazz',
                'tags': ['jazz'],
                'flags': [False]
            })
        },
        {
            'key': 'vec-2',
            'data': generate_data(dimension, 2),
            'metadata': json.dumps({
                'description': 'no list keys here'
            })
        },
        {
            'key': 'vec-3',
            'data': generate_data(dimension, 3),
        },
    ]

    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # verify vectors can be retrieved with correct metadata
    all_keys = [f'vec-{i}' for i in range(4)]
    result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                             keys=all_keys, returnMetadata=True)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == 4

    for vector in result['vectors']:
        key = vector['key']
        idx = int(key.split('-')[1])
        if idx == 0:
            md = json.loads(vector['metadata'])
            assert md['tags'] == ['rock', 'pop'], f"{key} tags mismatch"
            assert md['scores'] == [1.5, 2.5, 3.5], f"{key} scores mismatch"
            assert md['flags'] == [True, False, True], f"{key} flags mismatch"
        elif idx == 1:
            md = json.loads(vector['metadata'])
            assert md['genre'] == 'jazz', f"{key} genre mismatch"
            assert md['tags'] == ['jazz'], f"{key} tags mismatch"
            assert 'scores' not in md, f"{key} should not have scores"
            assert md['flags'] == [False], f"{key} flags mismatch"
        elif idx == 2:
            md = json.loads(vector['metadata'])
            assert 'genre' not in md, f"{key} should not have genre"
            assert 'tags' not in md, f"{key} should not have tags"
            assert 'scores' not in md, f"{key} should not have scores"
            assert 'flags' not in md, f"{key} should not have flags"
            assert md['description'] == 'no list keys here'
        else:
            assert 'metadata' not in vector, f"{key} should not have metadata"

    log.info('test_filterable_metadata_list_keys: verified list-type filterable metadata round-trip')

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.index_test
def test_metadata_dots_in_names_rejected():
    """Test that dots in metadata key names are rejected at index creation."""
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    dimension = 4

    # dots in filterable metadata key names
    assert_create_index_validation_error(conn,
        'metadataConfiguration.filterableMetadataKeys[0].name',
        vectorBucketName=bucket_name, indexName='test-dot-filterable',
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': [{'name': 'user.name'}]})

    # dots in non-filterable metadata key names
    assert_create_index_validation_error(conn,
        'metadataConfiguration.nonFilterableMetadataKeys[0]',
        vectorBucketName=bucket_name, indexName='test-dot-nonfilterable',
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'nonFilterableMetadataKeys': ['user.name']})

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.index_test
def test_delete_index():
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name, dataType='float32', dimension=128, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.get_index(vectorBucketName=bucket_name, indexName=index_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    # delete an index from bucket that does not exist
    invalid_bucket_name = bucket_name + '-invalid'
    pytest.raises(conn.exceptions.ClientError, conn.delete_index, vectorBucketName=invalid_bucket_name, indexName=index_name)
    # delete the index from the right bucket
    result = conn.delete_index(vectorBucketName=bucket_name, indexName=index_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    # try to get the index
    with pytest.raises(conn.exceptions.ClientError):
        result = conn.get_index(vectorBucketName=bucket_name, indexName=index_name)
    # deleting an index that does not exist should fail
    for name in (index_name, 'no-such-index'):
        with pytest.raises(conn.exceptions.ClientError) as exc_info:
            conn.delete_index(vectorBucketName=bucket_name, indexName=name)
        assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 404
    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.index_test
def test_recreated_index():
    """An index that is deleted and created again with the same name should be used
    with its new definition, and not with the one of the index that was deleted"""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    index_name = 'test-index'
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # the vector bucket asks the background manager for a LanceDB session when it is
    # created. the session must exist before the vectors below are added, so that the
    # metadata of the index is cached in it, and could be served after it is deleted
    time.sleep(2)

    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': [
            {'name': 'genre', 'mustExist': False}]})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=[
        {'key': 'v1', 'data': generate_data(dimension, 1),
         'metadata': json.dumps({'genre': 'rock'})}])
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # the index is replaced with one that requires the metadata key. no delay is added
    # before the vectors are added again, so that the index is replaced within the same
    # second, when the timestamp of its metadata would not show that it was replaced
    _ = conn.delete_index(vectorBucketName=bucket_name, indexName=index_name)
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': [
            {'name': 'genre', 'mustExist': True}]})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # a vector without the required key should be rejected by the new index
    assert_put_vectors_validation_error(conn, 'vectors[0].metadata.genre',
        vectorBucketName=bucket_name, indexName=index_name, vectors=[
            {'key': 'v2', 'data': generate_data(dimension, 2),
             'metadata': json.dumps({'other': 'value'})}])

    # and the vectors of the deleted index should not be in the new one
    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == 0

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.index_test
def test_list_indexes():
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    index_name1 = 'test-index1'
    index_name2 = 'test-index2'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name1, dataType='float32', dimension=128, distanceMetric='cosine')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name2, dataType='float32', dimension=128, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.list_indexes(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info('list_indexes result: %s', result)
    index_names = [i['indexName'] for i in result['indexes']]
    assert index_name1 in index_names
    assert index_name2 in index_names
    for idx in result['indexes']:
        assert idx['creationTime'] > datetime.now(timezone.utc) - timedelta(days=1), "creationTime should be within the last day"
    # all indexes fit in a single page, so no token should be returned
    assert 'nextToken' not in result
    # list indexes with a prefix
    index_name3 = 'other-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name3, dataType='float32', dimension=128, distanceMetric='cosine')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.list_indexes(vectorBucketName=bucket_name, prefix='test-')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    log.info('list_indexes with prefix result: %s', result)
    index_names = [i['indexName'] for i in result['indexes']]
    assert index_name1 in index_names
    assert index_name2 in index_names
    assert index_name3 not in index_names
    # paginate over all indexes. the last page should not hold a token
    all_index_names = []
    kwargs = {'vectorBucketName': bucket_name, 'maxResults': 2}
    max_pages = 4  # 3 indexes, 2 per page, and a bound so that a bad token cannot loop forever
    for _ in range(max_pages):
        result = conn.list_indexes(**kwargs)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        log.info('list_indexes page result: %s', result)
        all_index_names += [i['indexName'] for i in result['indexes']]
        next_token = result.get('nextToken')
        if not next_token:
            break
        kwargs['nextToken'] = next_token
    assert sorted(all_index_names) == sorted([index_name1, index_name2, index_name3])
    # list indexs from bucket that does not exist
    invalid_bucket_name = bucket_name + '-invalid'
    pytest.raises(conn.exceptions.ClientError, conn.list_indexes, vectorBucketName=invalid_bucket_name)
    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)


def assert_put_vectors_validation_error(conn, expected_paths, **kwargs):
    """Call put_vectors expecting a ValidationException, verify the fieldList paths.
    expected_paths can be a single string or a list of strings."""
    if isinstance(expected_paths, str):
        expected_paths = [expected_paths]
    captured = {}
    def capture(**kw):
        captured['body'] = kw['http_response'].content
    event = 'after-call.s3vectors.PutVectors'
    conn.meta.events.register(event, capture)
    try:
        with pytest.raises(conn.exceptions.ClientError) as exc_info:
            conn.put_vectors(**kwargs)
        assert exc_info.value.response['Error']['Code'] == 'ValidationException'
        body = json.loads(captured['body'])
        assert 'fieldList' in body, f"response should contain fieldList"
        actual_paths = [entry['path'] for entry in body['fieldList']]
        assert actual_paths == expected_paths, \
            f"expected fieldList paths {expected_paths} but got {actual_paths}"
    finally:
        conn.meta.events.unregister(event, capture)


@contextlib.contextmanager
def put_vectors_names_after_vectors(conn):
    """Send the PutVectors requests made inside the context with the "vectors" field first,
    followed by the names of the vector bucket and index.
    boto3 sends the fields in the order of the keyword arguments of the call,
    so the body of the request is reordered before it is signed."""
    reordered = []
    def reorder(request, **kw):
        body = json.loads(request.data)
        names = {name: value for name, value in body.items() if name != 'vectors'}
        request.data = json.dumps({'vectors': body['vectors'], **names}).encode('utf-8')
        reordered.append(list(json.loads(request.data).keys()))
    event = 'before-sign.s3vectors.PutVectors'
    conn.meta.events.register(event, reorder)
    try:
        yield
        assert reordered, 'the PutVectors request was not reordered'
        for fields in reordered:
            assert fields[0] == 'vectors' and len(fields) > 1, \
                f'expected "vectors" to be the first field but got {fields}'
    finally:
        conn.meta.events.unregister(event, reorder)


def assert_query_vectors_validation_error(conn, expected_paths, **kwargs):
    """Call query_vectors expecting a ValidationException, verify the fieldList paths.
    expected_paths can be a single string or a list of strings."""
    if isinstance(expected_paths, str):
        expected_paths = [expected_paths]
    captured = {}
    def capture(**kw):
        captured['body'] = kw['http_response'].content
    event = 'after-call.s3vectors.QueryVectors'
    conn.meta.events.register(event, capture)
    try:
        with pytest.raises(conn.exceptions.ClientError) as exc_info:
            conn.query_vectors(**kwargs)
        assert exc_info.value.response['Error']['Code'] == 'ValidationException'
        body = json.loads(captured['body'])
        assert 'fieldList' in body, f"response should contain fieldList"
        actual_paths = [entry['path'] for entry in body['fieldList']]
        assert actual_paths == expected_paths, \
            f"expected fieldList paths {expected_paths} but got {actual_paths}"
    finally:
        conn.meta.events.unregister(event, capture)


def assert_create_index_validation_error(conn, expected_paths, **kwargs):
    """Call create_index expecting a ValidationException, verify the fieldList paths.
    expected_paths can be a single string or a list of strings."""
    if isinstance(expected_paths, str):
        expected_paths = [expected_paths]
    captured = {}
    def capture(**kw):
        captured['body'] = kw['http_response'].content
    event = 'after-call.s3vectors.CreateIndex'
    conn.meta.events.register(event, capture)
    try:
        with pytest.raises(conn.exceptions.ClientError) as exc_info:
            conn.create_index(**kwargs)
        assert exc_info.value.response['Error']['Code'] == 'ValidationException'
        body = json.loads(captured['body'])
        assert 'fieldList' in body, f"response should contain fieldList"
        actual_paths = [entry['path'] for entry in body['fieldList']]
        assert actual_paths == expected_paths, \
            f"expected fieldList paths {expected_paths} but got {actual_paths}"
    finally:
        conn.meta.events.unregister(event, capture)


def generate_data(dimension, index=0):
  return {'float32': [random.gauss(float(index), 1.0) for _ in range(dimension)]}


def generate_vectors(num_vectors, dimension, with_metadata=False):
    vectors = []
    for i in range(num_vectors):
        v = {
            'key': 'vec-' + str(i),
            'data': generate_data(dimension, i)
        }
        if with_metadata:
            v['metadata'] = json.dumps({'genre': f'genre-{i}', 'year': 2000 + i})
        vectors.append(v)
    return vectors


def verify_get_vectors(conn, bucket_name, index_name, vector_ids, expected_dimension=None, allow_extra=False):
    return_data = expected_dimension is not None
    result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                             keys=vector_ids, returnData=return_data)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    assert 'vectors' in result
    returned_vectors = result['vectors']
    num_expected = len(vector_ids)
    if allow_extra:
        assert len(returned_vectors) >= num_expected, \
            f"expected at least {num_expected} vectors but got {len(returned_vectors)}"
    else:
        assert len(returned_vectors) == num_expected, \
            f"expected {num_expected} vectors but got {len(returned_vectors)}"

    for vector in returned_vectors:
        assert 'key' in vector, "vector should have a 'key' field"
        assert vector['key'] in vector_ids, f"unexpected vector key: {vector['key']}"

        if return_data:
            # verify data is present
            assert 'data' in vector, \
                f"vector {vector['key']} should have 'data' field when returnData=True"
            assert 'float32' in vector['data'], \
                f"vector {vector['key']} data should have 'float32' field"

            actual_dimension = len(vector['data']['float32'])
            assert actual_dimension == expected_dimension, \
                f"vector {vector['key']} has dimension {actual_dimension}, expected {expected_dimension}"
        else:
            # verify data is NOT present
            assert 'data' not in vector, \
                f"vector {vector['key']} should not have 'data' field when returnData=False"

    if not allow_extra:
      # verify all requested keys are present
      returned_keys = [v['key'] for v in returned_vectors]
      assert set(returned_keys) == set(vector_ids), \
          f"returned keys don't match requested keys. got {set(returned_keys)}, expected {set(vector_ids)}"

    log.info('get_vectors verification completed: %d vectors with returnData=%s',
             len(returned_vectors), return_data)

    return returned_vectors


def verify_list_vectors_pagination(conn, bucket_name, index_name, expected_vectors, max_results,
                                   expected_dimension=None):
    return_data = expected_dimension is not None
    total_vectors = len(expected_vectors)
    all_retrieved_vectors = []
    next_token = None
    page_count = 0
    expected_pages = (total_vectors + max_results - 1) // max_results  # ceiling division

    while True:
        page_count += 1
        if next_token:
            result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                      maxResults=max_results, nextToken=next_token, returnData=return_data)
        else:
            result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                      maxResults=max_results, returnData=return_data)

        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        page_vectors = result.get('vectors', [])

        for vector in page_vectors:
            assert 'key' in vector, "vector should have a 'key' field"

            if return_data:
                # verify data is present
                assert 'data' in vector, \
                    f"vector {vector['key']} should have 'data' field when returnData=True"
                assert 'float32' in vector['data'], \
                    f"vector {vector['key']} data should have 'float32' field"

                actual_dimension = len(vector['data']['float32'])
                assert actual_dimension == expected_dimension, \
                    f"vector {vector['key']} has dimension {actual_dimension}, expected {expected_dimension}"
            else:
                # verify data is NOT present
                assert 'data' not in vector, \
                    f"vector {vector['key']} should not have 'data' field when returnData=False"
        log.info('page %d returned %d vectors', page_count, len(page_vectors))
        all_retrieved_vectors.extend(page_vectors)

        if 'nextToken' in result and result['nextToken']:
            # if there's a next page, this page should have max_results items
            assert len(page_vectors) == max_results, \
                f"page {page_count} should have {max_results} vectors but has {len(page_vectors)}"
            next_token = result['nextToken']
        else:
            # last page - should have the remainder (or max_results if exact multiple)
            expected_last_page_size = total_vectors % max_results
            if expected_last_page_size == 0:
                expected_last_page_size = max_results
            assert len(page_vectors) == expected_last_page_size, \
                f"last page should have {expected_last_page_size} vectors but has {len(page_vectors)}"
            break

    # verify we got the expected number of pages
    assert page_count == expected_pages, \
        f"expected {expected_pages} pages but got {page_count}"

    assert len(all_retrieved_vectors) == len(expected_vectors)
    expected_by_key = {v['key']: v for v in expected_vectors}
    for retrieved in all_retrieved_vectors:
        assert retrieved['key'] in expected_by_key, f"unexpected key: {retrieved['key']}"
        if return_data:
            expected = expected_by_key[retrieved['key']]
            actual_data = retrieved['data']['float32']
            expected_data = expected['data']['float32']
            assert len(actual_data) == len(expected_data), \
                f"key {retrieved['key']}: got {len(actual_data)} values, " \
                f"expected {len(expected_data)}"
            # the vectors are stored as float32, so the values that come back are
            # not the exact ones that were sent
            mismatches = [(i, a, b, abs(a - b))
                          for i, (a, b) in enumerate(zip(actual_data, expected_data))
                          if abs(a - b) >= 1e-4]
            assert not mismatches, \
                f"returned data don't match expected data for key {retrieved['key']}: " + \
                ", ".join(f"[{i}] got {a!r} expected {b!r} (diff {d})"
                          for i, a, b, d in mismatches[:5]) + \
                (f" and {len(mismatches) - 5} more" if len(mismatches) > 5 else "")

    log.info('pagination verification completed: %d vectors across %d pages',
             len(all_retrieved_vectors), page_count)

    return all_retrieved_vectors, page_count


@pytest.mark.vector_test
def test_put_vectors():
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name, dataType='float32', dimension=128, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    vectors = generate_vectors(10, 128)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)


def update_vectors_thread(conn, bucket_name, index_name, dimension, allow_extra=False):
    num_vectors = 10
    vectors = generate_vectors(num_vectors, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    time.sleep(0.5)
    num_vectors = 20
    vectors = generate_vectors(num_vectors, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    time.sleep(5)
    num_vectors = 30
    vectors = generate_vectors(num_vectors, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    # Get vectors with returnData=True
    vector_ids = [f'vec-{i}' for i in range(num_vectors)]
    returned_vectors = verify_get_vectors(conn, bucket_name, index_name, vector_ids, expected_dimension=dimension, allow_extra=allow_extra)
    log.info('test_get_vectors: successfully verified %d vectors', len(returned_vectors))


@pytest.mark.vector_test
def test_update_vectors():
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    num_indexes = 10
    dimension = 128
    threads = []
    for i in range(num_indexes):
        index_name = 'test-index-'+str(i)
        result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name, dataType='float32', dimension=dimension, distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        t = threading.Thread(target=update_vectors_thread, args=(conn, bucket_name, index_name, dimension))
        t.start()
        threads.append(t)
    for t in threads:
        t.join()

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)


@pytest.mark.vector_test
def test_update_vectors_single_index():
    """
    Vectors written concurrently to the same index must not be lost.
    """
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    num_threads = 10
    rounds = 3
    vectors_per_round = 5
    dimension = 128
    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    def vector_key(thread_id, round_id, i):
        return f't{thread_id}-r{round_id}-vec-{i}'

    # an assertion inside a thread does not fail the test, so the failures are
    # collected and verified once the threads are done
    errors = []

    def put_vectors_thread(thread_id):
        try:
            # a connection is not shared between the threads
            thread_conn = connection()
            for round_id in range(rounds):
                vectors = [{'key': vector_key(thread_id, round_id, i),
                            'data': generate_data(dimension, i)}
                           for i in range(vectors_per_round)]
                res = thread_conn.put_vectors(vectorBucketName=bucket_name,
                                              indexName=index_name, vectors=vectors)
                status = res['ResponseMetadata']['HTTPStatusCode']
                if status != 200:
                    errors.append(f'thread {thread_id} round {round_id}: status {status}')
        except Exception as e:
            errors.append(f'thread {thread_id}: {e}')

    threads = [threading.Thread(target=put_vectors_thread, args=(i,)) for i in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, 'concurrent put_vectors failed: ' + '; '.join(errors)

    expected_keys = {vector_key(t, r, i)
                     for t in range(num_threads)
                     for r in range(rounds)
                     for i in range(vectors_per_round)}
    listed_keys = set()
    next_token = None
    while True:
        kwargs = dict(vectorBucketName=bucket_name, indexName=index_name, maxResults=500)
        if next_token:
            kwargs['nextToken'] = next_token
        result = conn.list_vectors(**kwargs)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        listed_keys.update(v['key'] for v in result.get('vectors', []))
        next_token = result.get('nextToken')
        if not next_token:
            break

    missing = sorted(expected_keys - listed_keys)
    assert not missing, \
        f'{len(missing)} of {len(expected_keys)} vectors were lost by concurrent commits, ' \
        f'first missing: {missing[:5]}'

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_put_vectors_dimension_mismatch():
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    index_name = 'test-index'
    dimension = 128
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name, dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    # generate vectors with wrong dimension
    wrong_dimension = 64
    vectors = generate_vectors(10, wrong_dimension)
    # all vectors have wrong dimension, bail on first error
    assert_put_vectors_validation_error(conn,
        'vectors[0].data',
        vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    # verify no vectors were inserted
    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result.get('vectors', [])) == 0
    # mix of correct and wrong dimension vectors - bail on first wrong one
    correct_vectors = generate_vectors(5, dimension)
    wrong_vectors = generate_vectors(5, wrong_dimension)
    for i, v in enumerate(wrong_vectors):
        v['key'] = f'wrong-{i}'
    mixed_vectors = correct_vectors + wrong_vectors
    assert_put_vectors_validation_error(conn,
        'vectors[5].data',
        vectorBucketName=bucket_name, indexName=index_name, vectors=mixed_vectors)
    # verify no vectors were inserted (all-or-nothing)
    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result.get('vectors', [])) == 0
    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_get_vectors():
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 128
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    num_vectors = 10
    vectors = generate_vectors(num_vectors, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # Get vectors with returnData=True
    vector_ids = [f'vec-{i}' for i in range(num_vectors)]
    returned_vectors = verify_get_vectors(conn, bucket_name, index_name, vector_ids, expected_dimension=dimension)

    log.info('test_get_vectors: successfully verified %d vectors with data', len(returned_vectors))

    # keys that do not exist in the index are omitted from the response
    result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                              keys=['vec-0', 'no-such-key'])
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert [v['key'] for v in result['vectors']] == ['vec-0']

    # a request in which no key matches is still a success, with an empty list
    result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                              keys=['no-such-key', 'no-such-key-either'])
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert result['vectors'] == []

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_get_vectors_without_data():
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 128
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    num_vectors = 10
    vectors = generate_vectors(num_vectors, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vector_ids = [f'vec-{i}' for i in range(num_vectors)]
    returned_vectors = verify_get_vectors(conn, bucket_name, index_name, vector_ids)

    log.info('test_get_vectors_without_data: successfully verified %d vectors without data',
             len(returned_vectors))

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_list_vectors():
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    dimension = 8
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    total_vectors = 5
    max_results = 100
    vectors = generate_vectors(total_vectors, dimension)

    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    all_retrieved_vectors, page_count = verify_list_vectors_pagination(
        conn, bucket_name, index_name, vectors, max_results)

    assert page_count == 1, f"expected 1 pages but got {page_count}"
    log.info('test_list_vectors: successfully verified %d vectors across %d pages',
             len(all_retrieved_vectors), page_count)

    # segmented listing is not implemented: a single segment lists the entire index
    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name,
                               maxResults=max_results, segmentCount=1, segmentIndex=0)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == total_vectors

    # and any other segment is rejected
    for segment_count, segment_index in ((2, 0), (2, 1), (16, 15)):
        with pytest.raises(conn.exceptions.ClientError) as exc_info:
            conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name,
                              maxResults=max_results,
                              segmentCount=segment_count, segmentIndex=segment_index)
        assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 400

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_list_vectors_with_data():
    """Test list_vectors with returnData=True to verify data is returned."""
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    dimension = 128
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    num_vectors = 15
    vectors = generate_vectors(num_vectors, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    all_retrieved_vectors, page_count = verify_list_vectors_pagination(
        conn, bucket_name, index_name, vectors, max_results=100, expected_dimension=dimension)

    assert page_count == 1, f"expected 1 page but got {page_count}"
    log.info('test_list_vectors_with_data: successfully verified %d vectors with data',
             len(all_retrieved_vectors))

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_list_vectors_without_data():
    """Test list_vectors with returnData=False to verify data is not returned."""
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    dimension = 128
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    num_vectors = 15
    vectors = generate_vectors(num_vectors, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    all_retrieved_vectors, page_count = verify_list_vectors_pagination(
        conn, bucket_name, index_name, vectors, max_results=100)

    assert page_count == 1, f"expected 1 page but got {page_count}"
    log.info('test_list_vectors_without_data: successfully verified %d vectors without data',
             len(all_retrieved_vectors))

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_list_vectors_pagination():
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    dimension = 128
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # 27 vectors with page size 10 = 3 pages (10, 10, 7)
    total_vectors = 27
    max_results = 10
    vectors = generate_vectors(total_vectors, dimension)

    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    all_retrieved_vectors, page_count = verify_list_vectors_pagination(
        conn, bucket_name, index_name, vectors, max_results, expected_dimension=dimension)

    assert page_count == 3, f"expected 3 pages but got {page_count}"
    log.info('test_list_vectors: successfully verified %d vectors across %d pages',
             len(all_retrieved_vectors), page_count)

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_list_vectors_exact_pagination():
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    dimension = 128
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # 30 vectors with page size 10 = 3 pages (10, 10, 10) - exact fit
    total_vectors = 30
    max_results = 10
    vectors = generate_vectors(total_vectors, dimension)

    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    all_retrieved_vectors, page_count = verify_list_vectors_pagination(
        conn, bucket_name, index_name, vectors, max_results, expected_dimension=dimension)

    assert page_count == 3, f"expected 3 pages but got {page_count}"
    log.info('test_list_vectors_exact_pagination: successfully verified %d vectors across %d pages',
             len(all_retrieved_vectors), page_count)

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

def put_vectors_in_fragments(conn, bucket_name, index_name, num_fragments, vectors_per_fragment,
                             dimension, with_metadata=False):
    """
    Put vectors in several requests, each with its own keys.
    Every request is a separate commit that adds a fragment to the index, and a
    query that reads from more than one fragment returns more than one record batch.
    """
    vectors = []
    for fragment in range(num_fragments):
        fragment_vectors = []
        for i in range(vectors_per_fragment):
            index = fragment*vectors_per_fragment + i
            v = {
                'key': f'frag-{fragment}-vec-{i}',
                'data': generate_data(dimension, index)
            }
            if with_metadata:
                v['metadata'] = json.dumps({'color': 'red', 'fragment': fragment})
            fragment_vectors.append(v)
        result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                  vectors=fragment_vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        vectors.extend(fragment_vectors)
    return vectors


@pytest.mark.vector_test
def test_get_vectors_multiple_fragments():
    """
    Vectors that were written by different requests must all be returned.
    """
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 8
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = put_vectors_in_fragments(conn, bucket_name, index_name, 5, 10, dimension)

    # all keys in one request
    vector_ids = [v['key'] for v in vectors]
    verify_get_vectors(conn, bucket_name, index_name, vector_ids, expected_dimension=dimension)
    verify_get_vectors(conn, bucket_name, index_name, vector_ids)

    # one key from each fragment
    vector_ids = [f'frag-{fragment}-vec-0' for fragment in range(5)]
    verify_get_vectors(conn, bucket_name, index_name, vector_ids, expected_dimension=dimension)

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_get_vectors_large_fragment():
    """
    Vectors written by one request whose data is larger than 4 MiB.
    With the rgw backend the data file of the fragment is larger than
    rgw_max_chunk_size (4 MiB by default), so it is striped over several RADOS
    objects, and uploaded in several multipart parts. Reading rows from the
    middle of the file makes lancedb ask for a byte range that crosses a stripe
    boundary, which a single SAL read does not return in full. Reading all the
    rows asks for a range larger than a chunk, which is read in several parts.
    """
    # 320 vectors of 4096 floats are 5 MiB of vector data, and about 25 MB of JSON
    dimension = 4096
    num_vectors = 320
    set_rgw_config_option('rgw_s3vector_max_request_size', 64 * 1024 * 1024)
    conn = connection()
    bucket_name = gen_bucket_name()
    index_name = 'test-index'
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    vector_created = False
    try:
        result = conn.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        vector_created = True

        result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                   dataType='float32', dimension=dimension,
                                   distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        vectors = generate_vectors(num_vectors, dimension)
        result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                  vectors=vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # rows 200 to 299 are the bytes between 3.2 MiB and 4.8 MiB of the vector data
        vector_ids = [v['key'] for v in vectors[200:300]]
        returned_vectors = verify_get_vectors(conn, bucket_name, index_name, vector_ids,
                                              expected_dimension=dimension)
        assert sorted(v['key'] for v in returned_vectors) == sorted(vector_ids)

        # all the rows, with their data, in one page
        result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                   maxResults=num_vectors, returnData=True)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert 'nextToken' not in result
        assert sorted(v['key'] for v in result['vectors']) == sorted(v['key'] for v in vectors)
        for vector in result['vectors']:
            assert len(vector['data']['float32']) == dimension
    finally:
        try:
            if vector_created:
                _delete_vector_bucket(conn, bucket_name)
        finally:
            _delete_s3_bucket_for_vector_bucket(bucket_name)
            set_rgw_config_option('rgw_s3vector_max_request_size', 20 * 1024 * 1024)

@pytest.mark.vector_test
def test_list_vectors_multiple_fragments():
    """
    A page of the listing must be full even when its vectors were written by
    different requests.
    """
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 8
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = put_vectors_in_fragments(conn, bucket_name, index_name, 5, 10, dimension)

    # a single page that holds all fragments
    _, page_count = verify_list_vectors_pagination(
        conn, bucket_name, index_name, vectors, 100, expected_dimension=dimension)
    assert page_count == 1, f"expected 1 pages but got {page_count}"

    # 50 vectors with page size 15 = 4 pages (15, 15, 15, 5)
    # none of the pages fit in a single fragment
    _, page_count = verify_list_vectors_pagination(
        conn, bucket_name, index_name, vectors, 15, expected_dimension=dimension)
    assert page_count == 4, f"expected 4 pages but got {page_count}"

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_query_vectors_multiple_fragments():
    """
    A query must consider the vectors of all fragments, with and without a filter.
    """
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 8
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = put_vectors_in_fragments(conn, bucket_name, index_name, 5, 10, dimension,
                                       with_metadata=True)
    expected_keys = sorted(v['key'] for v in vectors)
    query_vector = generate_data(dimension, 0)
    query_args = dict(vectorBucketName=bucket_name, indexName=index_name,
                      queryVector=query_vector, topK=len(vectors))

    result = conn.query_vectors(**query_args)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert sorted(v['key'] for v in result['vectors']) == expected_keys

    # "color" is not a filterable key, so the filter is applied on the results
    result = conn.query_vectors(filter={'color': 'red'}, **query_args)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert sorted(v['key'] for v in result['vectors']) == expected_keys

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_put_vectors_max_vectors():
    """
    A request with more vectors than "rgw_s3vector_max_put_vectors" is rejected.
    """
    max_vectors = 10
    set_rgw_config_option('rgw_s3vector_max_put_vectors', max_vectors)
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 2
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = generate_vectors(max_vectors + 1, dimension)
    assert_put_vectors_validation_error(conn,
        'vectors',
        vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    # verify no vectors were inserted
    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result.get('vectors', [])) == 0

    vectors = generate_vectors(max_vectors, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    verify_get_vectors(conn, bucket_name, index_name, [v['key'] for v in vectors],
                       expected_dimension=dimension)

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)
    set_rgw_config_option('rgw_s3vector_max_put_vectors', 500)

@pytest.mark.vector_test
def test_vectors_large_fragment():
    """
    Vectors that were written by a single large request must all be returned.
    The vectors are in one fragment, that is larger than a record batch.
    """
    num_vectors = 10000
    set_rgw_config_option('rgw_s3vector_max_put_vectors', num_vectors)
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 2
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # the vectors are small, so that the request is not larger than "rgw_max_put_param_size"
    vectors = [{'key': f'vec-{i}',
                'data': {'float32': [float(i), float(i % 10)]},
                'metadata': json.dumps({'color': 'red'})}
               for i in range(num_vectors)]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # keys from all parts of the fragment
    vector_ids = [f'vec-{i}' for i in range(0, num_vectors, 100)]
    verify_get_vectors(conn, bucket_name, index_name, vector_ids, expected_dimension=dimension)
    verify_get_vectors(conn, bucket_name, index_name, vector_ids)

    # 10000 vectors with page size 1000 = 10 pages
    _, page_count = verify_list_vectors_pagination(
        conn, bucket_name, index_name, vectors, 1000, expected_dimension=dimension)
    assert page_count == 10, f"expected 10 pages but got {page_count}"

    expected_keys = sorted(v['key'] for v in vectors)
    query_args = dict(vectorBucketName=bucket_name, indexName=index_name,
                      queryVector={'float32': [0.0, 0.0]}, topK=num_vectors)

    result = conn.query_vectors(**query_args)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert sorted(v['key'] for v in result['vectors']) == expected_keys

    # "color" is not a filterable key, so the filter is applied on the results
    result = conn.query_vectors(filter={'color': 'red'}, **query_args)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert sorted(v['key'] for v in result['vectors']) == expected_keys

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)
    set_rgw_config_option('rgw_s3vector_max_put_vectors', 500)

@pytest.mark.vector_test
def test_delete_vectors():
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    dimension = 128
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    total_vectors = 20
    vectors = generate_vectors(total_vectors, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # known vectors to delete: vec-2, vec-5, vec-7, vec-10, vec-12, vec-15, vec-17, vec-19
    # unknown vectors: vec-100, vec-999, nonexistent-key
    vectors_to_delete = ['vec-2', 'vec-5', 'vec-7', 'vec-10', 'vec-12', 'vec-15', 'vec-17', 'vec-19',
                         'vec-100', 'vec-999', 'nonexistent-key']
    result = conn.delete_vectors(vectorBucketName=bucket_name, indexName=index_name, keys=vectors_to_delete)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # list all vectors to verify deletion
    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name,
                              maxResults=100, returnData=False)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    remaining_vectors = result.get('vectors', [])
    remaining_keys = [v['key'] for v in remaining_vectors]
    expected_remaining_keys = [f'vec-{i}' for i in range(total_vectors) if f'vec-{i}' not in vectors_to_delete]
    assert set(remaining_keys) == set(expected_remaining_keys), \
        f"remaining vector keys don't match expected. got {set(remaining_keys)}, expected {set(expected_remaining_keys)}"

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_query_vectors():
    dimension = 8
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name, dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    vectors = generate_vectors(100, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    top_k = 5
    for expected_index in [8, 17, 42, 99]:
        query_vector = generate_data(dimension, expected_index)
        result = conn.query_vectors(vectorBucketName=bucket_name, indexName=index_name, queryVector=query_vector, topK=top_k)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        expected_key = 'vec-'+str(expected_index)
        assert expected_key in [v['key'] for v in result['vectors']]
        assert 'distance' not in [v for v in result['vectors']]
        assert len(result['vectors']) == top_k
        assert result['distanceMetric'] == 'euclidean'
        log.info(result['vectors'])

    # topK must be between 1 and 10000. note that a topK below 1 is rejected by the
    # client itself, so only the upper limit can be verified here
    query_vector = generate_data(dimension, 0)
    query_args = dict(vectorBucketName=bucket_name, indexName=index_name, queryVector=query_vector)
    result = conn.query_vectors(topK=10000, **query_args)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    with pytest.raises(conn.exceptions.ClientError) as exc_info:
        conn.query_vectors(topK=10001, **query_args)
    assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 400

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_query_vectors_with_distance():
    dimension = 8
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name, dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    vectors = generate_vectors(100, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    top_k = 5
    for expected_index in [8, 17, 42, 99]:
        query_vector = generate_data(dimension, expected_index)
        result = conn.query_vectors(vectorBucketName=bucket_name, indexName=index_name, queryVector=query_vector, topK=top_k, returnDistance=True)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        expected_key = 'vec-'+str(expected_index)
        assert expected_key in [v['key'] for v in result['vectors']]
        for v in result['vectors']:
          assert 'distance' in v
        assert len(result['vectors']) == top_k
        assert result['distanceMetric'] == 'euclidean'
        log.info(result['vectors'])

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_put_and_get_vectors_metadata():
    """Test storing and retrieving a mix of vectors with and without metadata."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 8
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # create a mix: some vectors with metadata, some without
    vectors_with_md = generate_vectors(3, dimension, with_metadata=True)
    vectors_without_md = generate_vectors(3, dimension, with_metadata=False)
    # rename keys to avoid collisions
    for i, v in enumerate(vectors_without_md):
        v['key'] = f'no-md-{i}'
    all_vectors = vectors_with_md + vectors_without_md
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=all_vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    all_keys = [v['key'] for v in all_vectors]

    # get all vectors with returnMetadata=True
    result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                             keys=all_keys, returnMetadata=True)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == len(all_vectors)
    for vector in result['vectors']:
        if vector['key'].startswith('vec-'):
            assert 'metadata' in vector, f"vector {vector['key']} should have 'metadata' field"
            md = json.loads(vector['metadata'])
            assert 'genre' in md, f"metadata should have 'genre' key: {vector['metadata']}"
            assert 'year' in md, f"metadata should have 'year' key: {vector['metadata']}"
        else:
            assert 'metadata' not in vector, \
                f"vector {vector['key']} should not have metadata when none was stored"

    # get all vectors with returnMetadata=False - no metadata should be returned
    result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                             keys=all_keys, returnMetadata=False)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    for vector in result['vectors']:
        assert 'metadata' not in vector, \
            f"vector {vector['key']} should not have 'metadata' field when returnMetadata=False"

    # get with both returnData and returnMetadata
    result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                             keys=all_keys, returnData=True, returnMetadata=True)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    for vector in result['vectors']:
        assert 'data' in vector, f"vector {vector['key']} should have 'data' field"
        assert 'float32' in vector['data']
        assert len(vector['data']['float32']) == dimension

    log.info('test_put_and_get_vectors_metadata: verified metadata for %d vectors', len(all_vectors))

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_list_vectors_with_metadata():
    """Test that list_vectors returns metadata when returnMetadata=True."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 8
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    num_vectors = 5
    vectors = generate_vectors(num_vectors, dimension, with_metadata=True)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # list with returnMetadata=True
    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name,
                               maxResults=100, returnMetadata=True)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == num_vectors
    for vector in result['vectors']:
        assert 'metadata' in vector, f"vector {vector['key']} should have 'metadata' field"
        md = json.loads(vector['metadata'])
        assert 'genre' in md, f"metadata should have 'genre' key: {vector['metadata']}"
        assert 'year' in md, f"metadata should have 'year' key: {vector['metadata']}"

    # list with returnMetadata=False
    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name,
                               maxResults=100, returnMetadata=False)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    for vector in result['vectors']:
        assert 'metadata' not in vector, \
            f"vector {vector['key']} should not have 'metadata' field when returnMetadata=False"

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_query_vectors_with_metadata():
    """Test that query_vectors returns metadata when returnMetadata=True."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 8
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    num_vectors = 20
    vectors = generate_vectors(num_vectors, dimension, with_metadata=True)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    top_k = 5
    query_vector = generate_data(dimension, 7)

    # query with returnMetadata=True
    result = conn.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                queryVector=query_vector, topK=top_k, returnMetadata=True)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == top_k
    for vector in result['vectors']:
        assert 'metadata' in vector, f"vector {vector['key']} should have 'metadata' field"
        md = json.loads(vector['metadata'])
        assert 'genre' in md, f"metadata should have 'genre' key: {vector['metadata']}"
        assert 'year' in md, f"metadata should have 'year' key: {vector['metadata']}"

    # query with returnMetadata=False
    result = conn.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                queryVector=query_vector, topK=top_k, returnMetadata=False)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    for vector in result['vectors']:
        assert 'metadata' not in vector, \
            f"vector {vector['key']} should not have 'metadata' field when returnMetadata=False"

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_put_vectors_malformed_metadata():
    """Test that vectors with malformed JSON metadata are skipped."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 8
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # all vectors have malformed metadata - bail on first error
    bad_vectors = [
        {
            'key': f'bad-{i}',
            'data': generate_data(dimension, i),
            'metadata': '{"info": {"value": "missing end quote}}'
        }
        for i in range(3)
    ]
    assert_put_vectors_validation_error(conn,
        'vectors[0].metadata',
        vectorBucketName=bucket_name, indexName=index_name, vectors=bad_vectors)

    # verify no vectors were inserted
    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result.get('vectors', [])) == 0

    # mix of good and bad metadata - bail on first bad one
    good_vectors = [
        {
            'key': f'good-{i}',
            'data': generate_data(dimension, i),
            'metadata': json.dumps({'info': f'value-{i}'})
        }
        for i in range(3)
    ]
    mixed_vectors = good_vectors + bad_vectors
    assert_put_vectors_validation_error(conn,
        'vectors[3].metadata',
        vectorBucketName=bucket_name, indexName=index_name, vectors=mixed_vectors)

    # verify no vectors were inserted (all-or-nothing)
    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result.get('vectors', [])) == 0

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_put_vectors_null_metadata_value():
    """Test that vectors with null metadata values are rejected."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # null value in metadata field
    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': '{"color": null}'},
    ]
    assert_put_vectors_validation_error(conn,
        'vectors[0].metadata.color',
        vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)

    # null among valid fields
    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': '{"genre": "rock", "year": null}'},
    ]
    assert_put_vectors_validation_error(conn,
        'vectors[0].metadata.year',
        vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)

    # valid vector followed by null vector - all-or-nothing
    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({'color': 'red'})},
        {'key': 'v1', 'data': generate_data(dimension, 1),
         'metadata': '{"color": null}'},
    ]
    assert_put_vectors_validation_error(conn,
        'vectors[1].metadata.color',
        vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)

    # verify no vectors were inserted
    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result.get('vectors', [])) == 0

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_put_vectors_invalid_vector_names_after_vectors():
    """Test that an invalid vector is reported with its path also when the names of
    the vector bucket and index follow the vectors in the body of the request."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    with put_vectors_names_after_vectors(conn):
        # invalid first vector
        vectors = [
            {'key': 'v0', 'data': generate_data(dimension, 0),
             'metadata': '{"color": null}'},
            {'key': 'v1', 'data': generate_data(dimension, 1)},
        ]
        assert_put_vectors_validation_error(conn,
            'vectors[0].metadata.color',
            vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)

        # valid vector followed by an invalid one
        vectors = [
            {'key': 'v0', 'data': generate_data(dimension, 0),
             'metadata': json.dumps({'color': 'red'})},
            {'key': 'v1', 'data': generate_data(dimension, 1),
             'metadata': '{"color": "red", "color": "blue"}'},
            {'key': 'v2', 'data': generate_data(dimension, 2)},
        ]
        assert_put_vectors_validation_error(conn,
            'vectors[1].metadata.color',
            vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)

        # verify no vectors were inserted
        result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert len(result.get('vectors', [])) == 0

        # valid vectors are inserted when the names follow them
        vectors = [
            {'key': 'v0', 'data': generate_data(dimension, 0),
             'metadata': json.dumps({'color': 'red'})},
            {'key': 'v1', 'data': generate_data(dimension, 1)},
        ]
        result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert sorted(vector['key'] for vector in result.get('vectors', [])) == ['v0', 'v1']

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.vector_test
def test_put_vectors_invalid_vector_nonexistent_index():
    """Test that an invalid vector is reported with its path also when the index, or the
    vector bucket, do not exist. The vectors are validated when the request is parsed,
    before its index is looked up."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'no-such-index'
    invalid_vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0)},
        {'key': 'v1', 'data': generate_data(dimension, 1),
         'metadata': '{"color": null}'},
    ]
    valid_vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0)},
        {'key': 'v1', 'data': generate_data(dimension, 1),
         'metadata': json.dumps({'color': 'red'})},
    ]

    # the index does not exist
    assert_put_vectors_validation_error(conn,
        'vectors[1].metadata.color',
        vectorBucketName=bucket_name, indexName=index_name, vectors=invalid_vectors)
    # valid vectors fail, since the index does not exist, and not as a validation error
    with pytest.raises(conn.exceptions.ClientError) as exc_info:
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=valid_vectors)
    assert exc_info.value.response['Error']['Code'] != 'ValidationException'

    # the vector bucket does not exist
    invalid_bucket_name = bucket_name + '-invalid'
    assert_put_vectors_validation_error(conn,
        'vectors[1].metadata.color',
        vectorBucketName=invalid_bucket_name, indexName=index_name, vectors=invalid_vectors)
    with pytest.raises(conn.exceptions.ClientError) as exc_info:
        conn.put_vectors(vectorBucketName=invalid_bucket_name, indexName=index_name, vectors=valid_vectors)
    assert exc_info.value.response['Error']['Code'] != 'ValidationException'

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.vector_test
def test_put_vectors_invalid_metadata_field_names():
    """Test that vectors with invalid metadata field names are rejected."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # field name with a '.'
    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({'user.name': 'alice'})},
    ]
    assert_put_vectors_validation_error(conn,
        'vectors[0].metadata.user.name',
        vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)

    # field name starting with an underscore, which is reserved for the
    # internal fields of the index
    for name in ['_key', '_data', '_metadata', '_distance', '_anything']:
        vectors = [
            {'key': 'v0', 'data': generate_data(dimension, 0),
             'metadata': json.dumps({name: 'alice'})},
        ]
        assert_put_vectors_validation_error(conn,
            f'vectors[0].metadata.{name}',
            vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)

    # empty field name
    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({'': 'alice'})},
    ]
    assert_put_vectors_validation_error(conn,
        'vectors[0].metadata.',
        vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)

    # a metadata field name is not bounded in length - only the names declared at
    # CreateIndex are. the document as a whole is guarded by its size and by the
    # number of fields it may hold. an underscore that is not the first character
    # is fine too
    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({'k'*64: 'alice', 'j'*512: 'carol',
                                 'user_name': 'bob', 'key': 'v0'})},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # the nested fields are not validated
    vectors = [
        {'key': 'v1', 'data': generate_data(dimension, 1),
         'metadata': json.dumps({'info': {'_key': 'x', 'a.b': 'y', 'k'*64: 'z'}})},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_metadata_field_names_with_special_characters():
    """Test that a metadata key name is only restricted by the documented rules.
    Any other name is stored, returned and filtered on as it was given - which is
    also what the AWS API does with all of these names."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    names = [
        'my key',        # a space
        ' mykey ',       # leading and trailing spaces
        '"mykey"',       # wrapped in double quotes
        '`my-key`',      # wrapped in backticks
        'my`key',        # a backtick inside
        "'mykey'",       # wrapped in single quotes
        "my'key",        # a single quote inside
        'my"key',        # a double quote inside
        'MyKey',         # mixed case
        'select',        # a SQL keyword
        '1key',          # a leading digit
        'user_name',     # an underscore that is not the first character
        'k'*63,          # the bound that applies to a declared key name
        'k'*200,         # which does not apply to a metadata document's keys
    ]

    vectors = [
        {'key': f'v{i}', 'data': generate_data(dimension, i),
         'metadata': json.dumps({name: 'example'})}
        for i, name in enumerate(names)
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # the names are returned exactly as they were stored
    result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                              keys=[f'v{i}' for i in range(len(names))], returnMetadata=True)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    returned = {v['key']: list(json.loads(v['metadata']).keys()) for v in result['vectors']}
    for i, name in enumerate(names):
        assert returned[f'v{i}'] == [name], \
            f"expected {name!r} to be returned as is, but got {returned[f'v{i}']}"

    # and each one can be filtered on
    query_vector = generate_data(dimension, 0)
    for i, name in enumerate(names):
        result = conn.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                    queryVector=query_vector, topK=len(names),
                                    filter={name: {'$eq': 'example'}})
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        keys = sorted([v['key'] for v in result['vectors']])
        assert keys == [f'v{i}'], f"filter on {name!r} matched {keys}"

    log.info('test_metadata_field_names_with_special_characters: verified %d names', len(names))

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.index_test
def test_declared_key_with_backtick_rejected():
    """Test that a metadata key holding a backtick anywhere - wrapped, inside,
    leading, trailing or on its own - is rejected at CreateIndex. Lance fails
    to write a column whose name holds a backtick, so without this rule the
    failure would surface as an internal error at PutVectors, long after the
    index was created. The same names are fine as keys of a metadata document,
    since those never become columns."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    common = dict(vectorBucketName=bucket_name, dataType='float32',
                  dimension=dimension, distanceMetric='euclidean')

    # the backtick in every position
    names = ['`backticked`', 'my`key', '`lead', 'trail`', '`']

    # rejected in either of the declared lists
    for i, name in enumerate(names):
        assert_create_index_validation_error(conn,
            'metadataConfiguration.filterableMetadataKeys[0].name',
            indexName=f'backticks-filterable-{i}',
            metadataConfiguration={'filterableMetadataKeys': [{'name': name}]}, **common)
        assert_create_index_validation_error(conn,
            'metadataConfiguration.nonFilterableMetadataKeys[0]',
            indexName=f'backticks-nonfilterable-{i}',
            metadataConfiguration={'nonFilterableMetadataKeys': [name]}, **common)

    # but stored, returned and filtered on as keys of the metadata document,
    # since those never become columns
    index_name = 'backticks-json'
    result = conn.create_index(indexName=index_name, **common)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    vectors = [
        {'key': f'v{i}', 'data': generate_data(dimension, i),
         'metadata': json.dumps({name: 'example'})}
        for i, name in enumerate(names)
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                              keys=[f'v{i}' for i in range(len(names))], returnMetadata=True)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    returned = {v['key']: list(json.loads(v['metadata']).keys()) for v in result['vectors']}
    for i, name in enumerate(names):
        assert returned[f'v{i}'] == [name], \
            f"expected {name!r} to be returned as is, but got {returned[f'v{i}']}"

    query_vector = generate_data(dimension, 0)
    for i, name in enumerate(names):
        result = conn.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                    queryVector=query_vector, topK=len(names),
                                    filter={name: {'$eq': 'example'}})
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        keys = sorted([v['key'] for v in result['vectors']])
        assert keys == [f'v{i}'], f"filter on {name!r} matched {keys}"

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_filter_non_ascii_names_and_values():
    """Test filtering on non-ascii metadata key names and values, on both the
    filterable column path and the metadata JSON path. The filter object is read
    into a string and parsed again on the way in, so this guards that round trip
    against re-escaping the text. (See raw_utf8 in JSONObj::init.)"""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': [
            {'name': 'café'}, {'name': 'genre'}]})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({'café': 'example', 'המפתח שלי': 'example',
                                 'genre': 'café', 'tag': 'café'})},
        {'key': 'v1', 'data': generate_data(dimension, 1),
         'metadata': json.dumps({'café': 'other', 'המפתח שלי': 'other',
                                 'genre': 'rock', 'tag': 'rock'})},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)

    def query_keys(filter_expr):
        result = conn.query_vectors(
            vectorBucketName=bucket_name, indexName=index_name,
            queryVector=query_vector, topK=10, filter=filter_expr)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        return sorted([v['key'] for v in result['vectors']])

    # a non-ascii key name, as a filterable column and as a JSON metadata key
    assert query_keys({'café': 'example'}) == ['v0']
    assert query_keys({'המפתח שלי': 'example'}) == ['v0']

    # a non-ascii value, on both paths
    assert query_keys({'genre': 'café'}) == ['v0']
    assert query_keys({'tag': 'café'}) == ['v0']

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_filterable_keys_with_special_characters():
    """Test filtering on filterable metadata keys whose names are not plain
    identifiers. A filterable key becomes a column of the index table, and the
    column name is parsed by datafusion as a SQL identifier: unless it is quoted,
    a filter on 'Genre' would reference a column named 'genre', which does not
    exist, and a name wrapped in quotes or backticks would be unwrapped."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    # 'Genre' and 'genre' are two different keys, and so two different columns
    filterable_keys = [
        {'name': 'Genre'},
        {'name': 'genre'},
        {'name': 'my key'},
        {'name': 'my"key'},
        {'name': '"quoted"'},
        {'name': "'squoted'"},
        {'name': '$or'},
        {'name': ' spaced '},
    ]
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': filterable_keys})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({'Genre': 'rock', 'genre': 'jazz', 'my key': 'a',
                                 'my"key': 'b', '"quoted"': 'c', "'squoted'": 'd',
                                 '$or': 'f', ' spaced ': 'g'})},
        {'key': 'v1', 'data': generate_data(dimension, 1),
         'metadata': json.dumps({'Genre': 'jazz', 'genre': 'rock', 'my key': 'z',
                                 'my"key': 'z', '"quoted"': 'z', "'squoted'": 'z',
                                 '$or': 'z', ' spaced ': 'z'})},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)

    def query_keys(filter_expr):
        result = conn.query_vectors(
            vectorBucketName=bucket_name, indexName=index_name,
            queryVector=query_vector, topK=10, filter=filter_expr)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        return sorted([v['key'] for v in result['vectors']])

    # key names are case sensitive, and the two columns are told apart
    assert query_keys({'Genre': 'rock'}) == ['v0']
    assert query_keys({'genre': 'rock'}) == ['v1']
    assert query_keys({'Genre': 'jazz'}) == ['v1']
    assert query_keys({'genre': 'jazz'}) == ['v0']

    # names that a SQL parser would rewrite or reject
    assert query_keys({'my key': 'a'}) == ['v0']
    assert query_keys({'my"key': 'b'}) == ['v0']
    assert query_keys({'"quoted"': 'c'}) == ['v0']
    assert query_keys({"'squoted'": 'd'}) == ['v0']
    assert query_keys({'$or': 'f'}) == ['v0']
    assert query_keys({' spaced ': 'g'}) == ['v0']

    # the other operators reach the column the same way
    assert query_keys({'Genre': {'$ne': 'rock'}}) == ['v1']
    assert query_keys({'my key': {'$in': ['a', 'b']}}) == ['v0']
    assert query_keys({'my"key': {'$exists': True}}) == ['v0', 'v1']

    log.info('test_filterable_keys_with_special_characters: verified column name quoting')

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_filter_field_names_that_are_operators():
    """Test that a metadata key named after a filter operator stays usable.
    '$and' and '$or' are the logical operators only when their value is an array
    of conditions - with any other value the name is a metadata key name, which
    is how the AWS API resolves the ambiguity."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    operator_names = ['$eq', '$ne', '$gt', '$gte', '$lt', '$lte',
                      '$in', '$nin', '$exists', '$and', '$or']
    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps(dict({name: 'example' for name in operator_names},
                                     color='red'))},
        {'key': 'v1', 'data': generate_data(dimension, 1),
         'metadata': json.dumps({'color': 'blue'})},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)
    query_args = dict(vectorBucketName=bucket_name, indexName=index_name,
                      queryVector=query_vector, topK=10)

    def query_keys(filter_expr):
        result = conn.query_vectors(filter=filter_expr, **query_args)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        return sorted([v['key'] for v in result['vectors']])

    # every operator name works as a key name, with implicit equality
    for name in operator_names:
        assert query_keys({name: 'example'}) == ['v0'], f"key name {name}"

    # and with an explicit operator applied to it
    for name in operator_names:
        assert query_keys({name: {'$eq': 'example'}}) == ['v0'], f"key name {name}"

    # with an array value, the logical operators are still operators
    assert query_keys({'$or': [{'color': 'red'}, {'color': 'blue'}]}) == ['v0', 'v1']
    assert query_keys({'$and': [{'color': 'red'}, {'$eq': 'example'}]}) == ['v0']

    # the same name in both roles in one filter: the outer '$or' takes an array
    # so it is the operator, the inner one takes an object so it is a key name
    assert query_keys({'$or': [{'$or': {'$eq': 'example'}}, {'color': 'blue'}]}) == ['v0', 'v1']

    # a malformed logical array is still rejected
    def expect_error(filter_expr):
        assert_query_vectors_validation_error(conn, 'filter', filter=filter_expr, **query_args)

    expect_error({'$and': []})
    expect_error({'$or': []})
    expect_error({'$or': ['a', 'b']})
    # and so is an unknown operator, rather than matching nothing
    expect_error({'color': {'$bogus': 'red'}})

    log.info('test_filter_field_names_that_are_operators: verified operator name handling')

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_query_vectors_invalid_filter_field_names():
    """Test that a filter field name goes through the same validation as any
    other metadata key name, and that an invalid name is reported as an error
    rather than as a filter that silently matches nothing."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({'color': 'red'})},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)
    query_args = dict(vectorBucketName=bucket_name, indexName=index_name,
                      queryVector=query_vector, topK=5)

    def expect_error(filter_expr):
        assert_query_vectors_validation_error(conn, 'filter', filter=filter_expr, **query_args)

    # reserved for the internal columns of the index
    for name in ['_key', '_data', '_metadata', '_distance', '_', '_anything']:
        expect_error({name: 'x'})

    # reserved for addressing into a nested metadata document
    expect_error({'user.name': 'x'})

    # empty. note that a long name is NOT an error here: only the names declared
    # at CreateIndex are bounded in length, so a filter may name a longer key
    expect_error({'': 'x'})

    # the same names nested inside a logical operator
    expect_error({'$and': [{'color': 'red'}, {'_key': 'x'}]})
    expect_error({'$or': [{'color': 'red'}, {'user.name': 'x'}]})

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_put_vectors_duplicate_metadata_field_names():
    """Test that vectors holding the same metadata field more than once are rejected."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    try:
        _create_vector_bucket(conn, bucket_name)

        index_name = 'test-index'
        result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                   dataType='float32', dimension=dimension, distanceMetric='euclidean',
                                   metadataConfiguration={'filterableMetadataKeys': [{'name': 'genre'}]})
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # note that the metadata is not built with a JSON encoder here, since it would
        # keep only one of the values of a duplicated field
        vectors = [
            {'key': 'v0', 'data': generate_data(dimension, 0),
             'metadata': '{"color": "red", "color": "blue"}'},
        ]
        assert_put_vectors_validation_error(conn,
            'vectors[0].metadata.color',
            vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)

        # the same, for a filterable field
        vectors = [
            {'key': 'v1', 'data': generate_data(dimension, 1),
             'metadata': '{"genre": "rock", "genre": "jazz"}'},
        ]
        assert_put_vectors_validation_error(conn,
            'vectors[0].metadata.genre',
            vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)

        # none of the vectors was added
        result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert len(result.get('vectors', [])) == 0

    finally:
        _cleanup_vector_bucket(conn, bucket_name)

@pytest.mark.vector_test
def test_put_vectors_metadata_limits():
    """Test the limits on the number of metadata fields and on the metadata size."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # 50 metadata fields are allowed
    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({f'key-{i}': i for i in range(50)})},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # more than 50 metadata fields are rejected
    vectors = [
        {'key': 'v1', 'data': generate_data(dimension, 1),
         'metadata': json.dumps({f'key-{i}': i for i in range(51)})},
    ]
    assert_put_vectors_validation_error(conn,
        'vectors[0].metadata',
        vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)

    # nested fields are not counted, only the top level ones
    nested = {f'key-{i}': i for i in range(49)}
    nested['info'] = {f'nested-{i}': i for i in range(50)}
    vectors = [
        {'key': 'v2', 'data': generate_data(dimension, 2), 'metadata': json.dumps(nested)},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # metadata of more than 40KB is rejected
    vectors = [
        {'key': 'v3', 'data': generate_data(dimension, 3),
         'metadata': json.dumps({'big': 'x'*(40*1024)})},
    ]
    assert_put_vectors_validation_error(conn,
        'vectors[0].metadata',
        vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)

    # cleanup
    _ = conn.delete_index(vectorBucketName=bucket_name, indexName=index_name)
    _ = conn.delete_vector_bucket(vectorBucketName=bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.vector_test
def test_put_vectors_payload_size():
    """Test that the payload of a request may be larger than 1MB,
    and that it is limited by rgw_s3vector_max_request_size (20MB by default)."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 256
    num_vectors = 500
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # a payload of more than 1MB is allowed
    vectors = generate_vectors(num_vectors, dimension)
    assert len(json.dumps(vectors)) > 1024*1024
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    vector_ids = [v['key'] for v in vectors[:100]]
    verify_get_vectors(conn, bucket_name, index_name, vector_ids, expected_dimension=dimension)

    # a payload of more than 20MB is rejected
    vectors = [
        {'key': f'big-{i}', 'data': generate_data(dimension, i),
         'metadata': json.dumps({'big': 'x'*(39*1024)})}
        for i in range(num_vectors)
    ]
    assert len(json.dumps(vectors)) > 20*1024*1024
    with pytest.raises(conn.exceptions.ClientError) as exc_info:
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert exc_info.value.response['Error']['Code'] == 'EntityTooLarge'
    assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 400

    # cleanup
    _ = conn.delete_index(vectorBucketName=bucket_name, indexName=index_name)
    _ = conn.delete_vector_bucket(vectorBucketName=bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.vector_test
def test_put_vectors_missing_filterable_fields():
    """Test that vectors with missing filterable metadata fields are inserted with nulls."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    filterable_keys = [
        {'name': 'genre', 'type': 'String'},
        {'name': 'year', 'type': 'Number'},
        {'name': 'popular', 'type': 'Boolean'}
    ]
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': filterable_keys})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = [
        {
            'key': 'all-fields',
            'data': generate_data(dimension, 0),
            'metadata': json.dumps({'genre': 'rock', 'year': 2000, 'popular': True})
        },
        {
            'key': 'some-fields',
            'data': generate_data(dimension, 1),
            'metadata': json.dumps({'genre': 'jazz'})
        },
        {
            'key': 'no-filterable-fields',
            'data': generate_data(dimension, 2),
            'metadata': json.dumps({'artist': 'someone'})
        },
        {
            'key': 'no-metadata',
            'data': generate_data(dimension, 3),
        },
        {
            'key': 'nested-field',
            'data': generate_data(dimension, 4),
            'metadata': json.dumps({'info': {'genre': 'blues', 'year': 1990}})
        },
    ]

    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    all_keys = [v['key'] for v in vectors]
    result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                             keys=all_keys, returnMetadata=True)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == 5

    by_key = {v['key']: v for v in result['vectors']}

    md = json.loads(by_key['all-fields']['metadata'])
    assert md['genre'] == 'rock'
    assert md['year'] == 2000
    assert md['popular'] is True

    md = json.loads(by_key['some-fields']['metadata'])
    assert md['genre'] == 'jazz'
    assert 'year' not in md
    assert 'popular' not in md

    md = json.loads(by_key['no-filterable-fields']['metadata'])
    assert 'genre' not in md
    assert md['artist'] == 'someone'
    assert 'year' not in md
    assert 'popular' not in md

    assert 'metadata' not in by_key['no-metadata']

    # nested fields with filterable key names should not be found at top level
    md = json.loads(by_key['nested-field']['metadata'])
    assert 'genre' not in md
    assert 'year' not in md
    assert 'popular' not in md
    assert md['info']['genre'] == 'blues'
    assert md['info']['year'] == 1990

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_put_vectors_invalid_filterable_types():
    """Test that vectors with wrong types for filterable fields fail with ValidationException.
    Each invalid type mismatch is tested individually since PutVectors is all-or-nothing."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    filterable_keys = [
        {'name': 'genre'},
        {'name': 'year', 'type': 'Number'},
        {'name': 'popular', 'type': 'Boolean'},
        {'name': 'tags', 'type': 'StringList'},
        {'name': 'scores', 'type': 'NumberList'},
    ]
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': filterable_keys})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # correct types should succeed
    correct_vector = [{
        'key': 'correct-types',
        'data': generate_data(dimension, 0),
        'metadata': json.dumps({
            'genre': 'rock', 'year': 2000, 'popular': True,
            'tags': ['a', 'b'], 'scores': [1.0, 2.0]
        })
    }]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=correct_vector)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # string for number field
    assert_put_vectors_validation_error(conn, 'vectors[0].metadata.year',
        vectorBucketName=bucket_name, indexName=index_name, vectors=[{
            'key': 'string-for-number',
            'data': generate_data(dimension, 1),
            'metadata': json.dumps({'year': 'not-a-number'})
        }])

    # number for string field - should succeed (number is coerced to string)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=[{
        'key': 'number-for-string',
        'data': generate_data(dimension, 2),
        'metadata': json.dumps({'genre': 12345})
    }])
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # string for boolean field
    assert_put_vectors_validation_error(conn, 'vectors[0].metadata.popular',
        vectorBucketName=bucket_name, indexName=index_name, vectors=[{
            'key': 'string-for-boolean',
            'data': generate_data(dimension, 3),
            'metadata': json.dumps({'popular': 'yes'})
        }])

    # list for scalar field
    assert_put_vectors_validation_error(conn, 'vectors[0].metadata.genre',
        vectorBucketName=bucket_name, indexName=index_name, vectors=[{
            'key': 'list-for-scalar',
            'data': generate_data(dimension, 4),
            'metadata': json.dumps({'genre': ['rock', 'pop']})
        }])

    # scalar for list field
    assert_put_vectors_validation_error(conn, 'vectors[0].metadata.tags',
        vectorBucketName=bucket_name, indexName=index_name, vectors=[{
            'key': 'scalar-for-list',
            'data': generate_data(dimension, 5),
            'metadata': json.dumps({'tags': 'single-tag'})
        }])

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_put_vectors_must_exist():
    """Test the mustExist flag on filterable metadata keys."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    filterable_keys = [
        {'name': 'genre', 'mustExist': True},
        {'name': 'year', 'type': 'Number', 'mustExist': True},
        {'name': 'popular', 'type': 'Boolean'},
    ]
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': filterable_keys})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # all required fields present - should succeed
    vectors = [
        {
            'key': f'v{i}',
            'data': generate_data(dimension, i),
            'metadata': json.dumps({'genre': f'genre-{i}', 'year': 2000 + i})
        }
        for i in range(3)
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # verify vectors were inserted
    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == 3

    # missing required field - should fail
    vectors_with_missing = [
        {
            'key': 'ok-row',
            'data': generate_data(dimension, 10),
            'metadata': json.dumps({'genre': 'rock', 'year': 2020})
        },
        {
            'key': 'ok-row-2',
            'data': generate_data(dimension, 11),
            'metadata': json.dumps({'genre': 'jazz', 'year': 2021})
        },
        {
            'key': 'bad-row-nested-ok',
            'data': generate_data(dimension, 12),
            'metadata': json.dumps({'popular': True, 'info': {'genre': 'blues', 'year': 1990}})
        },
    ]
    assert_put_vectors_validation_error(conn, 'vectors[2].metadata.genre',
        vectorBucketName=bucket_name, indexName=index_name, vectors=vectors_with_missing)

    # same scenario but with mustExist=false - should succeed
    _ = conn.delete_index(vectorBucketName=bucket_name, indexName=index_name)

    filterable_keys_nullable = [
        {'name': 'genre', 'mustExist': False},
        {'name': 'year', 'type': 'Number', 'mustExist': False},
        {'name': 'popular', 'type': 'Boolean'},
    ]
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': filterable_keys_nullable})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors_with_missing)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # verify all vectors were inserted
    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == 3

    # vector without metadata and mustExist=true - should fail
    _ = conn.delete_index(vectorBucketName=bucket_name, indexName=index_name)

    filterable_keys_not_null = [
        {'name': 'genre', 'mustExist': True},
        {'name': 'popular', 'type': 'Boolean'},
    ]
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': filterable_keys_not_null})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors_no_metadata = [
        {
            'key': 'with-metadata',
            'data': generate_data(dimension, 20),
            'metadata': json.dumps({'genre': 'rock'})
        },
        {
            'key': 'no-metadata',
            'data': generate_data(dimension, 21),
        },
    ]
    assert_put_vectors_validation_error(conn, 'vectors[1].metadata.genre',
        vectorBucketName=bucket_name, indexName=index_name, vectors=vectors_no_metadata)

    # same but with mustExist=false - should succeed
    _ = conn.delete_index(vectorBucketName=bucket_name, indexName=index_name)

    filterable_keys_all_null = [
        {'name': 'genre', 'mustExist': False},
        {'name': 'popular', 'type': 'Boolean'},
    ]
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': filterable_keys_all_null})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors_no_metadata)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name, maxResults=100)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == 2

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test

def test_background_index_rebuild():
    """Test that vector index is rebuilt in the background when unindexed rows exceed threshold.
    The default threshold is 256 rows. We insert 500 vectors (above the minimum required for index creation)
    and wait for the background manager to build the vector index."""
    _grant_admin_caps()
    dimension = 32
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    index_name = 'rebuild-test-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name, dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    batch_size = 100
    total_vectors = 500

    # Pause the background rebuild worker while we load data and snapshot the
    # pre-rebuild state. Setting rgw_s3vector_max_concurrent_rebuilds=0 makes the
    # worker skip its table scan entirely (rgw_s3vector_background.cc: "background
    # rebuilds paused"), so it builds no index AND does not consume the table's
    # pending mutation counters. Without this the pre-rebuild assertions below
    # (numIndexSegments==0, numUnindexedRows==total) are racy: the FIRST rebuild
    # of a table is not gated by the cooldown, so on a fast cluster the worker
    # fires the moment the row count crosses the threshold, mid-load.
    set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
    # block until the daemon has actually applied it (config push is async); the
    # admin API reports the same cct value the worker's scan reads.
    wait_for_max_concurrent_rebuilds(0)
    try:
        # insert 500 vectors in batches (exceeds default threshold of 256 and
        # the minimum required for reliable index creation)
        for batch_start in range(0, total_vectors, batch_size):
            batch_end = min(batch_start + batch_size, total_vectors)
            vectors = generate_vectors(batch_end - batch_start, dimension)
            # offset keys to avoid duplicates across batches
            for i, v in enumerate(vectors):
                v['key'] = f'vec-{batch_start + i}'
            result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # verify no index exists before rebuild (deterministic: worker paused)
        stats = get_index_stats(conn, bucket_name, index_name)
        log.info('pre-rebuild stats: %s', stats)
        assert stats['numIndexSegments'] == 0, 'index should not exist before rebuild'
        assert stats['numUnindexedRows'] == total_vectors

        # resume the worker: the 500 pending inserts survived the pause (skipped
        # scans don't consume counters), so the next scan spawns the rebuild.
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)

        # poll until background rebuild completes (unindexed ratio below threshold)
        stats = wait_for_index_rebuild(conn, bucket_name, index_name)
        assert stats['numIndexedRows'] >= total_vectors * 0.9
    finally:
        # always resume so a failure above doesn't leave the worker paused for
        # subsequent tests in the suite
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)

    # verify query works after rebuild — just check the response is valid
    top_k = 10
    query_vector = generate_data(dimension, 42)
    result = conn.query_vectors(vectorBucketName=bucket_name, indexName=index_name, queryVector=query_vector, topK=top_k)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == top_k

    # verify we can get specific vectors
    verify_get_vectors(conn, bucket_name, index_name, ['vec-0', 'vec-250', 'vec-499'], expected_dimension=dimension)

    # cleanup
    _clean_s3_objects_for_vector_bucket(bucket_name)
    _ = _delete_vector_bucket(conn, bucket_name)



def test_query_consistency_before_and_after_index_build():
    """Verify that query_vectors returns consistent nearest-neighbour results
    whether the vector index has been built (ANN path) or not (brute-force
    flat-scan path).

    This is the core correctness invariant: the ANN index must agree with the
    brute-force ground truth on the nearest neighbours.  A bug in distance-
    metric selection, vector ingestion order, or IVF partition assignment
    during the build would cause the ANN path to diverge silently — the test
    suite would not catch it without this check.

    Strategy:
      1. Pause the rebuild worker, insert 500 vectors, assert numIndexSegments==0
         so the first query provably uses the brute-force flat scan.
      2. Query with a fixed vector and record the result (brute-force ground truth).
      3. Resume the worker and wait for the rebuild (numIndexSegments > 0).
      4. Query with the exact same vector and record the result (ANN path).
      5. Assert:
         - The true nearest neighbour (the stored query vector) is in the ANN top-k.
         - At least 80 % of the brute-force top-k keys appear in the ANN top-k
           (recall check — IVF_FLAT is exact so this should be 100%, threshold is 80%).
    """
    _grant_admin_caps()
    dimension = 32
    total_vectors = 500
    top_k = 10
    conn = connection()
    bucket_name = gen_bucket_name()
    index_name = 'consistency-test-index'
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension,
                               distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # Deterministic, well-separated data: vector N is centred on N in every
    # dimension (plus a little noise), so its nearest neighbour is unambiguous.
    # generate_vectors() is not usable here: it restarts the centre at 0 for each
    # batch, which leaves several keys drawn from the same distribution and makes
    # the top-1 result random.
    # The query is the stored vector 250 itself, generated once and reused for
    # both queries, so the nearest neighbour is vec-250 on both paths.
    rng = random.Random(1234)
    all_vectors = [{'key': f'vec-{n}',
                    'data': {'float32': [n + rng.gauss(0.0, 0.01) for _ in range(dimension)]}}
                   for n in range(total_vectors)]
    query_vector = all_vectors[250]['data']

    # pause the worker before inserting so we can assert brute-force path
    set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
    wait_for_max_concurrent_rebuilds(0)
    try:
        batch_size = 100
        for batch_start in range(0, total_vectors, batch_size):
            result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                      vectors=all_vectors[batch_start:batch_start + batch_size])
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # ── Step 1: confirm brute-force path (no index) ───────────────────────
        stats = get_index_stats(conn, bucket_name, index_name)
        assert stats['numIndexSegments'] == 0, \
            'index must not exist yet (worker paused) — query will use brute-force'
        assert stats['numUnindexedRows'] == total_vectors

        # ── Step 2: brute-force query ─────────────────────────────────────────
        result = conn.query_vectors(vectorBucketName=bucket_name,
                                    indexName=index_name,
                                    queryVector=query_vector,
                                    topK=top_k)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert len(result['vectors']) == top_k
        brute_force_keys = [v['key'] for v in result['vectors']]
        log.info('brute-force top-%d: %s', top_k, brute_force_keys)

        # ── Step 3: rebuild ───────────────────────────────────────────────────
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)
        wait_for_index_rebuild(conn, bucket_name, index_name)

        stats = get_index_stats(conn, bucket_name, index_name)
        assert stats['numIndexSegments'] > 0, 'ANN index must exist after rebuild'
        log.info('post-rebuild stats: %s', stats)

        # ── Step 4: ANN query ─────────────────────────────────────────────────
        result = conn.query_vectors(vectorBucketName=bucket_name,
                                    indexName=index_name,
                                    queryVector=query_vector,
                                    topK=top_k)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert len(result['vectors']) == top_k
        ann_keys = [v['key'] for v in result['vectors']]
        log.info('ANN top-%d: %s', top_k, ann_keys)

        # ── Step 5: consistency assertions ────────────────────────────────────
        # the query is the stored vector 250, so the brute-force path must
        # return it first; the ANN path must still return it within its top-k.
        # The exact ORDER of near neighbours is not compared: adjacent vectors
        # may swap places due to floating-point tie-breaking.
        assert brute_force_keys[0] == 'vec-250', (
            f'brute-force top-1 is {brute_force_keys[0]}, expected vec-250 '
            f'(the stored vector used as the query)')
        assert 'vec-250' in ann_keys, (
            f'the true nearest neighbour vec-250 is missing from the ANN top-{top_k}: '
            f'{ann_keys}. The ANN index disagrees with ground truth.')

        # recall: at least 80 % overlap between the two top-k sets
        brute_force_set = set(brute_force_keys)
        ann_set = set(ann_keys)
        overlap = len(brute_force_set & ann_set)
        recall = overlap / top_k
        log.info('ANN recall@%d: %.0f%% (%d/%d keys match brute-force)',
                 top_k, recall * 100, overlap, top_k)
        assert recall >= 0.8, (
            f'ANN recall@{top_k} is {recall:.0%} — too low. '
            f'Brute-force: {brute_force_keys}, ANN: {ann_keys}')

    finally:
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        _clean_s3_objects_for_vector_bucket(bucket_name)
        _ = _delete_vector_bucket(conn, bucket_name)


def test_query_vectors_filter():
    """Test metadata filtering during vector queries."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    filterable_keys = [
        {'name': 'genre'},
        {'name': 'year', 'type': 'Number'},
        {'name': 'popular', 'type': 'Boolean'},
    ]
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': filterable_keys})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({'genre': 'rock', 'year': 2020, 'popular': True, 'color': 'red'})},
        {'key': 'v1', 'data': generate_data(dimension, 1),
         'metadata': json.dumps({'genre': 'jazz', 'year': 2019, 'popular': False, 'color': 'blue'})},
        {'key': 'v2', 'data': generate_data(dimension, 2),
         'metadata': json.dumps({'genre': 'rock', 'year': 2018, 'popular': True, 'color': 'red'})},
        {'key': 'v3', 'data': generate_data(dimension, 3),
         'metadata': json.dumps({'genre': 'pop', 'year': 2021, 'popular': False, 'color': 'green'})},
        {'key': 'v4', 'data': generate_data(dimension, 4),
         'metadata': json.dumps({'genre': 'jazz', 'year': 2020, 'popular': True, 'color': 'red'})},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)
    top_k = 10

    def query_keys(filter_expr):
        result = conn.query_vectors(
            vectorBucketName=bucket_name, indexName=index_name,
            queryVector=query_vector, topK=top_k, filter=filter_expr)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        return sorted([v['key'] for v in result['vectors']])

    # implicit equality
    assert query_keys({'genre': 'rock'}) == ['v0', 'v2']

    # explicit $eq
    assert query_keys({'genre': {'$eq': 'rock'}}) == ['v0', 'v2']

    # $ne
    assert query_keys({'genre': {'$ne': 'rock'}}) == ['v1', 'v3', 'v4']

    # $gt
    assert query_keys({'year': {'$gt': 2019}}) == ['v0', 'v3', 'v4']

    # range: $gte + $lte
    assert query_keys({'year': {'$gte': 2019, '$lte': 2020}}) == ['v0', 'v1', 'v4']

    # $in
    assert query_keys({'genre': {'$in': ['rock', 'jazz']}}) == ['v0', 'v1', 'v2', 'v4']

    # $nin
    assert query_keys({'genre': {'$nin': ['rock']}}) == ['v1', 'v3', 'v4']

    # $exists
    assert query_keys({'genre': {'$exists': True}}) == ['v0', 'v1', 'v2', 'v3', 'v4']

    # boolean filter
    assert query_keys({'popular': True}) == ['v0', 'v2', 'v4']

    # $and
    assert query_keys({'$and': [{'genre': 'rock'}, {'year': {'$gt': 2019}}]}) == ['v0']

    # $or
    assert query_keys({'$or': [{'genre': 'rock'}, {'genre': 'jazz'}]}) == ['v0', 'v1', 'v2', 'v4']

    # implicit AND (multiple top-level fields)
    assert query_keys({'genre': 'jazz', 'popular': True}) == ['v4']

    # mixed $and: column filter (genre) + JSON metadata filter (color)
    assert query_keys({'$and': [{'genre': 'rock'}, {'color': 'red'}]}) == ['v0', 'v2']
    assert query_keys({'$and': [{'genre': 'jazz'}, {'color': 'red'}]}) == ['v4']

    # implicit AND with mixed column + JSON fields
    assert query_keys({'genre': 'rock', 'color': 'red'}) == ['v0', 'v2']

    # nested $and: both inner $ands mix column and JSON fields
    assert query_keys({'$and': [
        {'$and': [{'genre': 'rock'}, {'color': 'red'}]},
        {'$and': [{'year': {'$gt': 2019}}, {'color': 'red'}]}
    ]}) == ['v0']

    # nested $or inside $and: each $or is homogeneous (column-only or JSON-only)
    assert query_keys({'$and': [
        {'$or': [{'genre': 'rock'}, {'genre': 'jazz'}]},
        {'color': 'red'}
    ]}) == ['v0', 'v2', 'v4']

    # mixed $or: column + JSON fields should be rejected
    assert_query_vectors_validation_error(
        conn, 'filter',
        vectorBucketName=bucket_name, indexName=index_name,
        queryVector=query_vector, topK=top_k,
        filter={'$or': [{'genre': 'rock'}, {'color': 'red'}]})

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_query_vectors_post_filtering():
    """Test that postFiltering forces all filtering through JSON post-filtering."""
    # The candidate count must not depend on a previous test or cluster config.
    set_rgw_config_option('rgw_s3vector_topk_post_filter_factor', 1)
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    try:
        _ensure_s3_bucket_for_vector_bucket(bucket_name)
        result = conn.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        index_name = 'test-index'
        filterable_keys = [
            {'name': 'genre'},
            {'name': 'year', 'type': 'Number'},
            {'name': 'popular', 'type': 'Boolean'},
        ]
        result = conn.create_index(
            vectorBucketName=bucket_name, indexName=index_name,
            dataType='float32', dimension=dimension, distanceMetric='euclidean',
            metadataConfiguration={'filterableMetadataKeys': filterable_keys})
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # Fixed vectors make the distance order v0, v1, v2, v3. With
        # oversampling disabled, post-filtering topK=3 excludes the distant v3.
        vectors = [
            {'key': 'v0', 'data': {'float32': [0.0] * dimension},
             'metadata': json.dumps({'genre': 'rock', 'year': 2020, 'popular': True, 'color': 'red'})},
            {'key': 'v1', 'data': {'float32': [1.0] * dimension},
             'metadata': json.dumps({'genre': 'jazz', 'year': 2019, 'popular': False, 'color': 'blue'})},
            {'key': 'v2', 'data': {'float32': [2.0] * dimension},
             'metadata': json.dumps({'genre': 'jazz', 'year': 2018, 'popular': True, 'color': 'green'})},
            {'key': 'v3', 'data': {'float32': [10.0] * dimension},
             'metadata': json.dumps({'genre': 'rock', 'year': 2021, 'popular': False, 'color': 'red'})},
        ]
        result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        query_vector = {'float32': [0.0] * dimension}

        def query_keys(filter_expr, top_k, post_filtering=False):
            kwargs = dict(vectorBucketName=bucket_name, indexName=index_name,
                          queryVector=query_vector, topK=top_k, filter=filter_expr)
            if post_filtering:
                kwargs['postFiltering'] = True
            result = conn.query_vectors(**kwargs)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            return sorted([v['key'] for v in result['vectors']])

        # pre-filtering on genre=rock with topK=2 returns both rock vectors
        assert query_keys({'genre': 'rock'}, top_k=2) == ['v0', 'v3']
        # post-filtering with topK=3 only sees the 3 nearest (v0, v1, v2), so v3 is excluded
        assert query_keys({'genre': 'rock'}, top_k=3, post_filtering=True) == ['v0']

        # post-filtering allows mixed $or (column + JSON fields)
        assert query_keys({'$or': [{'genre': 'rock'}, {'color': 'blue'}]}, top_k=10, post_filtering=True) == ['v0', 'v1', 'v3']
    finally:
        _cleanup_vector_bucket(conn, bucket_name)

@pytest.mark.vector_test
def test_query_vectors_filter_nonfilterable():
    """Test that filtering on non-filterable keys is rejected."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'nonFilterableMetadataKeys': ['secret']})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({'secret': 'hidden'})},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)
    with pytest.raises(conn.exceptions.ClientError) as exc_info:
        conn.query_vectors(
            vectorBucketName=bucket_name, indexName=index_name,
            queryVector=query_vector, topK=5, filter={'secret': 'hidden'})
    assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 400

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_query_vectors_filter_json_metadata():
    """Test filtering on undeclared metadata fields using JSON extraction."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({'color': 'red', 'priority': 10, 'active': True})},
        {'key': 'v1', 'data': generate_data(dimension, 1),
         'metadata': json.dumps({'color': 'blue', 'priority': 3, 'active': False})},
        {'key': 'v2', 'data': generate_data(dimension, 2),
         'metadata': json.dumps({'color': 'red', 'priority': 7, 'active': True})},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)
    top_k = 10

    def query_keys(filter_expr):
        result = conn.query_vectors(
            vectorBucketName=bucket_name, indexName=index_name,
            queryVector=query_vector, topK=top_k, filter=filter_expr)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        return sorted([v['key'] for v in result['vectors']])

    # string field
    assert query_keys({'color': 'red'}) == ['v0', 'v2']

    # number field comparison
    assert query_keys({'priority': {'$gt': 5}}) == ['v0', 'v2']

    # boolean field
    assert query_keys({'active': True}) == ['v0', 'v2']

    # the JSON type of the value in the filter decides how the metadata field is
    # read, so a value of the wrong type never matches
    assert query_keys({'priority': '10'}) == []
    assert query_keys({'color': {'$eq': 42}}) == []
    assert query_keys({'active': {'$eq': 'true'}}) == []

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_query_vectors_missing_json_metadata():
    """Test filtering on JSON metadata fields that some of the vectors do not have."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # v2 has metadata without a "color" field, and v3 has no metadata at all
    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({'color': 'red'})},
        {'key': 'v1', 'data': generate_data(dimension, 1),
         'metadata': json.dumps({'color': 'blue'})},
        {'key': 'v2', 'data': generate_data(dimension, 2),
         'metadata': json.dumps({'shape': 'round'})},
        {'key': 'v3', 'data': generate_data(dimension, 3)},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)
    top_k = 10

    def query_keys(filter_expr):
        result = conn.query_vectors(
            vectorBucketName=bucket_name, indexName=index_name,
            queryVector=query_vector, topK=top_k, filter=filter_expr)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        return sorted([v['key'] for v in result['vectors']])

    assert query_keys({'color': 'red'}) == ['v0']

    # a condition on a field that the vector does not have never matches,
    # including the negative operators
    assert query_keys({'color': {'$ne': 'red'}}) == ['v1']
    assert query_keys({'color': {'$nin': ['red']}}) == ['v1']

    # $exists tells the vectors without the field apart. a vector with no
    # metadata at all has no fields, so it matches $exists=false as well
    assert query_keys({'color': {'$exists': True}}) == ['v0', 'v1']
    assert query_keys({'color': {'$exists': False}}) == ['v2', 'v3']

    # to include the vectors without the field in a negative condition, it
    # should be combined with $exists
    assert query_keys({'$or': [{'color': {'$ne': 'red'}},
                               {'color': {'$exists': False}}]}) == ['v1', 'v2', 'v3']

    # cleanup
    _ = conn.delete_index(vectorBucketName=bucket_name, indexName=index_name)
    _ = conn.delete_vector_bucket(vectorBucketName=bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_query_vectors_missing_filterable_fields():
    """Test filtering on filterable metadata keys that some of the vectors do not have."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # "genre" is nullable, so it is null for vectors whose metadata did not have it
    index_name = 'test-index'
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': [
            {'name': 'genre', 'type': 'String'},
            {'name': 'year', 'type': 'Number'},
        ]})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # v2 has metadata without a "genre" field, and v3 has no metadata at all
    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({'genre': 'rock', 'year': 2020})},
        {'key': 'v1', 'data': generate_data(dimension, 1),
         'metadata': json.dumps({'genre': 'jazz', 'year': 2019})},
        {'key': 'v2', 'data': generate_data(dimension, 2),
         'metadata': json.dumps({'year': 2018})},
        {'key': 'v3', 'data': generate_data(dimension, 3)},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)
    top_k = 10

    def query_keys(filter_expr, index=index_name):
        result = conn.query_vectors(
            vectorBucketName=bucket_name, indexName=index,
            queryVector=query_vector, topK=top_k, filter=filter_expr)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        return sorted([v['key'] for v in result['vectors']])

    assert query_keys({'genre': 'rock'}) == ['v0']

    # a condition on a column that is null for the vector never matches,
    # including the negative operators
    assert query_keys({'genre': {'$ne': 'rock'}}) == ['v1']
    assert query_keys({'genre': {'$nin': ['rock']}}) == ['v1']

    # $exists on a nullable column tells the vectors without the field apart
    assert query_keys({'genre': {'$exists': True}}) == ['v0', 'v1']
    assert query_keys({'genre': {'$exists': False}}) == ['v2', 'v3']

    # to include the vectors without the field in a negative condition, it
    # should be combined with $exists
    assert query_keys({'$or': [{'genre': {'$ne': 'rock'}},
                               {'genre': {'$exists': False}}]}) == ['v1', 'v2', 'v3']

    # a column declared with mustExist is never null, so $exists=true matches
    # every vector of the index, and $exists=false matches none
    must_exist_index = 'test-index-must-exist'
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=must_exist_index,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': [
            {'name': 'genre', 'type': 'String', 'mustExist': True},
        ]})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({'genre': 'rock'})},
        {'key': 'v1', 'data': generate_data(dimension, 1),
         'metadata': json.dumps({'genre': 'jazz'})},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=must_exist_index, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    assert query_keys({'genre': {'$exists': True}}, index=must_exist_index) == ['v0', 'v1']
    assert query_keys({'genre': {'$exists': False}}, index=must_exist_index) == []

    # cleanup
    _ = conn.delete_index(vectorBucketName=bucket_name, indexName=must_exist_index)
    _ = conn.delete_index(vectorBucketName=bucket_name, indexName=index_name)
    _ = conn.delete_vector_bucket(vectorBucketName=bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_query_vectors_filter_errors():
    """Test that invalid filter expressions are rejected with 400."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    index_name = 'test-index'
    filterable_keys = [
        {'name': 'genre'},
        {'name': 'year', 'type': 'Number'},
        {'name': 'popular', 'type': 'Boolean'},
    ]
    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': filterable_keys})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0),
         'metadata': json.dumps({'genre': 'rock', 'year': 2020, 'popular': True})},
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)
    query_args = dict(vectorBucketName=bucket_name, indexName=index_name,
                      queryVector=query_vector, topK=5)

    def expect_error(filter_expr):
        assert_query_vectors_validation_error(
            conn, 'filter', filter=filter_expr, **query_args)

    # unknown operator
    expect_error({'genre': {'$regex': 'r.*'}})

    # invalid boolean value for boolean column
    expect_error({'popular': {'$eq': 'yes'}})

    # invalid number value for number column
    expect_error({'year': {'$eq': 'not_a_number'}})

    # empty $in list
    expect_error({'genre': {'$in': []}})

    # mixed types in $in list (JSON field)
    expect_error({'color': {'$in': ['red', 42]}})

    # mixed $or: column + JSON fields
    expect_error({'$or': [{'genre': 'rock'}, {'color': 'red'}]})

    # nested mixed $or via $and
    expect_error({'$or': [{'genre': 'rock'}, {'$and': [{'genre': 'jazz'}, {'color': 'blue'}]}]})

    # mixed $or nested inside $and
    expect_error({'$and': [{'$or': [{'genre': 'rock'}, {'color': 'red'}]}, {'popular': True}]})

    # object value in $eq (JSON field)
    expect_error({'color': {'$eq': {'nested': 'value'}}})

    # the same on the filterable columns, of every type. without a check the
    # string form of the object would be taken as the literal to compare with
    expect_error({'genre': {'$eq': {'nested': 'value'}}})
    expect_error({'year': {'$gt': {'nested': 1}}})
    expect_error({'popular': {'$eq': {'nested': True}}})

    # array value for a comparison operator, on a column and on a JSON field
    expect_error({'genre': {'$eq': ['rock', 'jazz']}})
    expect_error({'color': {'$ne': ['red', 'blue']}})

    # object element in an $in list on a column
    expect_error({'genre': {'$in': ['rock', {'nested': 'value'}]}})

    # implicit $eq with an array value (JSON field)
    expect_error({'color': ['red', 'blue']})

    # field names that could never be a metadata key: a nested path, a name
    # reserved for the internal fields of the index, and an empty name
    expect_error({'info.color': 'red'})
    expect_error({'_key': 'v0'})
    expect_error({'_metadata': 'x'})
    expect_error({'_distance': {'$lt': 1}})
    expect_error({'': 'red'})

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

@pytest.mark.vector_test
def test_query_vectors_post_filter_topk():
    """ Test topK oversampling with JSON post-filtering """

    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    try:
        set_rgw_config_option('rgw_s3vector_topk_post_filter_factor', 1.5)
        _ensure_s3_bucket_for_vector_bucket(bucket_name)
        result = conn.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        index_name = 'test-index'
        result = conn.create_index(
            vectorBucketName=bucket_name, indexName=index_name,
            dataType='float32', dimension=dimension, distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        vectors = []
        for i in range(7):
            vectors.append({
                'key': f'red-{i}',
                'data': generate_data(dimension, i),
                'metadata': json.dumps({'color': 'red'}),
            })
        for i in range(13):
            vectors.append({
                'key': f'blue-{i}',
                'data': generate_data(dimension, 100 + i),
                'metadata': json.dumps({'color': 'blue'}),
            })
        result = conn.put_vectors(
            vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        top_k = 9

        # test 1: fewer than k matches after filtering — return all matches
        # query near red vectors (index 0), so all 7 red are in the top results
        result = conn.query_vectors(
            vectorBucketName=bucket_name, indexName=index_name,
            queryVector=generate_data(dimension, 0), topK=top_k, filter={'color': 'red'})
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert len(result['vectors']) == 7

        # test 2: more than k matches after filtering — return exactly k
        # query near blue vectors (index 106), so all 13 blue are in the top results
        # do not request returnDistance
        result = conn.query_vectors(
            vectorBucketName=bucket_name, indexName=index_name,
            queryVector=generate_data(dimension, 106), topK=top_k, filter={'color': 'blue'})
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert len(result['vectors']) == top_k
        # verify distance is not in the response
        for v in result['vectors']:
            log.info(v)
            assert 'distance' not in v, "distance should not be in response when not requested"
    finally:
        try:
            _cleanup_vector_bucket(conn, bucket_name)
        finally:
            set_rgw_config_option('rgw_s3vector_topk_post_filter_factor', 1)

@pytest.mark.vector_test
def test_sal_error_propagation():
    """Verify that SAL errors propagate through LanceDB back to the S3Vector API.

    Remove a data object from either native vector storage or an S3 backing
    bucket, then read its vectors. Keep the bucket and index metadata intact
    so that the request reaches SAL. This validates the error chain:
    rgw_sal_wrapper -> store.rs -> LanceDB -> lancedb-c -> rgw_s3vector.cc
    """
    if get_s3vector_backend() != 'rgw':
        pytest.skip("error propagation test only applies to RGW backend")

    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    vector_created = False

    try:
        result = conn.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        vector_created = True

        index_name = 'test-error-prop'
        result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                   dataType='float32', dimension=4, distanceMetric='cosine')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        vectors = generate_vectors(2, 4)
        result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                 vectors=vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        section = 'bucket' if has_backing_bucket() else 'vectorbucket'
        out, ret = admin(['metadata', 'get', f'{section}:{bucket_name}'], stderr=None)
        assert ret == 0, out
        bucket_id = json.loads(out)['data']['bucket']['bucket_id']
        bucket_args = ['--bucket', bucket_name, '--bucket-id', bucket_id]
        out, ret = admin(['bucket', 'list'] + bucket_args, stderr=None)
        assert ret == 0, out
        data_objects = [entry['name'] for entry in json.loads(out)
                        if entry['name'].endswith('.lance')]
        assert data_objects, "the index must contain a Lance data object"
        for name in data_objects:
            out, ret = admin(['object', 'rm'] + bucket_args + ['--object', name])
            assert ret == 0, out

        with pytest.raises(conn.exceptions.ClientError) as exc:
            conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                             keys=[vector['key'] for vector in vectors], returnData=True)
        assert exc.value.response['ResponseMetadata']['HTTPStatusCode'] >= 400
    finally:
        try:
            if vector_created:
                _delete_vector_bucket(conn, bucket_name)
        finally:
            _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.vector_bucket_test
def test_native_vector_bucket_owner():
    """A same-name S3 bucket owned by another user grants no native vector access."""
    if get_s3vector_backend() != 'rgw' or has_backing_bucket():
        pytest.skip("requires native vector storage")
    owner = connection()
    other = another_user()
    bucket_name = gen_bucket_name()
    index_name = 'owner-index'
    vector_created = False
    index_created = False
    s3_created = False
    try:
        _create_s3bucket(other.s3, bucket_name)
        s3_created = True
        owner.create_vector_bucket(vectorBucketName=bucket_name)
        vector_created = True
        owner.create_index(vectorBucketName=bucket_name, indexName=index_name,
                           dataType='float32', dimension=4, distanceMetric='euclidean')
        index_created = True
        vectors = generate_vectors(2, 4)
        owner.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
        operations = [
            lambda: other.list_indexes(vectorBucketName=bucket_name),
            lambda: other.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                      vectors=vectors),
            lambda: other.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                        queryVector=vectors[0]['data'], topK=2),
            lambda: other.delete_index(vectorBucketName=bucket_name, indexName=index_name),
            lambda: other.delete_vector_bucket(vectorBucketName=bucket_name),
        ]
        for operation in operations:
            with pytest.raises(other.exceptions.ClientError) as exc_info:
                operation()
            assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403
        result = owner.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                     queryVector=vectors[0]['data'], topK=2)
        assert len(result['vectors']) == 2
    finally:
        if index_created:
            owner.delete_index(vectorBucketName=bucket_name, indexName=index_name)
        if vector_created:
            owner.delete_vector_bucket(vectorBucketName=bucket_name)
        if s3_created:
            other.s3.delete_bucket(Bucket=bucket_name)
        out, ret = admin(['user', 'rm', '--uid', other.uid])
        assert ret == 0, out


def get_index_stats(conn, bucket_name, index_name):
    """Call the GetIndexStats extension API.
    Requires the botocore s3vectors service model to include GetIndexStats.
    Returns dict with numIndexedRows, numUnindexedRows, numIndexSegments."""
    result = conn.get_index_stats(vectorBucketName=bucket_name, indexName=index_name)
    return result['indexStats']


def wait_for_index_rebuild(conn, bucket_name, index_name, timeout=60, poll_interval=2,
                           unindexed_ratio=0.10):
    """Poll GetIndexStats until the index is built and the unindexed ratio is
    within the background rebuild threshold.  The background process only
    triggers a rebuild when unindexed/total >= the configured ratio (default
    10%), so after a rebuild cycle the remaining unindexed rows may be non-zero
    but below threshold.  Accepting the same tolerance here avoids a race
    between ongoing inserts and background rebuilds."""
    for i in range(timeout // poll_interval):
        stats = get_index_stats(conn, bucket_name, index_name)
        if stats['numIndexSegments'] > 0:
            total = stats['numIndexedRows'] + stats['numUnindexedRows']
            if total == 0 or stats['numUnindexedRows'] / total < unindexed_ratio:
                log.info('index rebuild complete after %ds: %s', i * poll_interval, stats)
                return stats
        time.sleep(poll_interval)
    stats = get_index_stats(conn, bucket_name, index_name)
    raise AssertionError(f'index rebuild did not complete within {timeout}s, stats: {stats}')


def test_delete_vectors_triggers_rebuild():
    """Verify that deletes alone — with no concurrent inserts — trigger the background
    index rebuild via the delete-ratio threshold.

    Strategy:
      Phase 1 – insert 500 vectors and wait for the initial rebuild.  After it
                completes the index has ~500 indexed rows and 0 unindexed rows.
      Phase 2 – pause the rebuild worker, delete 110 vectors (22 % ghost ratio >=
                default delete_rebuild_ratio of 20 %), assert that numUnindexedRows
                is still 0 (no insert path involved), capture the current FINISH
                epoch set, then re-enable the worker and wait for a second rebuild
                driven purely by the delete-ratio check.
      Assertions – numUnindexedRows stays 0 throughout (insert_rebuild=False), a new
                   FINISH event appears in the admin log, deleted vectors are absent
                   from GET, and non-deleted vectors remain queryable.
    """
    _grant_admin_caps()
    dimension = 32
    # 110 deletes out of 500 indexed rows = 22 % > default delete_rebuild_ratio of 20 %
    num_to_delete = 110
    delete_batch_size = 20
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    index_name = 'delete-rebuild-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                               dataType='float32', dimension=dimension, distanceMetric='cosine')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # ── Phase 1: insert-triggered rebuild ────────────────────────────────────
    # Pause the worker before inserting so the rebuild does not fire mid-load and
    # before we can pause — same technique as test_background_index_rebuild.
    set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
    wait_for_max_concurrent_rebuilds(0)
    try:
        vectors = generate_vectors(500, dimension)
        result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # resume to let Phase 1 rebuild fire
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)

        wait_for_index_rebuild(conn, bucket_name, index_name)

        stats_after_phase1 = get_index_stats(conn, bucket_name, index_name)
        log.info('phase 1 complete: %s', stats_after_phase1)
        assert stats_after_phase1['numIndexSegments'] > 0, 'index must exist after phase 1'
        assert stats_after_phase1['numUnindexedRows'] == 0, \
            'no unindexed rows expected after initial rebuild'

        # ── Phase 2: delete-only rebuild ─────────────────────────────────────
        # Re-pause immediately after Phase 1 while the worker is idle (no pending
        # mutations for this bucket).  Pausing here — before any deletes — ensures
        # the daemon cannot act on delete notifications until we explicitly resume.
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)

        # wait for the cooldown window to expire so delete notifications will not
        # be rate-limited when the worker resumes (default cooldown = 5 s)
        time.sleep(6)

        # delete 110 vectors in small batches (avoids deep OR-chain in LanceDB SQL planner)
        for batch_start in range(0, num_to_delete, delete_batch_size):
            batch_end = min(batch_start + delete_batch_size, num_to_delete)
            keys_to_delete = [f'vec-{i}' for i in range(batch_start, batch_end)]
            result = conn.delete_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                         keys=keys_to_delete)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # key invariant: numUnindexedRows must still be 0 — only deletes were made.
        # If a rebuild fires next it can only be via the delete-ratio path.
        stats_before_rebuild = get_index_stats(conn, bucket_name, index_name)
        log.info('after deletes, before rebuild (worker paused): %s', stats_before_rebuild)
        assert stats_before_rebuild['numUnindexedRows'] == 0, \
            'numUnindexedRows must be 0 before rebuild — only deletes were performed'

        # record wall-clock time just before re-enabling the worker so we can
        # identify FINISH events that are genuinely new (not Phase 1 leftovers).
        rebuild_start_time = time.time()
        log.info('re-enabling worker; rebuild_start_time=%s', rebuild_start_time)

        # re-enable the worker — delete-ratio (22 % >= 20 %) triggers the rebuild
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)

        # Poll the admin event log until a FINISH event with a timestamp after
        # rebuild_start_time appears for this bucket.
        # We cannot reuse wait_for_index_rebuild here: numIndexSegments > 0 is already
        # true from Phase 1, so it would return immediately without the rebuild firing.
        deadline = time.time() + 90
        new_finish_event = None
        threshold_str = time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(rebuild_start_time))
        while time.time() < deadline:
            events_now = get_rebuild_admin_status(bucket=bucket_name).get('rebuild_events', [])
            for e in events_now:
                if e.get('type') != 'finish':
                    continue
                # timestamps are ISO-8601 strings; compare lexicographically —
                # ISO-8601 in UTC is lexicographically monotone.
                if e.get('timestamp', '') > threshold_str:
                    new_finish_event = e
                    break
            if new_finish_event:
                log.info('delete-triggered rebuild confirmed: new FINISH event=%s',
                         new_finish_event)
                break
            time.sleep(2)
        assert new_finish_event, (
            f'expected a new FINISH event after delete-triggered rebuild within 90 s '
            f'(rebuild_start_time={rebuild_start_time})')

    finally:
        # always restore so a test failure does not leave the worker paused
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)

    stats_after_rebuild = get_index_stats(conn, bucket_name, index_name)
    log.info('after delete-triggered rebuild: %s', stats_after_rebuild)

    # numUnindexedRows must still be 0 — rebuild was delete-ratio driven, not insert driven
    assert stats_after_rebuild['numUnindexedRows'] == 0, \
        'numUnindexedRows must remain 0 after delete-only rebuild'
    log.info('delete-triggered rebuild FINISH event: %s', new_finish_event)

    # deleted vectors must be absent from GET
    result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                              keys=['vec-0', 'vec-50', 'vec-100'])
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == 0, \
        f'deleted vectors must not be returned, got: {result["vectors"]}'

    # non-deleted vectors must still be queryable via the rebuilt index
    top_k = 5
    query_vector = generate_data(dimension, 200)
    result = conn.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                queryVector=query_vector, topK=top_k)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == top_k, \
        f'expected {top_k} query results after delete rebuild, got {len(result["vectors"])}'

    # cleanup
    _clean_s3_objects_for_vector_bucket(bucket_name)
    _ = _delete_vector_bucket(conn, bucket_name)


@pytest.mark.vector_bucket_test
def test_cross_owner_vector_bucket():
    """When the S3 bucket owner differs from the vector bucket owner,
    operations should fail without a bucket policy and succeed with one."""
    if not has_backing_bucket():
        pytest.skip("cross-owner test only applies to backend with a backing bucket")

    # user A (config user) creates the S3 bucket
    s3conn = connection('s3')
    bucket_name = gen_bucket_name()
    _create_s3bucket(s3conn, bucket_name)

    # every operation reaching the backend is verified against the backing bucket,
    # so user B cannot even create the vector bucket over the bucket of user A
    other = another_user()
    with pytest.raises(other.exceptions.ClientError) as exc_info:
        other.create_vector_bucket(vectorBucketName=bucket_name)
    assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] >= 400

    # user A sets a bucket policy granting user B full access
    policy = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": [f"arn:aws:iam:::user/{other.uid}"]},
            "Action": "s3:*",
            "Resource": [
                f"arn:aws:s3:::{bucket_name}",
                f"arn:aws:s3:::{bucket_name}/*"
            ]
        }]
    })
    s3conn.put_bucket_policy(Bucket=bucket_name, Policy=policy)

    # now user B should be able to create the vector bucket, an index, and
    # write/query vectors
    index_name = 'cross-owner-idx'
    result = other.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    result = other.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                dataType='float32', dimension=4, distanceMetric='cosine')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = generate_vectors(2, 4)
    result = other.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    result = other.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                 queryVector=vectors[0]['data'], topK=2)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == 2

    # cleanup
    _ = _delete_vector_bucket(other, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.vector_bucket_test
def test_delete_user_with_vector_buckets():
    """
    A user owning vector buckets cannot be deleted unless its data is purged, and
    purging it removes the vector buckets together with their indexes. Note that
    the backing bucket belongs to the main user: it is an ordinary bucket, and
    would have refused the deletion of the user by itself, hiding the check on the
    vector buckets
    """
    dimension = 4
    index_name = 'index-of-the-deleted-user'
    main_conn = connection()
    s3conn = connection('s3')
    conn = another_user()
    uid = conn.uid
    bucket_name = gen_bucket_name()
    try:
        _ensure_s3_bucket_for_vector_bucket(bucket_name, s3conn)
        if has_backing_bucket():
            # the backing bucket belongs to the main user, so the user under test
            # needs a policy on it to create indexes
            policy = json.dumps({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"AWS": [f"arn:aws:iam:::user/{uid}"]},
                    "Action": "s3:*",
                    "Resource": [
                        f"arn:aws:s3:::{bucket_name}",
                        f"arn:aws:s3:::{bucket_name}/*"
                    ]
                }]
            })
            s3conn.put_bucket_policy(Bucket=bucket_name, Policy=policy)

        result = conn.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                   dataType='float32', dimension=dimension,
                                   distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                  vectors=generate_vectors(2, dimension))
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # the user cannot be deleted while it owns a vector bucket
        out, result = admin(['user', 'rm', '--uid', uid])
        assert result != 0, f"user '{uid}' was deleted while it owns a vector bucket"
        assert 'vector bucket' in out, f"unexpected error when deleting user '{uid}': {out}"

        # purging the data of the user removes its vector buckets. note that
        # radosgw-admin reaches the vector data itself, so it needs the backend
        # options of the RGWs
        out, result = admin(['user', 'rm', '--uid', uid, '--purge-data'] + backend_admin_args())
        assert result == 0, f"failed to delete user '{uid}' with its data: {out}"
        out, result = admin(['user', 'info', '--uid', uid])
        assert result != 0, f"user '{uid}' still exists after it was deleted: {out}"

        # the indexes were purged together with the vector bucket: a vector bucket
        # created again over the same storage holds none of them
        result = main_conn.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        result = main_conn.list_indexes(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert result['indexes'] == [], \
            f"the indexes of the deleted user were not purged: {result['indexes']}"
    finally:
        # best effort cleanup, in case the user was not deleted by the test
        admin(['user', 'rm', '--uid', uid, '--purge-data'] + backend_admin_args())
        _cleanup_vector_bucket(main_conn, bucket_name)


@pytest.mark.vector_bucket_test
def test_account_vector_buckets():
    """
    The vector buckets created by a user of an account belong to the account, like
    its ordinary buckets: they are listed by every user of the account, and they
    outlive the user that created them
    """
    dimension = 4
    index_name = 'index-of-the-account'
    conn = another_account_user()
    other = another_account_user(account_id=conn.account_id)
    bucket_name = gen_bucket_name()
    try:
        _create_vector_bucket(conn, bucket_name, conn.s3)
        result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                   dataType='float32', dimension=dimension,
                                   distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        vector = {'key': 'account-vector', 'data': {'float32': [1, 2, 3, 4]}}
        result = conn.put_vectors(vectorBucketName=bucket_name,
                                  indexName=index_name, vectors=[vector])
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # the vector bucket belongs to the account, so it is listed by the user that
        # created it, and by any other user of the same account
        for account_conn in (conn, other):
            result = account_conn.list_vector_buckets()
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            bucket_names = [b['vectorBucketName'] for b in result['vectorBuckets']]
            assert bucket_names == [bucket_name], \
                f"user '{account_conn.uid}' of the account sees the vector buckets: {bucket_names}"
            result = account_conn.get_vector_bucket(vectorBucketName=bucket_name)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            result = account_conn.get_vectors(
                vectorBucketName=bucket_name, indexName=index_name,
                keys=[vector['key']], returnData=True)
            assert result['vectors'] == [vector]

        # the vector bucket is not owned by the user that created it, so it is not
        # part of the data of that user: the user is deleted with its data purged,
        # and the vector bucket, with its indexes, remains with the account
        out, result = admin(['user', 'rm', '--uid', conn.uid, '--purge-data'])
        assert result == 0, f"failed to delete account user '{conn.uid}': {out}"
        result = other.list_vector_buckets()
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        bucket_names = [b['vectorBucketName'] for b in result['vectorBuckets']]
        assert bucket_names == [bucket_name], \
            f"the vector bucket of the account did not outlive the user that created it: {bucket_names}"
        result = other.list_indexes(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert [i['indexName'] for i in result['indexes']] == [index_name]
        result = other.get_vectors(
            vectorBucketName=bucket_name, indexName=index_name,
            keys=[vector['key']], returnData=True)
        assert result['vectors'] == [vector]
        vector['data']['float32'] = [4, 3, 2, 1]
        result = other.put_vectors(vectorBucketName=bucket_name,
                                   indexName=index_name, vectors=[vector])
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        result = other.get_vectors(
            vectorBucketName=bucket_name, indexName=index_name,
            keys=[vector['key']], returnData=True)
        assert result['vectors'] == [vector]
    finally:
        # best effort cleanup. the account and its users are left behind, as done
        # for the users created by another_user()
        _cleanup_vector_bucket(other, bucket_name, other.s3)


@pytest.mark.vector_bucket_test
def test_delete_account_with_vector_buckets():
    """
    An account holding vector buckets cannot be deleted unless its data is purged,
    and purging it removes them together with their indexes. The data is reached
    with the credentials of the root user of the account
    """
    dimension = 4
    index_name = 'index-of-the-account'
    conn = another_account_user()
    account_id = conn.account_id
    bucket_name = gen_bucket_name()
    try:
        _create_vector_bucket(conn, bucket_name, conn.s3)
        result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                   dataType='float32', dimension=dimension,
                                   distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # the account is not deleted while it holds a vector bucket. note that its
        # users are still there afterwards: the vector buckets are handled before
        # anything else is removed
        out, result = admin(['account', 'rm', '--account-id', account_id])
        assert result != 0, f"account '{account_id}' was deleted while it holds a vector bucket"
        assert 'vector bucket' in out, \
            f"unexpected error when deleting account '{account_id}': {out}"
        out, result = admin(['user', 'info', '--uid', conn.uid])
        assert result == 0, f"user '{conn.uid}' of the account was removed by the failed deletion: {out}"

        # purging the data of the account removes its vector buckets. note that
        # radosgw-admin reaches the vector data itself, so it needs the backend
        # options of the RGWs
        out, result = admin(['account', 'rm', '--account-id', account_id, '--purge-data'] +
                            backend_admin_args())
        assert result == 0, f"failed to delete account '{account_id}' with its data: {out}"
        out, result = admin(['account', 'get', '--account-id', account_id])
        assert result != 0, f"account '{account_id}' still exists after it was deleted: {out}"
    finally:
        # best effort cleanup, in case the account was not deleted by the test
        admin(['account', 'rm', '--account-id', account_id, '--purge-data'] + backend_admin_args())


@pytest.mark.vector_bucket_test
def test_delete_user_owning_the_backing_bucket():
    """
    The data of a vector bucket is held in an ordinary bucket, which may belong to
    the same user. Purging the data of that user must remove the vector bucket
    before the bucket holding its data, or the indexes can no longer be reached
    """
    dimension = 4
    index_name = 'index-over-an-owned-bucket'
    conn = another_user()
    uid = conn.uid
    bucket_name = gen_bucket_name()
    try:
        # unlike the other tests, the backing bucket belongs to the user under test
        _create_vector_bucket(conn, bucket_name, conn.s3)
        result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                   dataType='float32', dimension=dimension,
                                   distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                  vectors=generate_vectors(2, dimension))
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        out, result = admin(['user', 'rm', '--uid', uid, '--purge-data'] + backend_admin_args())
        assert result == 0, f"failed to delete user '{uid}' with its data: {out}"
        out, result = admin(['user', 'info', '--uid', uid])
        assert result != 0, f"user '{uid}' still exists after it was deleted: {out}"
    finally:
        # best effort cleanup, in case the user was not deleted by the test. the
        # backing bucket belongs to the user, and is purged together with it
        admin(['user', 'rm', '--uid', uid, '--purge-data'] + backend_admin_args())


###############################
# multi tenancy isolation tests
###############################

num_tenants = 0


def gen_tenant_name():
    """ tenant names are limited to alphanumeric characters and "_". the tenant
    is not part of the API: it is implicit in the credentials of the user, so
    different tenants may use the same names """
    global num_tenants

    num_tenants += 1
    return 'tenant' + run_prefix + '_' + str(num_tenants)


@pytest.mark.tenant_test
def test_tenant_vector_buckets_isolated():
    """ two tenants may hold a vector bucket with the same name, and each of them
    sees only its own. they also dont collide with an user without a tenant """
    bucket_name = gen_bucket_name()
    conn0 = connection()
    conn0.tenant = None
    conn1 = another_user(tenant=gen_tenant_name())
    conn2 = another_user(tenant=gen_tenant_name())
    try:
        _create_vector_bucket(conn0, bucket_name)
        _create_vector_bucket(conn1, bucket_name, conn1.s3)
        _create_vector_bucket(conn2, bucket_name, conn2.s3)

        for conn in (conn0, conn1, conn2):
            result = conn.get_vector_bucket(vectorBucketName=bucket_name)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            result = conn.list_vector_buckets()
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            bucket_names = [b['vectorBucketName'] for b in result['vectorBuckets']]
            assert bucket_names == [bucket_name], \
                f"tenant '{conn.tenant}' sees the vector buckets: {bucket_names}"
    finally:
        _cleanup_vector_bucket(conn0, bucket_name)
        _cleanup_vector_bucket(conn1, bucket_name, conn1.s3)
        _cleanup_vector_bucket(conn2, bucket_name, conn2.s3)


@pytest.mark.tenant_test
def test_tenant_indexes_isolated():
    """ the indexes of a vector bucket of one tenant are not visible in the
    vector bucket of another tenant that has the same name """
    dimension = 8
    bucket_name = gen_bucket_name()
    index_name1 = 'index-of-tenant-one'
    index_name2 = 'index-of-tenant-two'
    conn1 = another_user(tenant=gen_tenant_name())
    conn2 = another_user(tenant=gen_tenant_name())
    try:
        _create_vector_bucket(conn1, bucket_name, conn1.s3)
        _create_vector_bucket(conn2, bucket_name, conn2.s3)

        for conn, index_name in ((conn1, index_name1), (conn2, index_name2)):
            result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                       dataType='float32', dimension=dimension,
                                       distanceMetric='euclidean')
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # each tenant lists only the index it created
        for conn, index_name in ((conn1, index_name1), (conn2, index_name2)):
            result = conn.list_indexes(vectorBucketName=bucket_name)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            index_names = [i['indexName'] for i in result['indexes']]
            assert index_names == [index_name], \
                f"tenant '{conn.tenant}' sees the indexes: {index_names}"

        # the index of the other tenant cannot be fetched
        for conn, index_name in ((conn1, index_name2), (conn2, index_name1)):
            with pytest.raises(conn.exceptions.ClientError) as exc_info:
                conn.get_index(vectorBucketName=bucket_name, indexName=index_name)
            assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 404
    finally:
        _cleanup_vector_bucket(conn1, bucket_name, conn1.s3)
        _cleanup_vector_bucket(conn2, bucket_name, conn2.s3)


@pytest.mark.tenant_test
def test_tenant_vectors_isolated():
    """ the vectors of two tenants that use the same vector bucket name and the
    same index name are not mixed """
    dimension = 8
    num_vectors = 10
    bucket_name = gen_bucket_name()
    index_name = 'shared-index-name'
    conn1 = another_user(tenant=gen_tenant_name())
    conn2 = another_user(tenant=gen_tenant_name())
    keys1 = ['tenant-one-vec-' + str(i) for i in range(num_vectors)]
    keys2 = ['tenant-two-vec-' + str(i) for i in range(num_vectors)]
    try:
        for conn, keys in ((conn1, keys1), (conn2, keys2)):
            _create_vector_bucket(conn, bucket_name, conn.s3)
            result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                       dataType='float32', dimension=dimension,
                                       distanceMetric='euclidean')
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            vectors = [{'key': key, 'data': generate_data(dimension, i)}
                       for i, key in enumerate(keys)]
            result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                      vectors=vectors)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        for conn, own_keys, other_keys in ((conn1, keys1, keys2), (conn2, keys2, keys1)):
            # only the vectors of the tenant are listed
            result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            listed_keys = [v['key'] for v in result['vectors']]
            assert sorted(listed_keys) == sorted(own_keys), \
                f"tenant '{conn.tenant}' lists the vectors: {listed_keys}"

            # the vectors of the other tenant cannot be fetched by their keys
            result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                      keys=other_keys, returnData=True)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            assert result['vectors'] == [], \
                f"tenant '{conn.tenant}' fetched the vectors of the other tenant: {result['vectors']}"

            # a query returns only the vectors of the tenant, even when more
            # results than it holds are asked for
            result = conn.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                        queryVector=generate_data(dimension, 0),
                                        topK=2*num_vectors)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            queried_keys = [v['key'] for v in result['vectors']]
            assert sorted(queried_keys) == sorted(own_keys), \
                f"tenant '{conn.tenant}' queried the vectors: {queried_keys}"
    finally:
        _cleanup_vector_bucket(conn1, bucket_name, conn1.s3)
        _cleanup_vector_bucket(conn2, bucket_name, conn2.s3)


@pytest.mark.tenant_test
def test_tenant_background_rebuild_isolated():
    """Two tenants holding the same vector-bucket and index name each get their
    index rebuilt independently by the background worker. This exercises the
    tenant-aware rebuild path: the manager keys tables/locks/counters by
    (tenant, bucket, index), connects per-tenant, and scopes the distributed
    lock to the tenant's bucket. If tenant were dropped from the key (the old
    behavior), the two tenants' mutation counters would merge, they would share
    one lock, and the rebuild would resolve the wrong (default-tenant) bucket.

    Each tenant inserts a DIFFERENT number of vectors (both above the minimum
    required for index creation), and we assert each index rebuilds to its own row count — proving
    no cross-tenant collision."""
    _grant_admin_caps()
    dimension = 32
    bucket_name = gen_bucket_name()
    index_name = 'shared-rebuild-index'
    # distinct counts, both above the ~256-row minimum for index creation
    counts = {}
    conn1 = another_user(tenant=gen_tenant_name())
    conn2 = another_user(tenant=gen_tenant_name())
    counts[conn1.tenant] = 500
    counts[conn2.tenant] = 800
    before_time = int(time.time())
    try:
        for conn in (conn1, conn2):
            _create_vector_bucket(conn, bucket_name, conn.s3)
            result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                       dataType='float32', dimension=dimension,
                                       distanceMetric='euclidean')
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            total = counts[conn.tenant]
            batch_size = 100
            for batch_start in range(0, total, batch_size):
                batch_end = min(batch_start + batch_size, total)
                vectors = generate_vectors(batch_end - batch_start, dimension)
                for i, v in enumerate(vectors):
                    v['key'] = f'vec-{batch_start + i}'
                result = conn.put_vectors(vectorBucketName=bucket_name,
                                          indexName=index_name, vectors=vectors)
                assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # each tenant's index rebuilds independently to ITS OWN row count
        for conn in (conn1, conn2):
            stats = wait_for_index_rebuild(conn, bucket_name, index_name, timeout=120)
            total = counts[conn.tenant]
            indexed = stats['numIndexedRows']
            assert indexed >= total * 0.9, (
                f"tenant '{conn.tenant}' index rebuilt to {indexed} rows, "
                f"expected ~{total} (cross-tenant counter collision?)")
            # and it must NOT have absorbed the other tenant's rows
            other_total = counts[conn2.tenant if conn is conn1 else conn1.tenant]
            assert indexed < total + other_total, (
                f"tenant '{conn.tenant}' index has {indexed} rows, which looks "
                f"merged with the other tenant ({total}+{other_total})")

        # the admin event log attributes rebuilds to the right tenant
        for conn in (conn1, conn2):
            status = get_rebuild_admin_status(since=before_time, bucket=bucket_name,
                                              tenant=conn.tenant)
            events = status['rebuild_events']
            spawns = [e for e in events if e['type'] == 'spawn'
                      and e.get('tenant') == conn.tenant
                      and e['bucket'] == bucket_name]
            assert len(spawns) >= 1, (
                f"expected a spawn event for tenant '{conn.tenant}', got: {events}")
    finally:
        _cleanup_vector_bucket(conn1, bucket_name, conn1.s3)
        _cleanup_vector_bucket(conn2, bucket_name, conn2.s3)


@pytest.mark.tenant_test
def test_tenant_delete_vector_bucket_isolated():
    """ an empty vector bucket may be deleted even when another tenant holds
    indexes in a vector bucket with the same name """
    dimension = 8
    bucket_name = gen_bucket_name()
    index_name = 'index-of-tenant-one'
    conn1 = another_user(tenant=gen_tenant_name())
    conn2 = another_user(tenant=gen_tenant_name())
    try:
        _create_vector_bucket(conn1, bucket_name, conn1.s3)
        result = conn1.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                    dataType='float32', dimension=dimension,
                                    distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # the vector bucket of the second tenant holds no indexes, so it may be deleted
        _create_vector_bucket(conn2, bucket_name, conn2.s3)
        result = conn2.delete_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        _delete_s3_bucket_for_vector_bucket(bucket_name, conn2.s3)

        # the index of the first tenant is not affected
        result = conn1.list_indexes(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        index_names = [i['indexName'] for i in result['indexes']]
        assert index_names == [index_name], \
            f"tenant '{conn1.tenant}' sees the indexes: {index_names}"
    finally:
        _cleanup_vector_bucket(conn1, bucket_name, conn1.s3)




def _verify_arns(conn, namespace, s3conn=None):
    """ the ARNs of a vector bucket, and of its indexes, hold the namespace of the
    vector bucket: the ID of the account that owns it, or the tenant of its owner
    when it does not belong to an account. an ARN may be used instead of a name """
    dimension = 4
    index_name = 'test-index'
    bucket_name = gen_bucket_name()
    bucket_arn = 'arn:aws:s3vectors::{}:bucket/{}'.format(namespace, bucket_name)
    index_arn = '{}/index/{}'.format(bucket_arn, index_name)
    try:
        _ensure_s3_bucket_for_vector_bucket(bucket_name, s3conn)
        result = conn.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert result['vectorBucketArn'] == bucket_arn

        for bucket_id in ({'vectorBucketName': bucket_name}, {'vectorBucketArn': bucket_arn}):
            result = conn.get_vector_bucket(**bucket_id)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            assert result['vectorBucket']['vectorBucketName'] == bucket_name
            assert result['vectorBucket']['vectorBucketArn'] == bucket_arn

        # the listed ARN holds the region as well, and may be used to fetch the bucket
        result = conn.list_vector_buckets()
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        listed_arns = [b['vectorBucketArn'] for b in result['vectorBuckets']
                       if b['vectorBucketName'] == bucket_name]
        assert len(listed_arns) == 1
        assert listed_arns[0].split(':')[4:] == [namespace, 'bucket/' + bucket_name]
        result = conn.get_vector_bucket(vectorBucketArn=listed_arns[0])
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert result['vectorBucket']['vectorBucketName'] == bucket_name

        result = conn.create_index(vectorBucketArn=bucket_arn, indexName=index_name,
                                   dataType='float32', dimension=dimension,
                                   distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert result['indexArn'] == index_arn

        for index_id in ({'vectorBucketName': bucket_name, 'indexName': index_name},
                         {'indexArn': index_arn}):
            result = conn.get_index(**index_id)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            assert result['index']['indexName'] == index_name
            assert result['index']['indexArn'] == index_arn

        for bucket_id in ({'vectorBucketName': bucket_name}, {'vectorBucketArn': bucket_arn}):
            result = conn.list_indexes(**bucket_id)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            assert [i['indexArn'] for i in result['indexes']] == [index_arn]

        vectors = generate_vectors(2, dimension)
        result = conn.put_vectors(indexArn=index_arn, vectors=vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        result = conn.list_vectors(indexArn=index_arn)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert sorted(v['key'] for v in result['vectors']) == sorted(v['key'] for v in vectors)

        # an ARN may be used to delete as well
        result = conn.delete_index(indexArn=index_arn)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        result = conn.delete_vector_bucket(vectorBucketArn=bucket_arn)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert not _vector_bucket_exists(conn, bucket_name)
    finally:
        _cleanup_vector_bucket(conn, bucket_name, s3conn)


@pytest.mark.vector_bucket_test
def test_arns():
    """ a user with no account and no tenant has an empty namespace """
    _verify_arns(connection(), '')


@pytest.mark.tenant_test
def test_tenant_arns():
    """ the tenant of a user with no account is the namespace of its vector buckets """
    conn = another_user(tenant=gen_tenant_name())
    _verify_arns(conn, conn.tenant, conn.s3)


@pytest.mark.vector_bucket_test
def test_account_arns():
    """ the ID of an account is the namespace of its vector buckets """
    conn = another_account_user()
    _verify_arns(conn, conn.account_id, conn.s3)


def _share_backing_bucket(bucket_name, account_conns):
    """
    The names of vector buckets are unique per account, but the names of ordinary
    buckets are not: accounts of the same tenant that use the same vector bucket
    name share its backing bucket. the main user creates it, and allows the
    accounts to use it
    """
    if not has_backing_bucket():
        return
    s3conn = connection('s3')
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    policy = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": [f"arn:aws:iam::{conn.account_id}:root" for conn in account_conns]},
            "Action": "s3:*",
            "Resource": [
                f"arn:aws:s3:::{bucket_name}",
                f"arn:aws:s3:::{bucket_name}/*"
            ]
        }]
    })
    s3conn.put_bucket_policy(Bucket=bucket_name, Policy=policy)


def _cleanup_shared_vector_bucket(conns, bucket_name):
    """Delete same-name vector buckets, then their shared S3 backing bucket
    only when configured. See: _share_backing_bucket()."""
    for conn in conns:
        _delete_vector_bucket_if_exists(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.vector_bucket_test
def test_account_vector_buckets_isolated():
    """ two accounts of the same tenant may hold a vector bucket with the same name,
    and each of them sees only its own. they also dont collide with a user of that
    tenant that has no account """
    dimension = 8
    index_name = 'index-of-account-one'
    bucket_name = gen_bucket_name()
    conn0 = connection()
    conn1 = another_account_user()
    conn2 = another_account_user()
    try:
        _share_backing_bucket(bucket_name, (conn1, conn2))
        for conn in (conn0, conn1, conn2):
            result = conn.create_vector_bucket(vectorBucketName=bucket_name)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # an index is created only in the vector bucket of the first account
        result = conn1.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                    dataType='float32', dimension=dimension,
                                    distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        for conn, namespace, index_names in ((conn0, '', []),
                                             (conn1, conn1.account_id, [index_name]),
                                             (conn2, conn2.account_id, [])):
            # each of them holds a vector bucket of its own
            result = conn.get_vector_bucket(vectorBucketName=bucket_name)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            assert result['vectorBucket']['vectorBucketArn'] == \
                'arn:aws:s3vectors::{}:bucket/{}'.format(namespace, bucket_name)
            # and lists that vector bucket only
            result = conn.list_vector_buckets()
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            bucket_names = [b['vectorBucketName'] for b in result['vectorBuckets']]
            assert bucket_names == [bucket_name], \
                f"namespace '{namespace}' sees the vector buckets: {bucket_names}"
            # the index of the first account is not seen in the vector buckets of the others
            result = conn.list_indexes(vectorBucketName=bucket_name)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            assert [i['indexName'] for i in result['indexes']] == index_names, \
                f"namespace '{namespace}' sees the indexes: {result['indexes']}"

        # an empty vector bucket may be deleted even when another account holds
        # indexes in a vector bucket with the same name
        for conn in (conn0, conn2):
            result = conn.delete_vector_bucket(vectorBucketName=bucket_name)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            assert not _vector_bucket_exists(conn, bucket_name)

        # the vector bucket of the first account, and its index, are not affected
        assert _vector_bucket_exists(conn1, bucket_name)
        result = conn1.list_indexes(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        index_names = [i['indexName'] for i in result['indexes']]
        assert index_names == [index_name], \
            f"account '{conn1.account_id}' sees the indexes: {index_names}"
    finally:
        _cleanup_shared_vector_bucket((conn0, conn1, conn2), bucket_name)


@pytest.mark.vector_bucket_test
def test_account_indexes_isolated():
    """ the indexes, and the vectors, of a vector bucket of one account are not
    visible in the vector bucket of another account that has the same name. the
    same goes for a user of that tenant that has no account """
    dimension = 8
    num_vectors = 5
    bucket_name = gen_bucket_name()
    shared_index_name = 'index-of-all'
    conn0 = connection()
    conn1 = another_account_user()
    conn2 = another_account_user()
    conns = (conn0, conn1, conn2)
    own_index_names = ['index-of-owner-' + str(i) for i in range(len(conns))]
    keys = [['owner-{}-vec-{}'.format(i, j) for j in range(num_vectors)] for i in range(len(conns))]
    try:
        _share_backing_bucket(bucket_name, (conn1, conn2))
        for conn, own_index_name, own_keys in zip(conns, own_index_names, keys):
            result = conn.create_vector_bucket(vectorBucketName=bucket_name)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            # an index with a name that is used by all, and one with a name of its own
            for index_name in (shared_index_name, own_index_name):
                result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                           dataType='float32', dimension=dimension,
                                           distanceMetric='euclidean')
                assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            vectors = [{'key': key, 'data': generate_data(dimension)} for key in own_keys]
            result = conn.put_vectors(vectorBucketName=bucket_name, indexName=shared_index_name,
                                      vectors=vectors)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        for i, conn in enumerate(conns):
            # only the indexes of the owner are listed
            result = conn.list_indexes(vectorBucketName=bucket_name)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            index_names = sorted(index['indexName'] for index in result['indexes'])
            assert index_names == sorted((shared_index_name, own_index_names[i])), \
                f"owner {i} sees the indexes: {index_names}"

            # the indexes of the other owners cannot be fetched
            for other_index_name in own_index_names[:i] + own_index_names[i+1:]:
                with pytest.raises(conn.exceptions.ClientError) as exc_info:
                    conn.get_index(vectorBucketName=bucket_name, indexName=other_index_name)
                assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 404

            # only the vectors of the owner are listed
            result = conn.list_vectors(vectorBucketName=bucket_name, indexName=shared_index_name)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            listed_keys = sorted(v['key'] for v in result['vectors'])
            assert listed_keys == sorted(keys[i]), f"owner {i} lists the vectors: {listed_keys}"

            # the vectors of the other owners cannot be fetched by their keys
            other_keys = [key for j, owner_keys in enumerate(keys) if j != i for key in owner_keys]
            result = conn.get_vectors(vectorBucketName=bucket_name, indexName=shared_index_name,
                                      keys=other_keys)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            assert result['vectors'] == [], \
                f"owner {i} fetched the vectors of the other owners: {result['vectors']}"
    finally:
        _cleanup_shared_vector_bucket(conns, bucket_name)


@pytest.mark.tenant_test
def test_backing_bucket_of_another_tenant():
    """ the backing bucket of a vector bucket is looked up in the tenant of the user.
    a bucket with the same name that belongs to another tenant is not used instead,
    even when its policy allows the user to access it """
    if not has_backing_bucket():
        pytest.skip("only applies to backend with a backing bucket")

    bucket_name = gen_bucket_name()
    owner = another_user(tenant=gen_tenant_name())
    other = another_user(tenant=gen_tenant_name())
    try:
        _create_s3bucket(owner.s3, bucket_name)
        policy = json.dumps({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"AWS": [f"arn:aws:iam::{other.tenant}:user/{other.uid}"]},
                "Action": "s3:*",
                "Resource": [
                    f"arn:aws:s3:::{bucket_name}",
                    f"arn:aws:s3:::{bucket_name}/*"
                ]
            }]
        })
        owner.s3.put_bucket_policy(Bucket=bucket_name, Policy=policy)

        # the tenant of the other user has no bucket with that name, so it has no
        # backing bucket for the vector bucket
        with pytest.raises(other.exceptions.ClientError) as exc_info:
            other.create_vector_bucket(vectorBucketName=bucket_name)
        assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 404, \
            f"unexpected reply: {exc_info.value.response}"
        assert not _vector_bucket_exists(other, bucket_name)

        # and nothing was written to the bucket of the other tenant
        result = owner.s3.list_objects_v2(Bucket=bucket_name)
        assert result['KeyCount'] == 0, f"the bucket of tenant '{owner.tenant}' holds: {result}"

        # the bucket backs the vector bucket of its own tenant only
        result = owner.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert _vector_bucket_exists(owner, bucket_name)
        assert not _vector_bucket_exists(other, bucket_name)
    finally:
        _cleanup_vector_bucket(owner, bucket_name, owner.s3)


@pytest.mark.tenant_test
def test_tenant_account_vector_buckets():
    """ an account may belong to a tenant. its vector buckets are in the namespace
    of the account, while their backing buckets are in the tenant of the account """
    dimension = 4
    index_name = 'index-of-the-account'
    bucket_name = gen_bucket_name()
    conn = another_account_user(tenant=gen_tenant_name())
    try:
        _create_vector_bucket(conn, bucket_name, conn.s3)
        result = conn.get_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert result['vectorBucket']['vectorBucketArn'] == \
            'arn:aws:s3vectors::{}:bucket/{}'.format(conn.account_id, bucket_name)

        result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                   dataType='float32', dimension=dimension,
                                   distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        vectors = generate_vectors(2, dimension)
        result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        result = conn.list_vectors(vectorBucketName=bucket_name, indexName=index_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert sorted(v['key'] for v in result['vectors']) == sorted(v['key'] for v in vectors)

        if has_backing_bucket():
            # the data is in the bucket of the tenant, under the ID of the account
            result = conn.s3.list_objects_v2(Bucket=bucket_name)
            keys = [obj['Key'] for obj in result.get('Contents', [])]
            assert keys, "the backing bucket is empty"
            assert all(key.startswith(conn.account_id + '/') for key in keys), \
                f"the backing bucket holds: {keys}"

        # deleting the vector bucket has to reach its indexes, in the backing bucket
        # of the tenant: it fails while they exist, and succeeds once they are gone
        with pytest.raises(conn.exceptions.ClientError) as exc_info:
            conn.delete_vector_bucket(vectorBucketName=bucket_name)
        assert exc_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 409
        assert exc_info.value.response['Error']['Code'] == 'BucketNotEmpty'
        assert _vector_bucket_exists(conn, bucket_name)
        result = conn.delete_index(vectorBucketName=bucket_name, indexName=index_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        result = conn.delete_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert not _vector_bucket_exists(conn, bucket_name)
    finally:
        _cleanup_vector_bucket(conn, bucket_name, conn.s3)
def _setup_vector_bucket_with_index(conn, bucket_name, index_name, dimension=4):
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    result = conn.create_index(
        vectorBucketName=bucket_name,
        indexName=index_name,
        dataType='float32',
        dimension=dimension,
        distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = [
        {'key': 'v0', 'data': generate_data(dimension, 0)},
        {'key': 'v1', 'data': generate_data(dimension, 1)}
    ]
    result = conn.put_vectors(
        vectorBucketName=bucket_name,
        indexName=index_name,
        vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

# Basic vector bucket policy management test 
@pytest.mark.vector_test
def test_put_get_delete_vector_bucket_policy():
    owner = connection()
    bucket_name = gen_bucket_name()
    index_name = "test-index"
    _ensure_s3_bucket_for_vector_bucket(bucket_name) 
    _setup_vector_bucket_with_index(owner, bucket_name, index_name)

    bucket_arn = 'arn:aws:s3vectors:::bucket/{}'.format(bucket_name)
    policy = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Principal": "*",
                       "Action": "s3vectors:GetVectors",
                       "Resource": bucket_arn}]
    })

    result = owner.put_vector_bucket_policy(
        vectorBucketName=bucket_name, policy=policy)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 204

    #get
    result = owner.get_vector_bucket_policy(vectorBucketName=bucket_name)
    returned_policy = json.loads(result['policy'])
    assert returned_policy == json.loads(policy)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    #delete
    result = owner.delete_vector_bucket_policy(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 204

    # post delete get must fail
    with pytest.raises(owner.exceptions.ClientError) as err_info:
        owner.get_vector_bucket_policy(vectorBucketName=bucket_name)
    assert err_info.value.response['Error']['Code'] == 'NoSuchBucketPolicy'

    #cleanup
    owner.delete_vector_bucket_policy(vectorBucketName=bucket_name)
    _delete_vector_bucket(owner, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

# Test of index operations with policy
@pytest.mark.vector_test
def test_create_get_list_delete_index_with_policy():
    owner = connection()
    other = another_user()
    other_arn = f"arn:aws:iam:::user/{other.uid}"
    bucket_name = gen_bucket_name()
    index_name = 'test-index'
    dimension = 128
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    # access to the backing bucket is not enough: the vector bucket policy is
    # verified as well
    _allow_backing_bucket_access(bucket_name, [other_arn])
    result = owner.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.create_index(vectorBucketName=bucket_name, indexName=index_name,
                           dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    policy = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": other_arn},
            "Action": "s3vectors:CreateIndex",
            "Resource": f"arn:aws:s3vectors:::bucket/{bucket_name}"
        }]
    })
    owner.put_vector_bucket_policy(vectorBucketName=bucket_name, policy=policy)

    result = other.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.get_index(vectorBucketName=bucket_name, indexName=index_name)
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.list_indexes(vectorBucketName=bucket_name)
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.delete_index(vectorBucketName=bucket_name, indexName=index_name)
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    policy = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": other_arn},
            "Action": ["s3vectors:GetIndex", "s3vectors:ListIndexes", "s3vectors:DeleteIndex"],
            "Resource": f"arn:aws:s3vectors:::bucket/{bucket_name}"
        }]
    })
    owner.put_vector_bucket_policy(vectorBucketName=bucket_name, policy=policy)

    result = other.get_index(vectorBucketName=bucket_name, indexName=index_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert result['index']['indexName'] == index_name

    result = other.list_indexes(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert index_name in [i['indexName'] for i in result['indexes']]

    result = other.delete_index(vectorBucketName=bucket_name, indexName=index_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    _delete_vector_bucket(owner, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)

# Vector operations with policy
@pytest.mark.vector_test
def test_put_get_list_query_delete_vectors_with_policy():
    owner = connection()
    other = another_user()
    other_arn = f"arn:aws:iam:::user/{other.uid}"
    bucket_name = gen_bucket_name()
    index_name = 'test-index'
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    # access to the backing bucket is not enough: the vector bucket policy is
    # verified as well
    _allow_backing_bucket_access(bucket_name, [other_arn])
    _setup_vector_bucket_with_index(owner, bucket_name, index_name, dimension=dimension)

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                          vectors=[{'key': 'v1', 'data': generate_data(dimension, 1)}])
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.get_vectors(vectorBucketName=bucket_name, indexName=index_name, keys=['v0'])
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.list_vectors(vectorBucketName=bucket_name, indexName=index_name)
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                            queryVector=generate_data(dimension, 0), topK=1)
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.delete_vectors(vectorBucketName=bucket_name, indexName=index_name, keys=['v0'])
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    policy = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": other_arn},
            "Action": [
                "s3vectors:PutVectors",
                "s3vectors:GetVectors",
                "s3vectors:ListVectors",
                "s3vectors:QueryVectors"
            ],
            "Resource": f"arn:aws:s3vectors:::bucket/{bucket_name}"
        }]
    })
    owner.put_vector_bucket_policy(vectorBucketName=bucket_name, policy=policy)

    other_vec_data = generate_data(dimension, 2)
    result = other.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                               vectors=[{'key': 'v-other', 'data': other_vec_data}])
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    result = other.get_vectors(vectorBucketName=bucket_name, indexName=index_name, keys=['v-other'])
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    result = other.list_vectors(vectorBucketName=bucket_name, indexName=index_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    result = other.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                 queryVector=other_vec_data, topK=1)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.delete_vectors(vectorBucketName=bucket_name, indexName=index_name, keys=['v-other'])
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    policy = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": other_arn},
            "Action": "s3vectors:DeleteVectors",
            "Resource": f"arn:aws:s3vectors:::bucket/{bucket_name}"
        }]
    })
    owner.put_vector_bucket_policy(vectorBucketName=bucket_name, policy=policy)

    result = other.delete_vectors(vectorBucketName=bucket_name, indexName=index_name, keys=['v-other'])
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    _delete_vector_bucket(owner, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.vector_test
def test_vector_bucket_policy_ops_with_implicit_deny():
    owner = connection()
    other = another_user()
    bucket_name = gen_bucket_name()
    index_name = 'test-index'
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    _setup_vector_bucket_with_index(owner, bucket_name, index_name, dimension=dimension)

    # bucket-level operations
    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.get_vector_bucket(vectorBucketName=bucket_name)
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    # ListVectorBuckets always succeeds, but shows only the caller's own buckets
    result = other.list_vector_buckets()
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert bucket_name not in [b['vectorBucketName'] for b in result['vectorBuckets']]

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.delete_vector_bucket(vectorBucketName=bucket_name)
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    # index-level operations
    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.create_index(vectorBucketName=bucket_name, indexName='new-index',
                           dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.get_index(vectorBucketName=bucket_name, indexName=index_name)
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.list_indexes(vectorBucketName=bucket_name)
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.delete_index(vectorBucketName=bucket_name, indexName=index_name)
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    # vector-level operations
    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                          vectors=[{'key': 'v2', 'data': generate_data(dimension, 2)}])
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.get_vectors(vectorBucketName=bucket_name, indexName=index_name, keys=['v0'])
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.list_vectors(vectorBucketName=bucket_name, indexName=index_name)
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                            queryVector=generate_data(dimension, 0), topK=1)
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    with pytest.raises(other.exceptions.ClientError) as err_info:
        other.delete_vectors(vectorBucketName=bucket_name, indexName=index_name, keys=['v0'])
    assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

    # cleanup
    _delete_vector_bucket(owner, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)



@pytest.mark.vector_test
def test_vector_bucket_policy_account_level():
    dimension = 4
    index_name = 'test-index'

    # two root users of the same account
    owner = another_account_user()
    account_peer = another_account_user(account_id=owner.account_id)
    # a regular user that does not belong to the account
    outsider = another_user()
    outsider_arn = f"arn:aws:iam:::user/{outsider.uid}"

    bucket_name = gen_bucket_name()
    try:
        _create_vector_bucket(owner, bucket_name, owner.s3)
        # the outsider is allowed to use the backing bucket, so that only the
        # policy of the vector bucket decides on its access
        _allow_backing_bucket_access(bucket_name, [outsider_arn], owner.s3)
        result = owner.create_index(vectorBucketName=bucket_name, indexName=index_name,
                                    dataType='float32', dimension=dimension,
                                    distanceMetric='euclidean')
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        result = owner.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                   vectors=[{'key': 'v0', 'data': generate_data(dimension, 0)}])
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        # the ARNs hold the account, and are the way users outside of the account
        # refer to the vector bucket and its index
        result = owner.get_vector_bucket(vectorBucketName=bucket_name)
        bucket_arn = result['vectorBucket']['vectorBucketArn']
        assert owner.account_id in bucket_arn
        result = owner.get_index(vectorBucketName=bucket_name, indexName=index_name)
        index_arn = result['index']['indexArn']

        # same-account peer can perform all operations without any bucket policy
        result = account_peer.get_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        result = account_peer.list_vector_buckets()
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert bucket_name in [b['vectorBucketName'] for b in result['vectorBuckets']]

        result = account_peer.get_index(vectorBucketName=bucket_name, indexName=index_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        result = account_peer.list_indexes(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert index_name in [i['indexName'] for i in result['indexes']]

        result = account_peer.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                          keys=['v0'])
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        result = account_peer.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                            queryVector=generate_data(dimension, 0), topK=1)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # the name of the vector bucket is looked up in the namespace of the
        # outsider, which has no such bucket
        with pytest.raises(outsider.exceptions.ClientError) as err_info:
            outsider.get_vector_bucket(vectorBucketName=bucket_name)
        assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 404

        # outsider is denied all operations without a policy
        with pytest.raises(outsider.exceptions.ClientError) as err_info:
            outsider.get_vector_bucket(vectorBucketArn=bucket_arn)
        assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

        with pytest.raises(outsider.exceptions.ClientError) as err_info:
            outsider.get_index(indexArn=index_arn)
        assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

        with pytest.raises(outsider.exceptions.ClientError) as err_info:
            outsider.get_vectors(indexArn=index_arn, keys=['v0'])
        assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

        # a policy grants the outsider read access; write operations remain denied
        policy = json.dumps({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"AWS": outsider_arn},
                "Action": ["s3vectors:GetVectors", "s3vectors:QueryVectors",
                           "s3vectors:GetIndex", "s3vectors:ListIndexes"],
                "Resource": bucket_arn
            }]
        })
        owner.put_vector_bucket_policy(vectorBucketName=bucket_name, policy=policy)

        result = outsider.get_index(indexArn=index_arn)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert result['index']['indexArn'] == index_arn

        result = outsider.get_vectors(indexArn=index_arn, keys=['v0'])
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert [v['key'] for v in result['vectors']] == ['v0']

        with pytest.raises(outsider.exceptions.ClientError) as err_info:
            outsider.put_vectors(indexArn=index_arn,
                                 vectors=[{'key': 'v1', 'data': generate_data(dimension, 1)}])
        assert err_info.value.response['ResponseMetadata']['HTTPStatusCode'] == 403

        # the same-account peer is not affected by the policy: it still has full access
        result = account_peer.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                          keys=['v0'])
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    finally:
        _cleanup_vector_bucket(owner, bucket_name, owner.s3)


def test_concurrent_conditional_lock_acquisition():
    """Test that when multiple threads race to acquire the same lock via
    conditional PUT (If-None-Match: *), exactly one wins and all others fail
    with PreconditionFailed."""
    s3conn = connection('s3')
    bucket_name = gen_bucket_name()
    s3conn.create_bucket(Bucket=bucket_name)
    lock_key = '.s3v-lock-concurrent-test.lock'

    num_threads = 10
    results = [None] * num_threads

    def try_acquire(thread_id):
        """Each thread creates its own S3 client and attempts a conditional PUT."""
        thread_conn = connection('s3')
        body = json.dumps({'token': f'thread-{thread_id}', 'timestamp': int(time.time())})
        try:
            resp = thread_conn.put_object(Bucket=bucket_name, Key=lock_key,
                                          Body=body.encode(), IfNoneMatch='*')
            results[thread_id] = ('won', resp.get('ETag', '').strip('"'))
        except thread_conn.exceptions.ClientError as e:
            results[thread_id] = ('lost', e.response['Error']['Code'])

    threads = [threading.Thread(target=try_acquire, args=(i,)) for i in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    winners = [(i, r) for i, r in enumerate(results) if r[0] == 'won']
    losers = [(i, r) for i, r in enumerate(results) if r[0] == 'lost']

    log.info('concurrent lock results: %d winners, %d losers', len(winners), len(losers))
    for i, r in winners:
        log.info('  thread %d: WON (ETag=%s)', i, r[1])
    for i, r in losers:
        log.info('  thread %d: lost (%s)', i, r[1])

    assert len(winners) == 1, f'exactly one thread must win, but {len(winners)} won: {winners}'
    assert len(losers) == num_threads - 1
    for _, r in losers:
        assert r[1] == 'PreconditionFailed', f'losers must get PreconditionFailed, got {r[1]}'

    # verify the winner's token is in the lock object
    winner_id = winners[0][0]
    get_result = s3conn.get_object(Bucket=bucket_name, Key=lock_key)
    body = json.loads(get_result['Body'].read().decode())
    assert body['token'] == f'thread-{winner_id}'
    log.info('verified: lock object contains winner thread-%d token', winner_id)

    # cleanup
    s3conn.delete_object(Bucket=bucket_name, Key=lock_key)
    s3conn.delete_bucket(Bucket=bucket_name)



def test_below_threshold_no_rebuild():
    """Test that inserting fewer vectors than the threshold does not trigger a rebuild.
    Queries should still work via brute-force search (no vector index needed)."""
    dimension = 16
    conn = connection()
    bucket_name = gen_bucket_name()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    index_name = 'no-rebuild-index'
    result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name, dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # insert only 100 vectors (below default threshold of 256)
    vectors = generate_vectors(100, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # wait for background manager to process the notification, then verify no rebuild
    time.sleep(5)
    stats = get_index_stats(conn, bucket_name, index_name)
    log.info('below-threshold stats: %s', stats)
    assert stats['numIndexSegments'] == 0, 'index should not be built below threshold'

    # queries should work via brute-force (no vector index)
    top_k = 5
    query_vector = generate_data(dimension, 42)
    result = conn.query_vectors(vectorBucketName=bucket_name, indexName=index_name, queryVector=query_vector, topK=top_k)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert len(result['vectors']) == top_k
    assert 'vec-42' in [v['key'] for v in result['vectors']]

    # cleanup
    _clean_s3_objects_for_vector_bucket(bucket_name)
    _ = _delete_vector_bucket(conn, bucket_name)


def _grant_admin_caps():
    """Grant the main test user 'buckets=read' so it can call GET on
    the ceph admin REST API at /admin/vectorbucket. Idempotent — safe to call
    multiple times."""
    uid = _admin_json(['user', 'info', '--access-key', get_access_key()])['user_id']
    _, ret = admin(['caps', 'add', '--uid', uid, '--caps', 'buckets=read'])
    assert ret == 0, f'failed to grant buckets=read cap to {uid}'


def get_rebuild_admin_status(since=0, bucket='', tenant=''):
    """Query the ceph admin REST API (/admin/vectorbucket/rebuild) for
    this RGW instance's background rebuild status + event log. Replaces log
    scraping. Returns the parsed JSON response. Optionally filter by bucket
    and/or tenant.

    Uses stdlib urllib (not requests) so it works with the offline wheelhouse
    used by tox, which ships boto3/botocore but not requests."""
    import ssl
    import urllib.request
    import urllib.error
    from botocore.auth import S3SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    hostname = get_config_host()
    port_no = get_config_port()
    scheme = 'https://' if port_no in (443, 8443) else 'http://'

    params = {}
    if since:
        params['since'] = str(since)
    if bucket:
        params['vectorbucket'] = bucket
    if tenant:
        params['tenant'] = tenant

    url = f'{scheme}{hostname}:{port_no}/admin/vectorbucket/rebuild'
    # Send the Host header explicitly, so that the signed value and the sent
    # value are the same: botocore signs the host WITHOUT the port when it is
    # the default one of the scheme (80/443), while urllib sends it WITH the
    # port of the URL. RGW signs the header it received, so on a default port
    # (as in teuthology) the signatures differ and the request gets a 403.
    headers = {'Host': f'{hostname}:{port_no}'}
    creds = Credentials(get_access_key(), get_secret_key())
    request = AWSRequest(method='GET', url=url, params=params, headers=headers)
    # S3SigV4Auth (not plain SigV4Auth): RGW is an S3 service, so it expects the
    # x-amz-content-sha256 header and S3-style path canonicalization. Plain
    # SigV4Auth omits that header, causing a SignatureDoesNotMatch (403).
    S3SigV4Auth(creds, 's3', get_config_zonegroup()).add_auth(request)
    # AWSRequest.url does NOT include params; only .prepare() folds the query
    # string into the URL (and carries the signed Authorization header over).
    prepared = request.prepare()

    ctx = None
    if scheme == 'https://':
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE

    req = urllib.request.Request(prepared.url, headers=dict(prepared.headers),
                                 method='GET')
    try:
        with urllib.request.urlopen(req, context=ctx) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as e:
        body = e.read().decode('utf-8', 'replace')
        raise AssertionError(
            f'admin rebuild-status request failed: HTTP {e.code} {e.reason}: {body}')


def wait_for_max_concurrent_rebuilds(expected, timeout=20):
    """Poll the admin API until the RGW daemon reports it has actually observed
    the given rgw_s3vector_max_concurrent_rebuilds value.

    `ceph config set` writes the mon config db; the daemon applies the change a
    moment later (asynchronously). The admin status reads the *same* cct config
    key that the background worker's spawn gate reads
    (active_rebuilds >= max_concurrent), so once this reports `expected`, the
    worker is guaranteed to see it on its next poll too. Requires admin caps
    (call _grant_admin_caps() first)."""
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = get_rebuild_admin_status()['status']['max_concurrent_rebuilds']
        if last == expected:
            return
        time.sleep(0.5)
    raise AssertionError(
        f'RGW did not apply rgw_s3vector_max_concurrent_rebuilds={expected} '
        f'within {timeout}s (last observed {last})')


def verify_max_concurrency(spawn_events, finish_events, max_concurrent):
    """Verify that the active_rebuilds counter reported in spawn and finish
    log messages never exceeds max_concurrent. These values come directly
    from the C++ atomic counter — the ground truth.
    Returns the observed peak active_rebuilds across all events."""
    peak = 0
    for e in spawn_events:
        assert e['active_rebuilds'] <= max_concurrent, (
            f'active_rebuilds={e["active_rebuilds"]} at spawn of '
            f'{e["index"]} exceeds max_concurrent={max_concurrent}')
        peak = max(peak, e['active_rebuilds'])
    for e in finish_events:
        assert e['active_rebuilds'] <= max_concurrent + 1, (
            f'active_rebuilds={e["active_rebuilds"]} at finish of '
            f'{e["index"]} exceeds max_concurrent={max_concurrent}')
        peak = max(peak, e['active_rebuilds'])

    assert len(spawn_events) == len(finish_events), (
        f'spawn/finish count mismatch: {len(spawn_events)} spawns '
        f'vs {len(finish_events)} finishes')

    return peak


def test_concurrent_rebuild_limit():
    """Test that the background rebuild system respects the max_concurrent_rebuilds limit.
    Creates multiple indexes, inserts vectors concurrently, then verifies via the ceph
    admin REST API that at most max_concurrent_rebuilds were in-flight simultaneously."""
    max_concurrent = 2
    num_indexes = 5
    dimension = 32
    vectors_per_index = 500

    # allow the test user to query the admin rebuild-status endpoint
    _grant_admin_caps()

    # configure concurrency limit and disable cooldown
    set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', max_concurrent)
    set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', 0)

    conn = connection()
    bucket_name = gen_bucket_name()
    index_names = [f'idx-{i}' for i in range(num_indexes)]

    try:
        # record start time to filter events (analogous to the old log offset)
        before_time = int(time.time())

        # create bucket and indexes
        _ensure_s3_bucket_for_vector_bucket(bucket_name)
        result = conn.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        for idx_name in index_names:
            result = conn.create_index(vectorBucketName=bucket_name, indexName=idx_name,
                                       dataType='float32', dimension=dimension,
                                       distanceMetric='euclidean')
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        # insert vectors concurrently using threads
        errors = []
        def insert_vectors(idx_name):
            try:
                t_conn = connection()
                vectors = generate_vectors(vectors_per_index, dimension)
                for i, v in enumerate(vectors):
                    v['key'] = f'{idx_name}-vec-{i}'
                batch_size = 100
                for batch_start in range(0, vectors_per_index, batch_size):
                    batch = vectors[batch_start:batch_start + batch_size]
                    result = t_conn.put_vectors(vectorBucketName=bucket_name,
                                                indexName=idx_name, vectors=batch)
                    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            except Exception as e:
                errors.append((idx_name, e))

        threads = []
        for idx_name in index_names:
            t = threading.Thread(target=insert_vectors, args=(idx_name,))
            threads.append(t)
            t.start()
        for t in threads:
            t.join()

        assert not errors, f'insert errors: {errors}'
        log.info('all %d indexes populated with %d vectors each', num_indexes, vectors_per_index)

        # wait for all rebuilds to complete
        for idx_name in index_names:
            wait_for_index_rebuild(conn, bucket_name, idx_name, timeout=120)

        log.info('all %d indexes rebuilt successfully', num_indexes)

        # query the admin API and verify concurrency. limit_reached events are
        # global (no bucket), so query without a bucket filter and filter
        # spawn/finish client-side by bucket.
        status = get_rebuild_admin_status(since=before_time)
        events = status['rebuild_events']
        spawn_events = [e for e in events
                        if e['type'] == 'spawn' and e.get('bucket') == bucket_name]
        finish_events = [e for e in events
                         if e['type'] == 'finish' and e.get('bucket') == bucket_name]
        limit_events = [e for e in events if e['type'] == 'limit_reached']

        log.info('admin events: %d spawns, %d finishes, %d limit-reached',
                 len(spawn_events), len(finish_events), len(limit_events))
        for e in spawn_events:
            log.info('  spawn: %s.%s active_rebuilds=%d/%d',
                     e['bucket'], e['index'], e['active_rebuilds'], e['max_concurrent'])
        for e in finish_events:
            log.info('  finish: %s.%s active_rebuilds=%d',
                     e['bucket'], e['index'], e['active_rebuilds'])

        assert len(spawn_events) >= num_indexes, (
            f'expected at least {num_indexes} spawn events, got {len(spawn_events)}')
        assert len(finish_events) >= num_indexes, (
            f'expected at least {num_indexes} finish events, got {len(finish_events)}')
        assert len(limit_events) >= 1, (
            f'expected concurrency limit reached at least once, got {len(limit_events)}')

        peak = verify_max_concurrency(spawn_events, finish_events, max_concurrent)
        log.info('peak active_rebuilds: %d (limit: %d)', peak, max_concurrent)

    finally:
        _clean_s3_objects_for_vector_bucket(bucket_name)
        _ = _delete_vector_bucket(conn, bucket_name)
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', 5)


@pytest.mark.explain_plan_test
def test_explain_only_returns_plan_without_results():
    """explainOnly=True returns only queryPlan, no vectors or distanceMetric."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.create_index(vectorBucketName=bucket_name, indexName='idx',
        dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = generate_vectors(10, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName='idx', vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)
    result = conn.query_vectors(vectorBucketName=bucket_name, indexName='idx',
        queryVector=query_vector, topK=3, explainOnly=True)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert 'queryPlan' in result, "explainOnly response must contain queryPlan"
    assert len(result['queryPlan']) > 0, "queryPlan must not be empty"
    assert len(result.get('vectors', [])) == 0, "explainOnly must not return vectors"

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.explain_plan_test
def test_explain_plan_returns_plan_with_results():
    """explainPlan=True returns queryPlan alongside normal query results."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.create_index(vectorBucketName=bucket_name, indexName='idx',
        dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = generate_vectors(10, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName='idx', vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)
    result = conn.query_vectors(vectorBucketName=bucket_name, indexName='idx',
        queryVector=query_vector, topK=3, explainPlan=True)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert 'queryPlan' in result, "explainPlan response must contain queryPlan"
    assert len(result['queryPlan']) > 0
    assert len(result['vectors']) == 3, "explainPlan must also return vectors"
    assert result['distanceMetric'] == 'euclidean'

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.explain_plan_test
def test_normal_query_has_no_plan():
    """Normal query (no explain flags) must not contain queryPlan."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.create_index(vectorBucketName=bucket_name, indexName='idx',
        dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = generate_vectors(10, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName='idx', vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)
    result = conn.query_vectors(vectorBucketName=bucket_name, indexName='idx',
        queryVector=query_vector, topK=3)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert 'queryPlan' not in result, "normal query must not contain queryPlan"
    assert len(result['vectors']) == 3

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.explain_plan_test
def test_explain_plan_brute_force_scan():
    """With few vectors (no vector index built), the plan should show
    KNNVectorDistance (brute force flat scan) and NOT ANNSubIndex."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 8
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.create_index(vectorBucketName=bucket_name, indexName='idx',
        dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = generate_vectors(50, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName='idx', vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)
    result = conn.query_vectors(vectorBucketName=bucket_name, indexName='idx',
        queryVector=query_vector, topK=5, explainOnly=True)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    plan = result['queryPlan']
    log.info('brute force plan:\n%s', plan)

    assert 'KNNVectorDistance' in plan, \
        "plan should use KNNVectorDistance for brute force scan"
    assert 'ANNSubIndex' not in plan, \
        "plan should NOT contain ANNSubIndex when no vector index exists"
    assert 'ANNIvfPartition' not in plan, \
        "plan should NOT contain ANNIvfPartition when no vector index exists"

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.explain_plan_test
def test_explain_plan_vector_index_used():
    """After building a vector index (500+ vectors), the plan should show
    ANNSubIndex or ANNIvfPartition instead of KNNVectorDistance."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 32
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.create_index(vectorBucketName=bucket_name, indexName='idx',
        dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    batch_size = 100
    total_vectors = 500
    for batch_start in range(0, total_vectors, batch_size):
        batch_end = min(batch_start + batch_size, total_vectors)
        vectors = generate_vectors(batch_end - batch_start, dimension)
        for i, v in enumerate(vectors):
            v['key'] = f'vec-{batch_start + i}'
        result = conn.put_vectors(vectorBucketName=bucket_name, indexName='idx', vectors=vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    wait_for_index_rebuild(conn, bucket_name, 'idx')

    query_vector = generate_data(dimension, 42)
    result = conn.query_vectors(vectorBucketName=bucket_name, indexName='idx',
        queryVector=query_vector, topK=5, explainOnly=True)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    plan = result['queryPlan']
    log.info('indexed plan:\n%s', plan)

    has_ann = 'ANNSubIndex' in plan or 'ANNIvfPartition' in plan
    assert has_ann, \
        f"plan should use ANNSubIndex or ANNIvfPartition when vector index exists, got:\n{plan}"

    # cleanup
    _clean_s3_objects_for_vector_bucket(bucket_name)
    _ = _delete_vector_bucket(conn, bucket_name)


@pytest.mark.explain_plan_test
def test_explain_plan_topk_visible():
    """The topK parameter should appear in the plan as a GlobalLimitExec fetch value."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.create_index(vectorBucketName=bucket_name, indexName='idx',
        dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = generate_vectors(20, dimension)
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName='idx', vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)

    for top_k in [3, 7, 15]:
        result = conn.query_vectors(vectorBucketName=bucket_name, indexName='idx',
            queryVector=query_vector, topK=top_k, explainOnly=True)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        plan = result['queryPlan']
        assert f'fetch={top_k}' in plan, \
            f"plan should contain fetch={top_k} for topK={top_k}, got:\n{plan}"

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.explain_plan_test
def test_explain_plan_distance_metric():
    """The distance metric (euclidean vs cosine) should be visible in the plan."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = generate_vectors(10, dimension)
    query_vector = generate_data(dimension, 0)

    for metric in ['euclidean', 'cosine']:
        index_name = f'idx-{metric}'
        result = conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
            dataType='float32', dimension=dimension, distanceMetric=metric)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        result = conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        result = conn.query_vectors(vectorBucketName=bucket_name, indexName=index_name,
            queryVector=query_vector, topK=3, explainOnly=True)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        plan = result['queryPlan']
        log.info('plan for metric=%s:\n%s', metric, plan)

        plan_lower = plan.lower()
        if metric == 'euclidean':
            assert 'l2' in plan_lower or 'euclidean' in plan_lower, \
                f"plan for euclidean metric should mention L2 or euclidean, got:\n{plan}"
        elif metric == 'cosine':
            assert 'cosine' in plan_lower, \
                f"plan for cosine metric should mention cosine, got:\n{plan}"

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.explain_plan_test
def test_explain_plan_prefilter_on_filterable_column():
    """When a filter on a filterable (schema) column is applied, the plan
    should show it as a pre-filter: a FilterExec with the column predicate
    placed BELOW KNNVectorDistance (inside the scan pipeline), and the
    LanceRead node should contain full_filter with the predicate.
    JSON metadata filters (non-filterable) are handled at the RGW layer
    and do NOT appear in the DataFusion plan."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 4
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    filterable_keys = [{'name': 'genre'}]
    result = conn.create_index(vectorBucketName=bucket_name, indexName='idx',
        dataType='float32', dimension=dimension, distanceMetric='euclidean',
        metadataConfiguration={'filterableMetadataKeys': filterable_keys})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    vectors = [
        {'key': f'v{i}', 'data': generate_data(dimension, i),
         'metadata': json.dumps({'genre': 'rock' if i % 2 == 0 else 'jazz'})}
        for i in range(10)
    ]
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName='idx', vectors=vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    query_vector = generate_data(dimension, 0)

    # without filter — plan has no genre reference
    result_no_filter = conn.query_vectors(vectorBucketName=bucket_name, indexName='idx',
        queryVector=query_vector, topK=5, explainOnly=True)
    plan_no_filter = result_no_filter['queryPlan']
    assert 'genre' not in plan_no_filter, \
        f"plan without filter should not mention genre, got:\n{plan_no_filter}"

    # with filterable column filter — plan should show pre-filter
    result_with_filter = conn.query_vectors(vectorBucketName=bucket_name, indexName='idx',
        queryVector=query_vector, topK=5, filter={'genre': 'rock'}, explainOnly=True)
    plan_with_filter = result_with_filter['queryPlan']
    log.info('plan with pre-filter:\n%s', plan_with_filter)

    # the filter predicate should appear in the plan (as FilterExec or in LanceRead full_filter)
    assert 'genre' in plan_with_filter, \
        f"pre-filter plan should contain the genre column predicate, got:\n{plan_with_filter}"

    # verify the FilterExec with genre is BELOW KNNVectorDistance (pre-filter position)
    lines = plan_with_filter.split('\n')
    knn_line = None
    genre_filter_line = None
    for i, line in enumerate(lines):
        if 'KNNVectorDistance' in line and knn_line is None:
            knn_line = i
        if 'genre' in line and 'FilterExec' in line and genre_filter_line is None:
            genre_filter_line = i
    if knn_line is not None and genre_filter_line is not None:
        assert genre_filter_line > knn_line, \
            f"FilterExec with genre (line {genre_filter_line}) should be below " \
            f"KNNVectorDistance (line {knn_line}) for pre-filtering"

    # verify LanceRead shows full_filter with the predicate
    assert 'full_filter=' in plan_with_filter, \
        f"LanceRead should show full_filter with the predicate, got:\n{plan_with_filter}"

    # cleanup
    _ = _delete_vector_bucket(conn, bucket_name)
    _delete_s3_bucket_for_vector_bucket(bucket_name)


@pytest.mark.explain_plan_test
def test_explain_plan_hybrid_scan():
    """After building an index and adding new unindexed rows, the plan should
    show a hybrid scan pattern (UnionExec or both ANNSubIndex and KNNVectorDistance)."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 32
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.create_index(vectorBucketName=bucket_name, indexName='idx',
        dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # insert 500 vectors and wait for index build
    batch_size = 100
    total_vectors = 500
    for batch_start in range(0, total_vectors, batch_size):
        batch_end = min(batch_start + batch_size, total_vectors)
        vectors = generate_vectors(batch_end - batch_start, dimension)
        for i, v in enumerate(vectors):
            v['key'] = f'vec-{batch_start + i}'
        result = conn.put_vectors(vectorBucketName=bucket_name, indexName='idx', vectors=vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    wait_for_index_rebuild(conn, bucket_name, 'idx')

    # add new unindexed rows (below rebuild threshold)
    new_vectors = generate_vectors(50, dimension)
    for i, v in enumerate(new_vectors):
        v['key'] = f'new-{i}'
    result = conn.put_vectors(vectorBucketName=bucket_name, indexName='idx', vectors=new_vectors)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # verify unindexed rows exist
    stats = get_index_stats(conn, bucket_name, 'idx')
    log.info('hybrid scan stats: %s', stats)

    query_vector = generate_data(dimension, 42)
    result = conn.query_vectors(vectorBucketName=bucket_name, indexName='idx',
        queryVector=query_vector, topK=5, explainOnly=True)
    plan = result['queryPlan']
    log.info('hybrid scan plan:\n%s', plan)

    has_ann = 'ANNSubIndex' in plan or 'ANNIvfPartition' in plan
    has_knn = 'KNNVectorDistance' in plan or 'KNNFlat' in plan
    if stats['numUnindexedRows'] > 0:
        assert has_ann, \
            f"hybrid plan should contain ANNSubIndex for indexed fragments, got:\n{plan}"
        assert has_knn, \
            f"hybrid plan should contain KNNVectorDistance for unindexed fragments, got:\n{plan}"

    # cleanup
    _clean_s3_objects_for_vector_bucket(bucket_name)
    _ = _delete_vector_bucket(conn, bucket_name)


@pytest.mark.explain_plan_test
def test_explain_plan_ivf_nprobes():
    """After building an IVF index, the plan should show nprobes parameter
    in the ANNIvfPartition node when a vector index is used."""
    conn = connection()
    bucket_name = gen_bucket_name()
    dimension = 32
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    result = conn.create_index(vectorBucketName=bucket_name, indexName='idx',
        dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    batch_size = 100
    total_vectors = 500
    for batch_start in range(0, total_vectors, batch_size):
        batch_end = min(batch_start + batch_size, total_vectors)
        vectors = generate_vectors(batch_end - batch_start, dimension)
        for i, v in enumerate(vectors):
            v['key'] = f'vec-{batch_start + i}'
        result = conn.put_vectors(vectorBucketName=bucket_name, indexName='idx', vectors=vectors)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    wait_for_index_rebuild(conn, bucket_name, 'idx')

    query_vector = generate_data(dimension, 42)
    result = conn.query_vectors(vectorBucketName=bucket_name, indexName='idx',
        queryVector=query_vector, topK=5, explainOnly=True)
    plan = result['queryPlan']
    log.info('IVF plan:\n%s', plan)

    if 'ANNIvfPartition' in plan:
        assert 'nprobes=' in plan or 'nprobe=' in plan, \
            f"ANNIvfPartition node should show nprobes parameter, got:\n{plan}"

    # cleanup
    _clean_s3_objects_for_vector_bucket(bucket_name)
    _ = _delete_vector_bucket(conn, bucket_name)


def test_lock_timestamp_refresh_during_rebuild():
    """Prove the main loop refreshes the distributed lock *while* an index
    rebuild is in flight. This is the critical coordination point between two
    sub-systems running on different threads:
      - the index build  — worker thread, blocked in the synchronous,
        non-cancellable LanceDB FFI, so its duration grows with the amount of
        data it processes (rows x dimension); and
      - the distributed-lock refresh — dedicated main-loop thread, ticking every
        1s, that re-stamps the lock once TTL/3 has elapsed since the last refresh.
    If the refresh is ever starved by a build, the lock goes stale, another
    instance steals it, and the same index is rebuilt twice.

    Because a build only becomes refresh-eligible after it has run for >= TTL/3
    (last_refresh is seeded at build start), a *single* rebuild must outlast the
    refresh interval to emit a lock_refresh event. The time one rebuild takes is
    hardware-dependent, and with the tiered router most rebuilds are incremental
    and short, so instead of hard-coding the amount of data we ESCALATE the
    dimension in rounds. The number of vectors is fixed (keeping the time spent
    on putting vectors bounded), and each round uses a new index with a larger
    dimension. The background worker is paused while a round's vectors are put,
    so that a single rebuild indexes all of them, rather than many small
    incremental ones that are too short for a refresh. We stop at the first
    observed refresh, or fail after the largest dimension, reporting the
    longest rebuild seen.

    Observes refreshes through the ceph admin REST API rebuild event log.
    """
    # allow the test user to query the admin rebuild-status endpoint
    _grant_admin_caps()

    conn = connection()
    bucket_name = gen_bucket_name()

    # short lock TTL => refresh interval (TTL/3) = 2s; with the 1s main-loop tick
    # a rebuild lasting ~3s or more reliably spans at least one refresh. low
    # cooldown so the background picks up each round's inserts promptly.
    set_rgw_config_option('rgw_s3vector_index_lock_ttl_seconds', 6)
    set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', 1)

    # escalation parameters. the dimension is fixed when an index is created, so
    # every round creates a new index. the put requests are limited in size by
    # the number of floats in the batch, so the batch shrinks with the dimension
    # (a 500-vector body of 128 floats trips RGW's large-body path and returns 405).
    num_vectors = 20000
    dimensions = [256, 512, 1024, 2048]
    max_floats_per_batch = 32768

    before_time = int(time.time())

    def _status():
        return get_rebuild_admin_status(since=before_time, bucket=bucket_name)

    def _lock_events(index_name, status):
        """current (refresh, lost, fail) lock events for this bucket/index.

        NOTE: the admin API reads the rebuild event ring buffer of the *single*
        RGW instance it is queried against. This test implicitly assumes that
        instance is the one performing the rebuild — true for single-RGW vstart.
        In a multi-RGW deployment a refresh performed by a different instance
        would not appear here, so this assertion would need to query (or
        aggregate across) the instance that actually holds the lock.
        """
        evs = status['rebuild_events']
        refresh = [e for e in evs if e['type'] == 'lock_refresh'
                   and e['bucket'] == bucket_name and e['index'] == index_name]
        lost = [e for e in evs if e['type'] == 'lock_lost']
        fail = [e for e in evs if e['type'] == 'lock_refresh_fail']
        return refresh, lost, fail

    def _longest_rebuild_ms(index_name, status):
        return max([e.get('duration_ms', 0) for e in status['rebuild_events']
                    if e['type'] == 'finish' and e['bucket'] == bucket_name
                    and e['index'] == index_name], default=0)

    try:
        _ensure_s3_bucket_for_vector_bucket(bucket_name)
        result = conn.create_vector_bucket(vectorBucketName=bucket_name)
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200

        refresh_events, lost_events, fail_events = [], [], []
        index_name = None
        dimension = 0
        longest_ms = {}
        for dimension in dimensions:
            index_name = f'lock-refresh-test-{dimension}'
            result = conn.create_index(
                vectorBucketName=bucket_name, indexName=index_name,
                dataType='float32', dimension=dimension,
                distanceMetric='euclidean')
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200

            # pause the background worker (see test_background_index_rebuild),
            # so that the vectors are indexed by one rebuild after they are all in
            set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
            wait_for_max_concurrent_rebuilds(0)
            batch_size = min(100, max_floats_per_batch // dimension)
            for batch_start in range(0, num_vectors, batch_size):
                batch_end = min(batch_start + batch_size, num_vectors)
                vectors = generate_vectors(batch_end - batch_start, dimension)
                for i, v in enumerate(vectors):
                    v['key'] = f'vec-{batch_start + i}'
                result = conn.put_vectors(
                    vectorBucketName=bucket_name, indexName=index_name,
                    vectors=vectors)
                assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
            wait_for_max_concurrent_rebuilds(4)
            log.info("inserted %d vectors of dimension %d; watching the rebuilds",
                     num_vectors, dimension)

            # wait out this round's rebuilds: succeed the instant a refresh (or a
            # lost/fail — also meaningful) shows up; otherwise wait until the
            # rebuilds settle (the index is built, almost all of it is indexed
            # and no rebuild is running), then escalate the dimension.
            deadline = time.time() + 180
            idle_polls = 0
            while time.time() < deadline:
                status = _status()
                refresh_events, lost_events, fail_events = _lock_events(index_name, status)
                if refresh_events or lost_events or fail_events:
                    break
                stats = get_index_stats(conn, bucket_name, index_name)
                tot = stats['numIndexedRows'] + stats['numUnindexedRows']
                settled = (stats['numIndexSegments'] > 0 and tot > 0
                           and stats['numUnindexedRows'] / tot < 0.10
                           and not status.get('active_builds'))
                idle_polls = idle_polls + 1 if settled else 0
                if idle_polls >= 3:
                    break  # rebuilds are done this round, no refresh yet -> escalate
                time.sleep(0.5)
            longest_ms[dimension] = _longest_rebuild_ms(index_name, _status())
            log.info("dimension %d: longest rebuild %d ms", dimension,
                     longest_ms[dimension])

            if refresh_events or lost_events or fail_events:
                break

        log.info('lock events with dimension %d: %d refresh, %d lost, %d fail',
                 dimension, len(refresh_events), len(lost_events), len(fail_events))

        # the behaviour under test: a refresh fired *during* an active rebuild.
        assert len(refresh_events) >= 1, (
            f'no lock_refresh observed for {bucket_name} even after growing the '
            f'dimension to {dimension} with {num_vectors} vectors (longest '
            f'rebuild per dimension in ms: {longest_ms}). Either no single '
            f'rebuild outlasted the refresh interval (add larger dimensions for '
            f'faster hardware) or the main-loop refresh is not running during '
            f'builds (regression).')

        # and the lock must have stayed healthy throughout
        assert len(lost_events) == 0, (
            f'lock was lost during rebuild: {lost_events}')
        assert len(fail_events) == 0, (
            f'lock refresh failed during rebuild: {fail_events}')

        # verify the refresh events are for the correct bucket/index
        for event in refresh_events:
            assert event['bucket'] == bucket_name
            assert event['index'] == index_name

        log.info('PASS: lock refreshed %d time(s) during an active rebuild '
                 '(dimension %d)', len(refresh_events), dimension)

    finally:
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)  # never leave it paused
        _clean_s3_objects_for_vector_bucket(bucket_name)
        _ = _delete_vector_bucket(conn, bucket_name)
        set_rgw_config_option('rgw_s3vector_index_lock_ttl_seconds', 120)  # restore default
        set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', 5)


def test_sustained_writes_below_threshold_bounded_spawns():
    """Continuous put_vectors calls while staying below the rebuild threshold
    must not cause a coroutine spawn on every call. The last_rebuild_epoch is
    updated on RESULT_SKIPPED, so the cooldown gate fires and the table is not
    re-selected on every scan tick.

    Setup:
    - min_rows = 256 (default)
    - cooldown = 5s
    - insert 20 vectors per batch (20 batches × 1s apart = ~20s), always staying
      below the 256-row threshold
    - each batch triggers a notify_index_mutation → name enters pending_mutations

    Expected: at most ~5 spawn events (1 per cooldown window over 20s) regardless
    of how many put_vectors calls were made. Without the fix, up to 20 spawns would
    be observed (1 per put_vectors call collapsing to 1 per scan tick ≈ 1/s).
    """
    dimension = 16
    conn = connection()
    bucket_name = gen_bucket_name()
    index_name = 'bounded-spawn-test'

    _grant_admin_caps()
    _ensure_s3_bucket_for_vector_bucket(bucket_name)

    result = conn.create_vector_bucket(vectorBucketName=bucket_name)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    result = conn.create_index(
        vectorBucketName=bucket_name, indexName=index_name,
        dataType='float32', dimension=dimension, distanceMetric='euclidean')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200

    # set a known cooldown so the assertion bound is deterministic
    set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', 5)
    # ensure rebuilds are enabled
    set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)

    try:
        before_time = int(time.time())

        # 20 put_vectors calls, 1s apart, 20 vectors each → 400 total rows at end
        # but each call stays below 256 until ~batch 13, so early batches are
        # always below threshold.  We care about the spawn count during the
        # below-threshold phase; once above threshold a real rebuild fires.
        num_batches = 20
        batch_size = 20
        for i in range(num_batches):
            vectors = generate_vectors(batch_size, dimension)
            for j, v in enumerate(vectors):
                v['key'] = f'b{i}-v{j}'
            result = conn.put_vectors(
                vectorBucketName=bucket_name, indexName=index_name, vectors=vectors)
            assert result['ResponseMetadata']['HTTPStatusCode'] == 200
            time.sleep(1)

        # allow one more cooldown window for any trailing spawn to finish
        time.sleep(6)

        status = get_rebuild_admin_status(since=before_time, bucket=bucket_name)
        events = status['rebuild_events']

        spawn_events = [e for e in events
                        if e['type'] == 'spawn' and e.get('bucket') == bucket_name]
        finish_events = [e for e in events
                         if e['type'] == 'finish' and e.get('bucket') == bucket_name]
        skipped_finish = [e for e in finish_events
                          if e.get('result') == 'skipped']

        log.info('bounded-spawn test: %d spawns, %d finishes (%d skipped)',
                 len(spawn_events), len(finish_events), len(skipped_finish))
        def event_offset(e):
            ts = e.get('timestamp', '')
            try:
                return int(datetime.fromisoformat(ts.rstrip('Z')).replace(
                    tzinfo=timezone.utc).timestamp()) - before_time
            except Exception:
                return 0
        for e in spawn_events:
            log.info('  spawn  at t+%ds: %s.%s active=%d',
                     event_offset(e),
                     e.get('bucket', ''), e.get('index', ''),
                     e.get('active_rebuilds', 0))
        for e in finish_events:
            log.info('  finish at t+%ds: %s.%s result=%s duration_ms=%d',
                     event_offset(e),
                     e.get('bucket', ''), e.get('index', ''),
                     e.get('result', ''), e.get('duration_ms', 0))

        # 20s test window / 5s cooldown = at most 4 cooldown windows → ≤5 spawns
        # (one extra allowed for the boundary: first evaluation fires immediately,
        # then at most one per 5s cooldown window)
        max_expected_spawns = 6
        assert len(spawn_events) <= max_expected_spawns, (
            f'too many spawns ({len(spawn_events)}) for below-threshold table — '
            f'expected ≤{max_expected_spawns} (one per cooldown window). '
            f'This indicates the cooldown is not being applied on RESULT_SKIPPED. '
            f'Events: {spawn_events}')

        log.info('PASS: %d spawns in 20s with 5s cooldown (limit %d)',
                 len(spawn_events), max_expected_spawns)

    finally:
        _clean_s3_objects_for_vector_bucket(bucket_name)
        _delete_vector_bucket(conn, bucket_name)
        set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', 5)
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)


# ============================================================================
# 4-tier routing tests (Phase 2 calibrated thresholds)
# ============================================================================

def _wait_for_new_finish_event(bucket_name, start_time, timeout=90):
    """Poll the admin event log until a FINISH event with timestamp > start_time
    appears for the given bucket. Returns the event dict."""
    import time as _time
    threshold_str = _time.strftime('%Y-%m-%dT%H:%M:%S', _time.gmtime(start_time))
    deadline = _time.time() + timeout
    while _time.time() < deadline:
        events = get_rebuild_admin_status(bucket=bucket_name).get('rebuild_events', [])
        for e in events:
            if e.get('type') == 'finish' and e.get('timestamp', '') > threshold_str:
                return e
        _time.sleep(2)
    raise AssertionError(
        f'no FINISH event for {bucket_name} within {timeout}s '
        f'(start_time={start_time})')


def test_background_new_config_options():
    """Smoke-test that all five new 4-tier routing config options are accepted
    by the daemon and read back correctly via the admin API."""
    _grant_admin_caps()
    options = [
        ('rgw_s3vector_index_max_unindexed_abs',    '5000'),
        ('rgw_s3vector_index_max_ghost_abs',         '5000'),
        ('rgw_s3vector_index_segment_threshold',     '8'),
        ('rgw_s3vector_index_drift_retrain_ratio',   '0.25'),
        ('rgw_s3vector_index_drift_rebuild_ratio',   '0.75'),
        # changed default
        ('rgw_s3vector_index_delete_rebuild_ratio',  '0.05'),
        # small-fragment compaction trigger (replaced max_fragment_abs) and memory guard
        ('rgw_s3vector_index_max_small_fragments',   '100'),
        ('rgw_s3vector_index_memory_ceiling_mb',     '0'),
    ]
    for opt, expected_val in options:
        set_rgw_config_option(opt, expected_val)
    # read them back via the ceph config API
    for opt, expected_val in options:
        raw, ret = ceph_admin(['config', 'get', rgw_client_name(), opt])
        raw = raw.strip().split('\n')[-1].strip()
        assert ret == 0, f'ceph config get {opt} failed: {raw}'
        try:
            assert float(raw) == float(expected_val), f'{opt}: expected {expected_val!r}, got {raw!r}'
        except ValueError:
            assert raw == expected_val, f'{opt}: expected {expected_val!r}, got {raw!r}'
    log.info('PASS: all 8 new/changed config options accepted by daemon')


def test_background_insert_append_tier():
    """Verify that after the first full rebuild (INSERT_REBUILD), subsequent
    small inserts trigger INSERT_APPEND (optimize_indices APPEND) rather than
    another full rebuild — observable as numIndexSegments increasing to 2.

    Strategy:
      1. Insert enough vectors for the initial full rebuild. Wait for it
         (numIndexSegments == 1).
      2. Pause the worker. Insert a small batch that is below the ratio
         threshold but above max_unindexed_abs (5000 rows).
      3. Resume. Expect a FINISH event and numIndexSegments == 2 (APPEND added
         a delta segment; a full REBUILD would reset to 1).
    """
    _grant_admin_caps()
    dimension = 32
    conn = connection()
    bucket_name = gen_bucket_name()
    index_name = 'append-tier-index'
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    conn.create_vector_bucket(vectorBucketName=bucket_name)
    conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                      dataType='float32', dimension=dimension, distanceMetric='euclidean')

    # Use a large-enough base so that the small second batch is below ratio
    # but above absolute threshold.  Base = 100K is ideal but slow on CI;
    # use 10K base + set max_unindexed_abs = 500 to make a 600-row batch trigger.
    set_rgw_config_option('rgw_s3vector_index_max_unindexed_abs', '500')
    set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '1')

    try:
        # Phase 1: initial full rebuild (INSERT_REBUILD → numIndexSegments = 1)
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)

        base_vectors = generate_vectors(600, dimension)
        # API limit is 500 vectors per call; split into two batches
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                         vectors=base_vectors[:300])
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                         vectors=base_vectors[300:])

        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)
        stats = wait_for_index_rebuild(conn, bucket_name, index_name, timeout=90)
        assert stats['numIndexSegments'] == 1, \
            f'expected 1 segment after first build, got {stats["numIndexSegments"]}'
        log.info('phase 1 done: %s', stats)

        # Phase 2: small batch (600 rows = 50% of base, so ratio=0.50 ≥ 0.10,
        # but wait — we need ratio *below* threshold yet *above* abs threshold.
        # Let's set insert_rebuild_ratio=1.0 so only abs fires, not ratio.
        set_rgw_config_option('rgw_s3vector_index_drift_retrain_ratio', '0.0')
        set_rgw_config_option('rgw_s3vector_index_drift_rebuild_ratio', '0.0')
        set_rgw_config_option('rgw_s3vector_index_insert_rebuild_ratio', '1.0')
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)

        small_batch = generate_vectors(600, dimension)
        for i, v in enumerate(small_batch):
            v['key'] = f'small-{i}'
        # API limit is 500 vectors per call; split into two batches
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                         vectors=small_batch[:300])
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                         vectors=small_batch[300:])

        # confirm: worker paused, 600 unindexed, still 1 segment
        pre = get_index_stats(conn, bucket_name, index_name)
        assert pre['numUnindexedRows'] == 600
        assert pre['numIndexSegments'] == 1

        t0 = time.time()
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)

        # wait for FINISH event, then check segments
        _wait_for_new_finish_event(bucket_name, t0, timeout=60)
        import time as _time
        _time.sleep(2)  # let stats settle
        post = get_index_stats(conn, bucket_name, index_name)
        log.info('post-APPEND stats: %s', post)
        assert post['numIndexSegments'] == 2, (
            f'expected numIndexSegments=2 after APPEND tier, got {post["numIndexSegments"]}. '
            f'A full REBUILD would give 1; APPEND gives 2.')
        assert post['numUnindexedRows'] == 0

    finally:
        set_rgw_config_option('rgw_s3vector_index_max_unindexed_abs', '5000')
        set_rgw_config_option('rgw_s3vector_index_insert_rebuild_ratio', '0.10')
        set_rgw_config_option('rgw_s3vector_index_drift_retrain_ratio', '0.25')
        set_rgw_config_option('rgw_s3vector_index_drift_rebuild_ratio', '0.75')
        set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '5')
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        _clean_s3_objects_for_vector_bucket(bucket_name)
        _delete_vector_bucket(conn, bucket_name)


def test_background_delete_compact_tier():
    """Verify that deletes crossing the 5% ghost threshold trigger the DELETE_COMPACT
    tier (not a full REBUILD): a FINISH event appears but numIndexSegments is unchanged
    and numUnindexedRows stays 0.

    The old default was 20% (required 110/500 = 22% deletions); the new default is 5%
    (requires only 26/500 = 5.2% deletions). We use 30 deletes (6%) to stay clearly
    above 5% while remaining well below 20%, proving the threshold changed.
    """
    _grant_admin_caps()
    dimension = 32
    total_vectors = 500
    num_to_delete = 30   # 30/500 = 6% > 5% new threshold, < 20% old threshold
    conn = connection()
    bucket_name = gen_bucket_name()
    index_name = 'delete-compact-index'
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    conn.create_vector_bucket(vectorBucketName=bucket_name)
    conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                      dataType='float32', dimension=dimension, distanceMetric='cosine')

    set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '1')
    set_rgw_config_option('rgw_s3vector_index_delete_rebuild_ratio', '0.05')

    try:
        # Phase 1: initial build
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)
        vectors = generate_vectors(total_vectors, dimension)
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                         vectors=vectors)
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)
        wait_for_index_rebuild(conn, bucket_name, index_name, timeout=90)
        stats_after_build = get_index_stats(conn, bucket_name, index_name)
        segments_after_build = stats_after_build['numIndexSegments']
        assert segments_after_build == 1
        log.info('phase 1 done: %s', stats_after_build)

        # Phase 2: delete 30 vectors (6% > 5% threshold)
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)

        keys_to_delete = [f'vec-{i}' for i in range(num_to_delete)]
        conn.delete_vectors(vectorBucketName=bucket_name, indexName=index_name,
                            keys=keys_to_delete)

        # sanity: unindexed still 0 (delete doesn't add unindexed rows)
        pre = get_index_stats(conn, bucket_name, index_name)
        assert pre['numUnindexedRows'] == 0
        assert pre['numIndexSegments'] == segments_after_build

        t0 = time.time()
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)

        # a FINISH event must appear — COMPACT ran
        event = _wait_for_new_finish_event(bucket_name, t0, timeout=90)
        log.info('delete-compact FINISH event: %s', event)

        post = get_index_stats(conn, bucket_name, index_name)
        log.info('post-COMPACT stats: %s', post)
        # numUnindexedRows stays 0 — no insert trigger, no REBUILD
        assert post['numUnindexedRows'] == 0, \
            'numUnindexedRows must stay 0 after DELETE_COMPACT (no rows were added)'
        # numIndexSegments stays same — COMPACT does not change segment count
        assert post['numIndexSegments'] == segments_after_build, (
            f'numIndexSegments changed from {segments_after_build} to '
            f'{post["numIndexSegments"]} — expected no change after COMPACT '
            f'(a full REBUILD would also give 1 but would re-index all rows)')

        # deleted vectors must not be returned by GET
        result = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                  keys=keys_to_delete[:5])
        assert result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert len(result['vectors']) == 0, \
            f'deleted vectors returned after COMPACT: {result["vectors"]}'

    finally:
        set_rgw_config_option('rgw_s3vector_index_delete_rebuild_ratio', '0.05')
        set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '5')
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        _clean_s3_objects_for_vector_bucket(bucket_name)
        _delete_vector_bucket(conn, bucket_name)


def test_background_delete_compact_materializes_deletions():
    """DELETE-tier COMPACT must materialize ALL deletions (threshold=0), not just the
    fragments past Lance's default 10% threshold, so the ghost (tombstoned) rows that
    triggered the tier are physically purged. Verified through the admin API only (no RGW
    log scraping, so it is environment-independent): the DELETE_COMPACT tier fires, the
    deleted vectors are gone, and because the ghosts were materialized away the delete
    trigger does not re-fire (no second DELETE_COMPACT event). See follow-ups
    section 6 / tier::compact_materializes_deletions()."""
    _grant_admin_caps()
    dimension = 32
    total_vectors = 600
    conn = connection()
    bucket_name = gen_bucket_name()
    index_name = 'delete-materialize-index'
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    conn.create_vector_bucket(vectorBucketName=bucket_name)
    conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                      dataType='float32', dimension=dimension, distanceMetric='euclidean')

    set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '1')
    set_rgw_config_option('rgw_s3vector_index_delete_rebuild_ratio', '0.05')

    try:
        # Phase 1: initial index build (pause the background during the put, then release).
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)
        vectors = generate_vectors(total_vectors, dimension)
        # PutVectors caps at 500 vectors/call; batch (also spreads rows across fragments).
        for i in range(0, total_vectors, 250):
            conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                             vectors=vectors[i:i + 250])
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)
        wait_for_index_rebuild(conn, bucket_name, index_name, timeout=90)
        stats0 = get_index_stats(conn, bucket_name, index_name)
        segments0 = stats0['numIndexSegments']
        assert segments0 == 1

        # Phase 2: delete a spread-out 40% (every i%5<2) — well above the 5% ghost threshold.
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)
        del_keys = [f'vec-{i}' for i in range(total_vectors) if i % 5 < 2]
        for i in range(0, len(del_keys), 500):
            conn.delete_vectors(vectorBucketName=bucket_name, indexName=index_name,
                                keys=del_keys[i:i + 500])

        t0 = time.time()
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)

        # The delete-driven COMPACT (the materialize path) must run.
        event = _wait_for_new_finish_event(bucket_name, t0, timeout=90)
        assert event.get('tier') == 'DELETE_COMPACT', \
            f'expected DELETE_COMPACT tier, got {event.get("tier")!r} (event={event})'
        t1 = time.time()

        # Correctness: deleted vectors are gone; no rows were added (COMPACT, not REBUILD).
        got = conn.get_vectors(vectorBucketName=bucket_name, indexName=index_name,
                               keys=del_keys[:10])
        assert got['ResponseMetadata']['HTTPStatusCode'] == 200
        assert len(got['vectors']) == 0, f'deleted vectors still present: {got["vectors"]}'
        post = get_index_stats(conn, bucket_name, index_name)
        assert post['numUnindexedRows'] == 0
        assert post['numIndexSegments'] == segments0

        # Materialization end-state: the ghosts were physically purged, so the delete trigger
        # no longer fires — no further DELETE_COMPACT event. (If the deletions had been left as
        # tombstones the ghost ratio would stay above threshold and the tier would re-fire.)
        # Other tiers (e.g. KEY_REFRESH) after the compact are allowed.
        threshold_str = time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(t1))
        deadline = time.time() + 25
        while time.time() < deadline:
            events = get_rebuild_admin_status(bucket=bucket_name).get('rebuild_events', [])
            repeats = [e for e in events
                       if e.get('type') == 'finish' and e.get('tier') == 'DELETE_COMPACT'
                       and e.get('timestamp', '') > threshold_str]
            assert not repeats, \
                f'DELETE_COMPACT re-fired after ghosts should be cleared: {repeats}'
            time.sleep(3)
    finally:
        set_rgw_config_option('rgw_s3vector_index_delete_rebuild_ratio', '0.05')
        set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '5')
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        _clean_s3_objects_for_vector_bucket(bucket_name)
        _delete_vector_bucket(conn, bucket_name)


def test_background_segment_merge_tier():
    """Verify that accumulating 8+ delta segments triggers the SEGMENT_MERGE tier,
    collapsing them back to 1.

    Strategy: use a low insert_rebuild_ratio=1.0 so only the ABS trigger fires
    (max_unindexed_abs=200). Insert batches of 250 rows repeatedly; each batch
    triggers APPEND (adds 1 segment). After 8 APPENDs numIndexSegments==8;
    the next cycle must run SEGMENT_MERGE (numIndexSegments→1).
    """
    _grant_admin_caps()
    dimension = 16   # small dimension for speed
    conn = connection()
    bucket_name = gen_bucket_name()
    index_name = 'merge-tier-index'
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    conn.create_vector_bucket(vectorBucketName=bucket_name)
    conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                      dataType='float32', dimension=dimension, distanceMetric='euclidean')

    # Set abs threshold low enough that 250 rows trigger it
    set_rgw_config_option('rgw_s3vector_index_max_unindexed_abs', '200')
    # Ratio at schema max (1.0) so only abs fires (ratio never hits 100%% unindexed on incremental batches)
    set_rgw_config_option('rgw_s3vector_index_insert_rebuild_ratio', '1.0')
    # Set segment threshold to 4 to keep the test fast
    set_rgw_config_option('rgw_s3vector_index_segment_threshold', '4')
    set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '1')

    try:
        # Phase 1: initial full rebuild (needs enough rows for index creation)
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)
        base = generate_vectors(600, dimension)
        # API limit is 500 vectors per call; split into two batches
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=base[:300])
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=base[300:])
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)
        wait_for_index_rebuild(conn, bucket_name, index_name, timeout=90)
        s = get_index_stats(conn, bucket_name, index_name)
        assert s['numIndexSegments'] == 1, f'expected 1 segment after build, got {s}'
        log.info('initial build done: %s', s)

        # Phase 2: accumulate 4 APPEND segments (each batch = 250 rows > abs=200)
        for batch_idx in range(4):
            set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
            wait_for_max_concurrent_rebuilds(0)
            batch = generate_vectors(250, dimension)
            for i, v in enumerate(batch):
                v['key'] = f'batch{batch_idx}-{i}'
            conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                             vectors=batch)
            t0 = time.time()
            set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
            wait_for_max_concurrent_rebuilds(4)
            # Wait for FINISH — could be APPEND or MERGE (once threshold hit)
            _wait_for_new_finish_event(bucket_name, t0, timeout=60)
            import time as _time
            _time.sleep(1)
            s = get_index_stats(conn, bucket_name, index_name)
            log.info('after batch %d: %s', batch_idx, s)

        # After 4 batches the MERGE must have fired at some point
        # (threshold=4 → fires when numIndexSegments reaches 4)
        final_stats = get_index_stats(conn, bucket_name, index_name)
        log.info('final stats: %s', final_stats)
        assert final_stats['numIndexSegments'] == 1, (
            f'expected 1 segment after SEGMENT_MERGE, got '
            f'{final_stats["numIndexSegments"]}. MERGE consolidates all '
            f'segments to 1; if still >1 the MERGE tier did not fire.')

    finally:
        set_rgw_config_option('rgw_s3vector_index_max_unindexed_abs', '5000')
        set_rgw_config_option('rgw_s3vector_index_insert_rebuild_ratio', '0.10')
        set_rgw_config_option('rgw_s3vector_index_segment_threshold', '8')
        set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '5')
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        _clean_s3_objects_for_vector_bucket(bucket_name)
        _delete_vector_bucket(conn, bucket_name)


def test_background_abs_threshold_fires_before_ratio():
    """Verify that max_unindexed_abs fires even when the ratio is below
    insert_rebuild_ratio.

    Set ratio=0.80 (would need 80% unindexed to trigger) and abs=200.
    Insert 250 rows into a 600-row base (ratio=250/850 = 29%, below 80%).
    The abs threshold (250 > 200) should still trigger INSERT_APPEND.
    """
    _grant_admin_caps()
    dimension = 16
    conn = connection()
    bucket_name = gen_bucket_name()
    index_name = 'abs-threshold-index'
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    conn.create_vector_bucket(vectorBucketName=bucket_name)
    conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                      dataType='float32', dimension=dimension, distanceMetric='euclidean')

    set_rgw_config_option('rgw_s3vector_index_insert_rebuild_ratio', '0.80')
    set_rgw_config_option('rgw_s3vector_index_max_unindexed_abs', '200')
    set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '1')
    set_rgw_config_option('rgw_s3vector_index_drift_retrain_ratio', '0.0')
    set_rgw_config_option('rgw_s3vector_index_drift_rebuild_ratio', '0.0')

    try:
        # Initial build
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)
        base = generate_vectors(600, dimension)
        # API limit is 500 vectors per call; split into two batches
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=base[:300])
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name, vectors=base[300:])
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)
        wait_for_index_rebuild(conn, bucket_name, index_name, timeout=90)
        s = get_index_stats(conn, bucket_name, index_name)
        assert s['numIndexSegments'] == 1
        log.info('base build done: %s', s)

        # Insert 250 rows: ratio=250/850≈29% < 80%, but abs=250 > 200 → should trigger
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)
        batch = generate_vectors(250, dimension)
        for i, v in enumerate(batch):
            v['key'] = f'abs-{i}'
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                         vectors=batch)
        pre = get_index_stats(conn, bucket_name, index_name)
        assert pre['numUnindexedRows'] == 250
        assert pre['numIndexSegments'] == 1

        t0 = time.time()
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)

        _wait_for_new_finish_event(bucket_name, t0, timeout=60)
        import time as _time
        _time.sleep(2)
        post = get_index_stats(conn, bucket_name, index_name)
        log.info('post-abs-trigger stats: %s', post)
        assert post['numUnindexedRows'] == 0, \
            'ABS threshold should have triggered APPEND, leaving 0 unindexed rows'
        assert post['numIndexSegments'] == 2, (
            f'expected 2 segments (INSERT_APPEND), got {post["numIndexSegments"]}. '
            f'If 1: a full REBUILD ran (wrong tier). If still 0: nothing ran.')

    finally:
        set_rgw_config_option('rgw_s3vector_index_insert_rebuild_ratio', '0.10')
        set_rgw_config_option('rgw_s3vector_index_max_unindexed_abs', '5000')
        set_rgw_config_option('rgw_s3vector_index_drift_retrain_ratio', '0.25')
        set_rgw_config_option('rgw_s3vector_index_drift_rebuild_ratio', '0.75')
        set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '5')
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        _clean_s3_objects_for_vector_bucket(bucket_name)
        _delete_vector_bucket(conn, bucket_name)


# ============================================================================
# Memory-ceiling fall-through and small-fragment compaction tests
# (unit-level coverage of the same logic: src/test/rgw/test_rgw_s3vector_tier.cc)
# ============================================================================

def _put_in_batches(conn, bucket_name, index_name, vectors, key_prefix, batch=250):
    """put_vectors in chunks (API limit 500/call) with unique keys per prefix."""
    for i, v in enumerate(vectors):
        v['key'] = f'{key_prefix}-{i}'
    for start in range(0, len(vectors), batch):
        conn.put_vectors(vectorBucketName=bucket_name, indexName=index_name,
                         vectors=vectors[start:start + batch])


def _memory_ceiling_events(bucket_name):
    events = get_rebuild_admin_status(bucket=bucket_name).get('rebuild_events', [])
    return [e for e in events if e.get('type') == 'memory_ceiling_reached']


def _wait_for_memory_ceiling_event(bucket_name, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        events = _memory_ceiling_events(bucket_name)
        if events:
            return events
        time.sleep(2)
    raise AssertionError(f'no memory_ceiling_reached event for {bucket_name} in {timeout}s')


def _reset_memory_tier_options():
    set_rgw_config_option('rgw_s3vector_index_memory_ceiling_mb', '0')
    set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '5')
    set_rgw_config_option('rgw_s3vector_index_max_small_fragments', '100')
    set_rgw_config_option('rgw_s3vector_index_max_unindexed_abs', '5000')
    set_rgw_config_option('rgw_s3vector_index_insert_rebuild_ratio', '0.10')
    set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)


def test_background_memory_ceiling_blocks_first_build():
    """A table that has no index yet and whose first (full) build would exceed the
    memory ceiling must NOT be built: the operator gets a memory_ceiling_reached
    event and the index stays absent. Raising the ceiling lets the build proceed.

    Estimate = 1.5 x rows x dim x 4 bytes. 600 x 1024-dim ~= 3 MB > ceiling of 1 MB.
    """
    _grant_admin_caps()
    dimension = 1024
    conn = connection()
    bucket_name = gen_bucket_name()
    index_name = 'memceil-first-build'
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    conn.create_vector_bucket(vectorBucketName=bucket_name)
    conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                      dataType='float32', dimension=dimension, distanceMetric='euclidean')
    try:
        set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '1')
        set_rgw_config_option('rgw_s3vector_index_memory_ceiling_mb', '1')
        _put_in_batches(conn, bucket_name, index_name,
                        generate_vectors(600, dimension), 'base')

        events = _wait_for_memory_ceiling_event(bucket_name)
        log.info('memory ceiling events: %s', events)
        stats = get_index_stats(conn, bucket_name, index_name)
        assert stats['numIndexSegments'] == 0, \
            f'first build must be blocked by the memory ceiling, got {stats}'

        # raise the ceiling (0 = disabled) and re-queue the table with a new mutation
        set_rgw_config_option('rgw_s3vector_index_memory_ceiling_mb', '0')
        _put_in_batches(conn, bucket_name, index_name,
                        generate_vectors(10, dimension), 'requeue')
        stats = wait_for_index_rebuild(conn, bucket_name, index_name, timeout=90)
        assert stats['numIndexSegments'] == 1, stats
    finally:
        _reset_memory_tier_options()
        _clean_s3_objects_for_vector_bucket(bucket_name)
        _delete_vector_bucket(conn, bucket_name)


def test_background_memory_ceiling_falls_through_to_append():
    """When RETRAIN/REBUILD is due (drift) but vetoed by the memory ceiling, the table
    must keep being maintained by the cheap tiers (here INSERT_APPEND) instead of being
    skipped and starved. Raising the ceiling re-enables the heavy tier.

    1. Build the base index (ceiling disabled)           -> 1 segment, baseline=600 rows
    2. Ceiling=1MB, add 300 rows (drift 0.5 >= retrain 0.25, insert due)
       -> RETRAIN blocked, falls through to APPEND       -> 2 segments, 0 unindexed,
          memory_ceiling_reached event emitted
    3. Ceiling=0, add 400 rows (drift vs rebuild baseline 1.17 >= 0.75)
       -> DRIFT_REBUILD runs                             -> 1 segment
    """
    _grant_admin_caps()
    dimension = 1024
    conn = connection()
    bucket_name = gen_bucket_name()
    index_name = 'memceil-fallthrough'
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    conn.create_vector_bucket(vectorBucketName=bucket_name)
    conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                      dataType='float32', dimension=dimension, distanceMetric='euclidean')
    try:
        set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '1')

        # Phase 1: base index, guard disabled
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)
        _put_in_batches(conn, bucket_name, index_name,
                        generate_vectors(600, dimension), 'base')
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)
        stats = wait_for_index_rebuild(conn, bucket_name, index_name, timeout=120)
        assert stats['numIndexSegments'] == 1, stats

        # Phase 2: heavy tier blocked -> APPEND fall-through
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)
        set_rgw_config_option('rgw_s3vector_index_memory_ceiling_mb', '1')
        _put_in_batches(conn, bucket_name, index_name,
                        generate_vectors(300, dimension), 'grow1')
        t0 = time.time()
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)
        _wait_for_new_finish_event(bucket_name, t0, timeout=90)
        time.sleep(2)
        post = get_index_stats(conn, bucket_name, index_name)
        log.info('after blocked drift: %s', post)
        assert post['numUnindexedRows'] == 0, (
            f'table was starved: unindexed rows remain although APPEND is allowed: {post}')
        assert post['numIndexSegments'] == 2, (
            f'expected APPEND fall-through (2 segments); 1 would mean RETRAIN/REBUILD '
            f'ran despite the ceiling; got {post}')
        assert _memory_ceiling_events(bucket_name), \
            'operator alert (memory_ceiling_reached event) missing'

        # Phase 3: ceiling lifted -> the heavy tier resumes (full rebuild -> 1 segment)
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)
        set_rgw_config_option('rgw_s3vector_index_memory_ceiling_mb', '0')
        _put_in_batches(conn, bucket_name, index_name,
                        generate_vectors(400, dimension), 'grow2')
        t0 = time.time()
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)
        _wait_for_new_finish_event(bucket_name, t0, timeout=120)
        time.sleep(2)
        post = get_index_stats(conn, bucket_name, index_name)
        log.info('after ceiling lifted: %s', post)
        assert post['numIndexSegments'] == 1, (
            f'expected DRIFT_REBUILD (1 segment) once the ceiling is lifted, got {post}')
        assert post['numUnindexedRows'] == 0, post
    finally:
        _reset_memory_tier_options()
        _clean_s3_objects_for_vector_bucket(bucket_name)
        _delete_vector_bucket(conn, bucket_name)


def test_background_small_fragment_compact_tier():
    """Many small per-PutVectors fragments trigger FRAGMENT_COMPACT (COMPACT + PRUNE,
    no index change) via rgw_s3vector_index_max_small_fragments; the trigger counts
    small fragments only (lancedb stats num_small_fragments).

    No other trigger can fire here (insert ratio/abs raised, no deletes, 1 segment,
    drift disabled), so a FINISH event with result 'success' can only come from the
    fragment tier, whereas with the trigger disabled the same state yields 'skipped'.
    """
    _grant_admin_caps()
    dimension = 16
    conn = connection()
    bucket_name = gen_bucket_name()
    index_name = 'small-frag-index'
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    conn.create_vector_bucket(vectorBucketName=bucket_name)
    conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                      dataType='float32', dimension=dimension, distanceMetric='euclidean')
    try:
        set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '1')
        set_rgw_config_option('rgw_s3vector_index_drift_retrain_ratio', '0.0')
        set_rgw_config_option('rgw_s3vector_index_drift_rebuild_ratio', '0.0')

        # base index
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)
        _put_in_batches(conn, bucket_name, index_name,
                        generate_vectors(600, dimension), 'base', batch=300)
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)
        stats = wait_for_index_rebuild(conn, bucket_name, index_name, timeout=90)
        assert stats['numIndexSegments'] == 1, stats

        # keep insert triggers quiet so only the fragment trigger can act
        set_rgw_config_option('rgw_s3vector_index_insert_rebuild_ratio', '1.0')
        set_rgw_config_option('rgw_s3vector_index_max_unindexed_abs', '5000')

        def add_small_fragments(prefix, count):
            set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
            wait_for_max_concurrent_rebuilds(0)
            for n in range(count):
                vecs = generate_vectors(5, dimension)
                _put_in_batches(conn, bucket_name, index_name, vecs, f'{prefix}{n}')

        # (a) trigger disabled: >= 8 small fragments exist but nothing may run
        set_rgw_config_option('rgw_s3vector_index_max_small_fragments', '0')
        add_small_fragments('a', 8)
        t0 = time.time()
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)
        ev = _wait_for_new_finish_event(bucket_name, t0, timeout=60)
        assert ev.get('result') == 'skipped', \
            f'fragment trigger disabled: expected skipped, got {ev}'

        # (b) trigger enabled (5 <= small fragments): FRAGMENT_COMPACT runs
        set_rgw_config_option('rgw_s3vector_index_max_small_fragments', '5')
        add_small_fragments('b', 1)  # requeue the table
        t0 = time.time()
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)
        ev = _wait_for_new_finish_event(bucket_name, t0, timeout=90)
        assert ev.get('result') == 'success', \
            f'expected FRAGMENT_COMPACT success, got {ev}'
        post = get_index_stats(conn, bucket_name, index_name)
        assert post['numIndexSegments'] == 1, f'index must be untouched: {post}'
        assert post['numUnindexedRows'] == 8 * 5 + 5, \
            f'COMPACT must not change index coverage: {post}'

        # (c) after compaction the small fragments are merged: a further mutation must
        # NOT re-fire the fragment tier (the old "total fragments >= N" trigger would).
        add_small_fragments('c', 1)
        t0 = time.time()
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)
        ev = _wait_for_new_finish_event(bucket_name, t0, timeout=60)
        assert ev.get('result') == 'skipped', (
            f'fragment tier re-fired right after compaction (small-fragment count '
            f'should have dropped): {ev}')
    finally:
        _reset_memory_tier_options()
        set_rgw_config_option('rgw_s3vector_index_drift_retrain_ratio', '0.25')
        set_rgw_config_option('rgw_s3vector_index_drift_rebuild_ratio', '0.75')
        _clean_s3_objects_for_vector_bucket(bucket_name)
        _delete_vector_bucket(conn, bucket_name)


def test_background_append_piggyback_compact():
    """INSERT_APPEND no longer compacts on every cycle: it piggy-backs COMPACT (+PRUNE)
    only when the small-fragment trigger is set, which keeps the fragment count
    bounded under steady PutVectors ingest (where FRAGMENT_COMPACT is shaded by the
    always-set insert trigger).  The FINISH event reports the executed tier:
    'INSERT_APPEND' or 'INSERT_APPEND+COMPACT'.
    """
    _grant_admin_caps()
    dimension = 16
    conn = connection()
    bucket_name = gen_bucket_name()
    index_name = 'piggyback-index'
    _ensure_s3_bucket_for_vector_bucket(bucket_name)
    conn.create_vector_bucket(vectorBucketName=bucket_name)
    conn.create_index(vectorBucketName=bucket_name, indexName=index_name,
                      dataType='float32', dimension=dimension, distanceMetric='euclidean')
    try:
        set_rgw_config_option('rgw_s3vector_index_rebuild_cooldown', '1')
        set_rgw_config_option('rgw_s3vector_index_drift_retrain_ratio', '0.0')
        set_rgw_config_option('rgw_s3vector_index_drift_rebuild_ratio', '0.0')
        set_rgw_config_option('rgw_s3vector_index_max_small_fragments', '0')

        # base index
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
        wait_for_max_concurrent_rebuilds(0)
        _put_in_batches(conn, bucket_name, index_name,
                        generate_vectors(600, dimension), 'base', batch=300)
        set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
        wait_for_max_concurrent_rebuilds(4)
        stats = wait_for_index_rebuild(conn, bucket_name, index_name, timeout=90)
        assert stats['numIndexSegments'] == 1, stats

        # any unindexed row triggers INSERT_APPEND (steady-ingest model)
        set_rgw_config_option('rgw_s3vector_index_insert_rebuild_ratio', '1.0')
        set_rgw_config_option('rgw_s3vector_index_max_unindexed_abs', '1')

        def ingest_cycle(prefix, count):
            """`count` PutVectors calls (>= 1 small fragment each), then let the
            background run exactly once and return its FINISH event."""
            set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 0)
            wait_for_max_concurrent_rebuilds(0)
            for n in range(count):
                _put_in_batches(conn, bucket_name, index_name,
                                generate_vectors(5, dimension), f'{prefix}{n}')
            t0 = time.time()
            set_rgw_config_option('rgw_s3vector_max_concurrent_rebuilds', 4)
            wait_for_max_concurrent_rebuilds(4)
            return _wait_for_new_finish_event(bucket_name, t0, timeout=90)

        # (a) trigger disabled: APPEND only, never compacts
        ev = ingest_cycle('a', 8)
        assert ev.get('result') == 'success' and ev.get('tier') == 'INSERT_APPEND', ev

        # (b) trigger enabled and exceeded: APPEND piggy-backs COMPACT
        # NB: COMPACT only merges fragments covered by the same set of index segments,
        # so a few small fragments (~#segments) remain after it; the threshold must
        # sit comfortably above that residual or compaction would re-fire every cycle.
        set_rgw_config_option('rgw_s3vector_index_max_small_fragments', '8')
        ev = ingest_cycle('b', 2)
        assert ev.get('result') == 'success' and ev.get('tier') == 'INSERT_APPEND+COMPACT', ev

        # (c) small fragments were merged: the next cycles (below the threshold)
        # append only; the count stays bounded instead of compacting every cycle
        for n in range(2):
            ev = ingest_cycle(f'c{n}', 1)
            assert ev.get('result') == 'success' and ev.get('tier') == 'INSERT_APPEND', ev

        # (d) crossing the threshold again compacts again
        ev = ingest_cycle('d', 6)
        assert ev.get('tier') == 'INSERT_APPEND+COMPACT', ev

        post = get_index_stats(conn, bucket_name, index_name)
        assert post['numIndexSegments'] >= 1, post
    finally:
        _reset_memory_tier_options()
        set_rgw_config_option('rgw_s3vector_index_drift_retrain_ratio', '0.25')
        set_rgw_config_option('rgw_s3vector_index_drift_rebuild_ratio', '0.75')
        _clean_s3_objects_for_vector_bucket(bucket_name)
        _delete_vector_bucket(conn, bucket_name)
