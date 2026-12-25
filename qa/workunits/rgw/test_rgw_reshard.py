#!/usr/bin/python3

import errno
import time
import logging as log
import json
import os
import subprocess
import tempfile
import threading
from common import exec_cmd, boto_connect, create_user, put_objects, create_unlinked_objects

"""
Rgw manual and dynamic resharding  testing against a running instance
"""
# The test cases in this file have been annotated for inventory.
# To extract the inventory (in csv format) use the command:
#
#   grep '^ *# TESTCASE' | sed 's/^ *# TESTCASE //'
#
#

""" Constants """
USER = 'tester'
DISPLAY_NAME = 'Testing'
ACCESS_KEY = 'RESHARDTESTER0KEY001'
SECRET_KEY = 'LnEsqNNqZIpkzauboDcLXLcYaWwLQ3Kop0zAnKIn'
BUCKET_NAME = 'a-bucket'
VER_BUCKET_NAME = 'myver'
INDEX_POOL = 'default.rgw.buckets.index'

class BucketStats:
    def __init__(self, bucket_name, bucket_id, num_objs=0, size_kb=0, num_shards=0):
        self.bucket_name = bucket_name
        self.bucket_id = bucket_id
        self.num_objs = num_objs
        self.size_kb = size_kb
        self.num_shards = num_shards if num_shards > 0 else 1

    def get_num_shards(self):
        self.num_shards = get_bucket_num_shards(self.bucket_name, self.bucket_id)


def get_bucket_stats(bucket_name):
    """
    function to get bucket stats
    """
    cmd = exec_cmd("radosgw-admin bucket stats --bucket {}".format(bucket_name))
    json_op = json.loads(cmd)
    #print(json.dumps(json_op, indent = 4, sort_keys=True))
    bucket_id = json_op['id']
    num_shards = json_op['num_shards']
    if len(json_op['usage']) > 0:
        num_objects = json_op['usage']['rgw.main']['num_objects']
        size_kb = json_op['usage']['rgw.main']['size_kb']
    else:
        num_objects = 0
        size_kb = 0
    log.debug(" \nBUCKET_STATS: \nbucket: {} id: {} num_objects: {} size_kb: {} num_shards: {}\n".format(bucket_name, bucket_id,
              num_objects, size_kb, num_shards))
    return BucketStats(bucket_name, bucket_id, num_objects, size_kb, num_shards)

def get_bucket_layout(bucket_name):
    res = exec_cmd("radosgw-admin bucket layout --bucket {}".format(bucket_name))
    return json.loads(res)

def get_bucket_shard0(bucket_name):
    bucket_id = get_bucket_stats(bucket_name).bucket_id
    index_gen = get_bucket_layout(bucket_name)['layout']['current_index']['gen']
    return '.dir.%s.%d.0' % (bucket_id, index_gen)

def get_bucket_num_shards(bucket_name, bucket_id):
    """
    function to get bucket num shards
    """
    metadata = 'bucket.instance:' + bucket_name + ':' + bucket_id
    cmd = exec_cmd('radosgw-admin metadata get {}'.format(metadata))
    json_op = json.loads(cmd)
    num_shards = json_op['data']['bucket_info']['num_shards']
    return num_shards

def get_bucket_reshard_status(bucket_name):
    """
    function to get bucket reshard status
    """
    cmd = exec_cmd("radosgw-admin bucket stats --bucket {}".format(bucket_name))
    json_op = json.loads(cmd)
    #print(json.dumps(json_op, indent = 4, sort_keys=True))
    reshard_status = json_op['reshard_status']
    return reshard_status

def run_bucket_reshard_cmd(bucket_name, num_shards, **kwargs):
    cmd = 'radosgw-admin bucket reshard --bucket {} --num-shards {}'.format(bucket_name, num_shards)
    cmd += ' --rgw-reshard-bucket-lock-duration 30' # reduce to minimum
    if 'error_at' in kwargs:
        cmd += ' --inject-error-at {}'.format(kwargs.pop('error_at'))
    elif 'abort_at' in kwargs:
        cmd += ' --inject-abort-at {}'.format(kwargs.pop('abort_at'))
    if 'error_code' in kwargs:
        cmd += ' --inject-error-code {}'.format(kwargs.pop('error_code'))
    return exec_cmd(cmd, **kwargs)

def test_bucket_reshard(conn, name, **fault):
    # create a bucket with non-default ACLs to verify that reshard preserves them
    bucket = conn.create_bucket(Bucket=name, ACL='authenticated-read')
    grants = bucket.Acl().grants

    objs = []
    try:
        # create objs
        for i in range(0, 20):
            objs += [bucket.put_object(Key='key' + str(i), Body=b"some_data")]

        old_shard_count = get_bucket_stats(name).num_shards
        num_shards_expected = old_shard_count + 1

        # try reshard with fault injection
        _, ret = run_bucket_reshard_cmd(name, num_shards_expected, check_retcode=False, **fault)

        if fault.get('error_code') == errno.ECANCELED or fault.get('error_code') == errno.EOPNOTSUPP:
            assert(ret == 0) # expect ECANCELED to retry and succeed
        else:
            assert(ret != 0 and ret != errno.EBUSY)

            # check shard count
            cur_shard_count = get_bucket_stats(name).num_shards
            assert(cur_shard_count == old_shard_count)

            # verify that the bucket is writeable by deleting an object
            objs.pop().delete()

            assert grants == bucket.Acl().grants # recheck grants after cancel

            # retry reshard without fault injection. if radosgw-admin aborted,
            # we'll have to retry until the reshard lock expires
            while True:
                _, ret = run_bucket_reshard_cmd(name, num_shards_expected, check_retcode=False)
                if ret == errno.EBUSY:
                    log.info('waiting 30 seconds for reshard lock to expire...')
                    time.sleep(30)
                    continue
                assert(ret == 0)
                break

        # recheck shard count
        final_shard_count = get_bucket_stats(name).num_shards
        assert(final_shard_count == num_shards_expected)

        assert grants == bucket.Acl().grants # recheck grants after commit
    finally:
        # cleanup on resharded bucket must succeed
        bucket.delete_objects(Delete={'Objects':[{'Key':o.key} for o in objs]})
        bucket.delete()

def calc_reshardlog_count(json_op):
    cnt = 0
    for shard in json_op:
        cnt += len(shard['shard_entries'])
    return cnt

def test_reshard_stale_recovery_race(conn, name):
    """
    Reproduce the stale-snapshot recovery race from
    https://tracker.ceph.com/issues/68749.

    A writer blocked on the IN_PROGRESS index flags takes the reshard
    lock after it expires past the commit, and fetches a stale
    InProgress+target bucket info snapshot through the gateway's bucket
    info cache. The commit's cache invalidation notify is still held
    in flight inside the admin process, so the recovery runs
    clear_resharding -> cancel_reshard -> revert_target_layout against
    the stale snapshot, and the revert's version-checked metadata put
    loses to the commit with -ECANCELED. The committed index generation
    must survive that losing revert.

    Scheduling, all knobs on the single admin command line:
      - --inject-delay-at=commit_target_layout sleeps 20s between the
        blocked-writer window and the commit
      - --rgw-inject-delay-sec/pattern=delay_distribute_cache holds
        every cache invalidation notify in flight for 30s, keeping the
        gateway's cached bucket info stale past the commit
      - --rgw-reshard-bucket-lock-duration=35 lets the lock expire
        after the commit but before the delayed notify is delivered
    The PUT below is issued 35s (notify delay + 5s) after the metadata
    flips to InProgress, so it reads a fresh InProgress+target snapshot
    (the change put's delayed notify has just been delivered) and then
    blocks on the flags until the lock expires.
    """
    bucket = conn.create_bucket(Bucket=name)
    keys = ['race-obj%d' % i for i in range(4)]
    for key in keys:
        bucket.put_object(Key=key, Body=b'some_data')
    # warm the gateway's bucket info cache with the pre-reshard layout
    assert sorted(o.key for o in bucket.objects.all()) == sorted(keys)

    num_shards_expected = get_bucket_stats(name).num_shards + 16

    commit_fault_ms = 20000
    notify_delay_sec = 30
    lock_duration = 35

    cmd = ('radosgw-admin'
           ' --inject-delay-at=commit_target_layout'
           ' --inject-delay-ms={ms}'
           ' --rgw-inject-delay-sec={d}'
           ' --rgw-inject-delay-pattern=delay_distribute_cache'
           ' --rgw-reshard-bucket-lock-duration={l}'
           ' bucket reshard --bucket {b} --num-shards {s}'
           .format(ms=commit_fault_ms, d=notify_delay_sec,
                   l=lock_duration, b=name, s=num_shards_expected))
    log.info(cmd)
    # send the admin output to a file: it must not go to a pipe that is
    # never drained, because with the verify suite's debug levels the
    # command can emit more than the 64 KiB pipe buffer and block in
    # write() instead of finishing the reshard
    admin_log = tempfile.NamedTemporaryFile(
        prefix='reshard-race-admin.', suffix='.log', delete=False)
    log.info('admin output: %s', admin_log.name)
    admin = subprocess.Popen(cmd, shell=True, stdout=admin_log,
                             stderr=subprocess.STDOUT)

    # wait for the metadata to flip to InProgress (change_reshard_state)
    deadline = time.time() + 90
    while get_bucket_reshard_status(name) != 'InProgress':
        assert time.time() < deadline, 'timed out waiting for InProgress'
        time.sleep(0.25)

    # sleep past the change put's delayed notify so the PUT reads a
    # fresh InProgress+target snapshot; the PUT then blocks on the
    # IN_PROGRESS flags
    time.sleep(notify_delay_sec + 5)
    put_result = {}

    def do_put():
        start = time.time()
        try:
            bucket.put_object(Key='race-obj-blocked', Body=b'race')
            put_result['rc'] = 0
        except Exception as e:
            put_result['rc'] = 1
            put_result['err'] = str(e)
        put_result['dur'] = time.time() - start

    put_thread = threading.Thread(target=do_put)
    put_thread.start()

    admin_rc = admin.wait(timeout=300)
    admin_log.close()
    assert admin_rc == 0, 'admin reshard failed, see %s' % admin_log.name
    put_thread.join(timeout=120)
    assert not put_thread.is_alive(), 'PUT never returned'
    put_ok = put_result.get('rc') == 0
    log.info('blocked PUT rc=%s after %.1fs %s', put_result.get('rc'),
             put_result.get('dur', -1), put_result.get('err', ''))
    # a PUT that slips through before the flags are set returns in well
    # under a second; the test only means anything if the PUT actually
    # blocked in block_while_resharding until the lock expired
    assert put_result.get('dur', 0) > commit_fault_ms / 1000.0, (
        'PUT returned after %.1fs, the reshard block was not entered'
        % put_result.get('dur', 0))

    # the commit's delayed notify has been delivered by now; give the
    # gateway a moment to process the cache invalidation
    time.sleep(3)

    try:
        # the committed index generation must be fully present
        assert get_bucket_reshard_status(name) == 'None'
        assert get_bucket_stats(name).num_shards == num_shards_expected
        bucket_id = get_bucket_stats(name).bucket_id
        index_gen = get_bucket_layout(name)['layout']['current_index']['gen']
        for shard in range(num_shards_expected):
            exec_cmd('rados -p {} stat .dir.{}.{}.{}'.format(
                INDEX_POOL, bucket_id, index_gen, shard))
        # all resharded entries are readable through the new index; the
        # blocked PUT's entry is there too when the PUT succeeded
        cmd = exec_cmd('radosgw-admin bi list --bucket %s' % name)
        json_op = json.loads(cmd.decode('utf-8', 'ignore'))
        assert len(json_op) == len(keys) + (1 if put_ok else 0)
        # the gateway's stale cache entry was invalidated by the
        # commit's (delayed) notify: a fresh PUT must succeed and land
        # in the committed index
        bucket.put_object(Key='race-obj-heal', Body=b'heal')
        cmd = exec_cmd('radosgw-admin bi list --bucket %s' % name)
        json_op = json.loads(cmd.decode('utf-8', 'ignore'))
        assert len(json_op) == len(keys) + (1 if put_ok else 0) + 1
    finally:
        # do not let cleanup raise over a failed assert: when the race
        # damages the bucket, deletes or the listing fail with
        # ClientError and would mask the real failure
        try:
            bucket.objects.all().delete()
            bucket.delete()
        except Exception as e:
            log.warning('cleanup of bucket %s failed: %s', name, e)

def main():
    """
    execute manual and dynamic resharding commands
    """
    create_user(USER, DISPLAY_NAME, ACCESS_KEY, SECRET_KEY)

    connection = boto_connect(ACCESS_KEY, SECRET_KEY)

    # create a bucket
    bucket = connection.create_bucket(Bucket=BUCKET_NAME)
    ver_bucket = connection.create_bucket(Bucket=VER_BUCKET_NAME)
    connection.BucketVersioning(VER_BUCKET_NAME).enable()

    bucket_acl = connection.BucketAcl(BUCKET_NAME).load()
    ver_bucket_acl = connection.BucketAcl(VER_BUCKET_NAME).load()

    # TESTCASE 'reshard-add','reshard','add','add bucket to resharding queue','succeeds'
    log.debug('TEST: reshard add\n')

    num_shards_expected = get_bucket_stats(BUCKET_NAME).num_shards + 1
    cmd = exec_cmd('radosgw-admin reshard add --bucket {} --num-shards {}'.format(BUCKET_NAME, num_shards_expected))
    cmd = exec_cmd('radosgw-admin reshard list')
    json_op = json.loads(cmd)
    if (len(json_op) >= 1):
        log.debug('bucket name {}'.format(json_op[0]['bucket_name']))
        assert json_op[0]['bucket_name'] == BUCKET_NAME
        assert json_op[0]['tentative_new_num_shards'] == num_shards_expected
    else:
        cmd = exec_cmd('radosgw-admin bucket stats --bucket {}'.format(BUCKET_NAME))
        json_op = json.loads(cmd)
        assert json_op['num_shards'] == num_shards_expected

    # TESTCASE 'reshard-process','reshard','','process bucket resharding','succeeds'
    log.debug('TEST: reshard process\n')
    cmd = exec_cmd('radosgw-admin reshard process')
    time.sleep(5)
    # check bucket shards num
    bucket_stats1 = get_bucket_stats(BUCKET_NAME)
    if bucket_stats1.num_shards != num_shards_expected:
        log.error("Resharding failed on bucket {}. Expected number of shards are not created\n".format(BUCKET_NAME))

    # TESTCASE 'reshard-add','reshard','add','add non empty bucket to resharding queue','succeeds'
    log.debug('TEST: reshard add non empty bucket\n')
    # create objs
    num_objs = 8
    for i in range(0, num_objs):
        connection.Object(BUCKET_NAME, ('key'+str(i))).put(Body=b"some_data")

    num_shards_expected = get_bucket_stats(BUCKET_NAME).num_shards + 1
    cmd = exec_cmd('radosgw-admin reshard add --bucket {} --num-shards {}'.format(BUCKET_NAME, num_shards_expected))
    cmd = exec_cmd('radosgw-admin reshard list')
    json_op = json.loads(cmd)
    if (len(json_op) >= 1):
        log.debug('bucket name {}'.format(json_op[0]['bucket_name']))
        assert json_op[0]['bucket_name'] == BUCKET_NAME
        assert json_op[0]['tentative_new_num_shards'] == num_shards_expected
    else:
        cmd = exec_cmd('radosgw-admin bucket stats --bucket {}'.format(BUCKET_NAME))
        json_op = json.loads(cmd)
        assert json_op['num_shards'] == num_shards_expected

    # TESTCASE 'reshard process ,'reshard','process','reshard non empty bucket','succeeds'
    log.debug('TEST: reshard process non empty bucket\n')
    cmd = exec_cmd('radosgw-admin reshard process')
    # check bucket shards num
    bucket_stats1 = get_bucket_stats(BUCKET_NAME)
    if bucket_stats1.num_shards != num_shards_expected:
        log.error("Resharding failed on bucket {}. Expected number of shards are not created\n".format(BUCKET_NAME))

    # TESTCASE 'manual bucket resharding','inject error','fail','check bucket accessibility', 'retry reshard'
    log.debug('TEST: reshard bucket with EIO injected at init_index\n')
    test_bucket_reshard(connection, 'error-at-init-index', error_at='init_index')
    log.debug('TEST: reshard bucket with EOPNOTSUPP injected at init_index\n')
    test_bucket_reshard(connection, 'error-at-init-index', error_at='init_index', error_code=errno.EOPNOTSUPP)
    log.debug('TEST: reshard bucket with abort at init_index\n')
    test_bucket_reshard(connection, 'abort-at-init-indext', abort_at='init_index')

    log.debug('TEST: reshard bucket with EIO injected at set_target_layout\n')
    test_bucket_reshard(connection, 'error-at-set-target-layout', error_at='set_target_layout')
    log.debug('TEST: reshard bucket with ECANCELED injected at set_target_layout\n')
    test_bucket_reshard(connection, 'error-at-set-target-layout', error_at='set_target_layout', error_code=errno.ECANCELED)
    log.debug('TEST: reshard bucket with abort at set_target_layout\n')
    test_bucket_reshard(connection, 'abort-at-set-target-layout', abort_at='set_target_layout')

    log.debug('TEST: reshard bucket with EIO injected at trim_reshard_log_entries\n')
    test_bucket_reshard(connection, 'error-at-trim-reshard-log-entries', error_at='trim_reshard_log_entries')
    log.debug('TEST: reshard bucket with EOPNOTSUPP injected at trim_reshard_log_entries\n')
    test_bucket_reshard(connection, 'error-at-trim-reshard-log-entries', error_at='trim_reshard_log_entries', error_code=errno.EOPNOTSUPP)
    log.debug('TEST: reshard bucket with abort at trim_reshard_log_entries\n')
    test_bucket_reshard(connection, 'abort-at-trim-reshard-log-entries', abort_at='trim_reshard_log_entries')

    log.debug('TEST: reshard bucket with EIO injected at block_writes\n')
    test_bucket_reshard(connection, 'error-at-block-writes', error_at='block_writes')
    log.debug('TEST: reshard bucket with abort at block_writes\n')
    test_bucket_reshard(connection, 'abort-at-block-writes', abort_at='block_writes')

    log.debug('TEST: reshard bucket with EIO injected at commit_target_layout\n')
    test_bucket_reshard(connection, 'error-at-commit-target-layout', error_at='commit_target_layout')
    log.debug('TEST: reshard bucket with ECANCELED injected at commit_target_layout\n')
    test_bucket_reshard(connection, 'error-at-commit-target-layout', error_at='commit_target_layout', error_code=errno.ECANCELED)
    log.debug('TEST: reshard bucket with abort at commit_target_layout\n')
    test_bucket_reshard(connection, 'abort-at-commit-target-layout', abort_at='commit_target_layout')

    log.debug('TEST: reshard bucket with EIO injected at do_reshard\n')
    test_bucket_reshard(connection, 'error-at-do-reshard', error_at='do_reshard')
    log.debug('TEST: reshard bucket with abort at do_reshard\n')
    test_bucket_reshard(connection, 'abort-at-do-reshard', abort_at='do_reshard')

    log.debug('TEST: reshard bucket with EIO injected at logrecord_writes\n')
    test_bucket_reshard(connection, 'error-at-logrecord-writes', error_at='logrecord_writes')
    log.debug('TEST: reshard bucket with abort at logrecord_writes\n')
    test_bucket_reshard(connection, 'abort-at-logrecord-writes', abort_at='logrecord_writes')

    log.debug('TEST: reshard bucket with EIO injected at change_reshard_state\n')
    test_bucket_reshard(connection, 'error-at-change-reshard-state', error_at='change_reshard_state')
    log.debug('TEST: reshard bucket with ECANCELED injected at change_reshard_state\n')
    test_bucket_reshard(connection, 'error-at-change-reshard-state', error_at='change_reshard_state', error_code=errno.ECANCELED)
    log.debug('TEST: reshard bucket with abort at change_reshard_state\n')
    test_bucket_reshard(connection, 'abort-at-change-reshard-state', abort_at='change_reshard_state')

    # TESTCASE 'logrecord could be stopped after reshard failed'
    log.debug(' test: logrecord could be stopped after reshard failed')
    num_shards = get_bucket_stats(BUCKET_NAME).num_shards
    assert "None" == get_bucket_reshard_status(BUCKET_NAME)
    _, ret = run_bucket_reshard_cmd(BUCKET_NAME, num_shards + 1, check_retcode=False, abort_at='change_reshard_state')
    assert(ret != 0 and ret != errno.EBUSY)
    assert "InLogrecord" == get_bucket_reshard_status(BUCKET_NAME)

    bucket.put_object(Key='put_during_logrecord', Body=b"some_data")
    cmd = exec_cmd('radosgw-admin reshardlog list --bucket %s' % BUCKET_NAME)
    json_op = json.loads(cmd.decode('utf-8', 'ignore')) # ignore utf-8 can't decode 0x80
    assert calc_reshardlog_count(json_op) == 1

    # end up with logrecord status, the logrecord will be purged
    time.sleep(30)
    assert "InLogrecord" == get_bucket_reshard_status(BUCKET_NAME)
    bucket.put_object(Key='put_during_logrecord1', Body=b"some_data1")
    cmd = exec_cmd('radosgw-admin reshardlog list --bucket %s' % BUCKET_NAME)
    json_op = json.loads(cmd.decode('utf-8', 'ignore')) # ignore utf-8 can't decode 0x80
    assert calc_reshardlog_count(json_op) == 0
    assert "None" == get_bucket_reshard_status(BUCKET_NAME)

    # TESTCASE 'duplicated entries should be purged before reshard'
    log.debug(' test: duplicated entries should be purged before reshard')
    num_shards = get_bucket_stats(BUCKET_NAME).num_shards
    _, ret = run_bucket_reshard_cmd(BUCKET_NAME, num_shards + 1, check_retcode=False, abort_at='do_reshard')
    assert(ret != 0 and ret != errno.EBUSY)
    assert "InLogrecord" == get_bucket_reshard_status(BUCKET_NAME)

    bucket.put_object(Key='put_during_logrecord2', Body=b"some_data2")
    cmd = exec_cmd('radosgw-admin reshardlog list --bucket %s' % BUCKET_NAME)
    json_op = json.loads(cmd.decode('utf-8', 'ignore')) # ignore utf-8 can't decode 0x80
    assert calc_reshardlog_count(json_op) == 1

    # begin to reshard again, the duplicated entries will be purged
    time.sleep(30)
    _, ret = run_bucket_reshard_cmd(BUCKET_NAME, num_shards + 1, check_retcode=False, abort_at='logrecord_writes')
    assert(ret != 0 and ret != errno.EBUSY)
    cmd = exec_cmd('radosgw-admin reshardlog list --bucket %s' % BUCKET_NAME)
    json_op = json.loads(cmd.decode('utf-8', 'ignore')) # ignore utf-8 can't decode 0x80
    assert calc_reshardlog_count(json_op) == 0

    # TESTCASE 'duplicated entries can be purged manually'
    log.debug(' test: duplicated entries can be purged manually')
    time.sleep(30)
    num_shards = get_bucket_stats(BUCKET_NAME).num_shards
    _, ret = run_bucket_reshard_cmd(BUCKET_NAME, num_shards + 1, check_retcode=False, abort_at='do_reshard')
    assert(ret != 0 and ret != errno.EBUSY)
    assert "InLogrecord" == get_bucket_reshard_status(BUCKET_NAME)

    bucket.put_object(Key='put_during_logrecord3', Body=b"some_data3")
    cmd = exec_cmd('radosgw-admin reshardlog list --bucket %s' % BUCKET_NAME)
    json_op = json.loads(cmd.decode('utf-8', 'ignore')) # ignore utf-8 can't decode 0x80
    assert calc_reshardlog_count(json_op) == 1

    time.sleep(30)
    exec_cmd('radosgw-admin reshardlog purge --bucket %s' % BUCKET_NAME)
    cmd = exec_cmd('radosgw-admin reshardlog list --bucket %s' % BUCKET_NAME)
    json_op = json.loads(cmd.decode('utf-8', 'ignore')) # ignore utf-8 can't decode 0x80
    assert calc_reshardlog_count(json_op) == 0
    log.debug('check reshard logrecord successfully')

    # TESTCASE 'versioning reshard-','bucket', reshard','versioning reshard','succeeds'
    log.debug(' test: reshard versioned bucket')
    num_shards_expected = get_bucket_stats(VER_BUCKET_NAME).num_shards + 1
    cmd = exec_cmd('radosgw-admin bucket reshard --bucket {} --num-shards {}'.format(VER_BUCKET_NAME,
                                                                                 num_shards_expected))
    # check bucket shards num
    ver_bucket_stats = get_bucket_stats(VER_BUCKET_NAME)
    assert ver_bucket_stats.num_shards == num_shards_expected

    # TESTCASE 'check acl'
    new_bucket_acl = connection.BucketAcl(BUCKET_NAME).load()
    assert new_bucket_acl == bucket_acl
    new_ver_bucket_acl = connection.BucketAcl(VER_BUCKET_NAME).load()
    assert new_ver_bucket_acl == ver_bucket_acl

    # TESTCASE 'check reshard removes olh entries with empty name'
    log.debug(' test: reshard removes olh entries with empty name')
    bucket.objects.all().delete()


    # get name of shard 0 object, add a bogus olh entry with empty name
    bucket_shard0 = get_bucket_shard0(BUCKET_NAME)
    if 'CEPH_ROOT' in os.environ:
      k = '%s/qa/workunits/rgw/olh_noname_key' % os.environ['CEPH_ROOT']
      v = '%s/qa/workunits/rgw/olh_noname_val' % os.environ['CEPH_ROOT']
    else:
      k = 'olh_noname_key'
      v = 'olh_noname_val'
    exec_cmd('rados -p %s setomapval %s --omap-key-file %s < %s' % (INDEX_POOL, bucket_shard0, k, v))

    # check that bi list has one entry with empty name
    cmd = exec_cmd('radosgw-admin bi list --bucket %s' % BUCKET_NAME)
    json_op = json.loads(cmd.decode('utf-8', 'ignore')) # ignore utf-8 can't decode 0x80
    assert len(json_op) == 1
    assert json_op[0]['entry']['key']['name'] == ''

    # reshard to prune the bogus olh
    cmd = exec_cmd('radosgw-admin bucket reshard --bucket %s --num-shards %s --yes-i-really-mean-it' % (BUCKET_NAME, 1))

    # get that bi list has zero entries
    cmd = exec_cmd('radosgw-admin bi list --bucket %s' % BUCKET_NAME)
    json_op = json.loads(cmd.decode('utf-8', 'ignore')) # ignore utf-8 can't decode 0x80
    assert len(json_op) == 0

    # TESTCASE 'check that PUT succeeds during reshard'
    log.debug(' test: PUT succeeds during reshard')
    num_shards = get_bucket_stats(VER_BUCKET_NAME).num_shards
    exec_cmd('''radosgw-admin --inject-delay-at=do_reshard --inject-delay-ms=5000 \
                bucket reshard --bucket {} --num-shards {}'''
                .format(VER_BUCKET_NAME, num_shards + 1), wait = False)
    time.sleep(1)
    ver_bucket.put_object(Key='put_during_reshard', Body=b"some_data")
    log.debug('put object successful')
    # waiter for delay reshard to finish
    time.sleep(5)

    # TESTCASE 'stale-recovery-race','reshard','race','blocked writer with a stale bucket info cache cannot destroy the committed index','succeeds'
    log.debug('TEST: reshard race between stale recovery and commit\n')
    test_reshard_stale_recovery_race(connection, 'reshard-stale-recovery-race')

    # TESTCASE 'check that bucket stats are correct after reshard with unlinked entries'
    log.debug('TEST: check that bucket stats are correct after reshard with unlinked entries\n')
    ver_bucket.object_versions.all().delete()
    ok_keys = ['a', 'b', 'c']
    unlinked_keys = ['x', 'y', 'z']
    put_objects(ver_bucket, ok_keys)
    create_unlinked_objects(connection, ver_bucket, unlinked_keys)
    cmd = exec_cmd(f'radosgw-admin bucket reshard --bucket {VER_BUCKET_NAME} --num-shards 17 --yes-i-really-mean-it')
    out = exec_cmd(f'radosgw-admin bucket check unlinked --bucket {VER_BUCKET_NAME} --fix --min-age-hours 0 --rgw-olh-pending-timeout-sec 0 --dump-keys')
    json_out = json.loads(out)
    assert len(json_out) == len(unlinked_keys)
    ver_bucket.object_versions.all().delete()
    out = exec_cmd(f'radosgw-admin bucket stats --bucket {VER_BUCKET_NAME}')
    json_out = json.loads(out)
    log.debug(json_out['usage'])
    assert json_out['usage']['rgw.main']['size'] == 0
    assert json_out['usage']['rgw.main']['num_objects'] == 0
    assert json_out['usage']['rgw.main']['size_actual'] == 0
    assert json_out['usage']['rgw.main']['size_kb'] == 0
    assert json_out['usage']['rgw.main']['size_kb_actual'] == 0
    assert json_out['usage']['rgw.main']['size_kb_utilized'] == 0

    # Clean up
    log.debug("Deleting bucket {}".format(BUCKET_NAME))
    bucket.objects.all().delete()
    bucket.delete()
    log.debug("Deleting bucket {}".format(VER_BUCKET_NAME))
    ver_bucket.object_versions.all().delete()
    ver_bucket.delete()

main()
log.info("Completed resharding tests")
