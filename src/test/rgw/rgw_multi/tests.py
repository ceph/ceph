import json
import random
import re
import string
import time
import logging
import errno
import contextlib
import dateutil.parser
from datetime import datetime, timedelta, timezone
import threading
from typing import Dict, List, Any

from itertools import combinations
from itertools import zip_longest
from io import StringIO

import boto3
from botocore.exceptions import ClientError

from nose.tools import eq_ as eq
from nose.tools import assert_not_equal, assert_equal, assert_true, assert_false
from nose.plugins.attrib import attr
from nose.plugins.skip import SkipTest

from .multisite import Zone, ZoneGroup, Credentials

from .conn import get_gateway_connection

class Config:
    """ test configuration """
    def __init__(self, **kwargs):
        # by default, wait up to 5 minutes before giving up on a sync checkpoint
        self.checkpoint_retries = kwargs.get('checkpoint_retries', 60)
        self.checkpoint_delay = kwargs.get('checkpoint_delay', 5)
        # allow some time for realm reconfiguration after changing master zone
        self.reconfigure_delay = kwargs.get('reconfigure_delay', 5)
        # wait for runtime configuration changes to reach daemons
        self.config_propagation_wait = kwargs.get('config_propagation_wait', 20)
        self.tenant = kwargs.get('tenant', '')

@contextlib.contextmanager
def override_config(**kwargs):
    """Temporarily override config values for a test."""
    global config
    old_values = {}
    for key, value in kwargs.items():
        old_values[key] = getattr(config, key)
        setattr(config, key, value)
    try:
        yield
    finally:
        for key, value in old_values.items():
            setattr(config, key, value)

# rgw multisite tests, written against the interfaces provided in rgw_multi.
# these tests must be initialized and run by another module that provides
# implementations of these interfaces by calling init_multi()
realm = None
user = None
non_account_user = None
non_account_alt_user = None
config = None
def init_multi(_realm, _user, _non_account_user, _non_account_alt_user, _config=None):
    global realm
    realm = _realm
    global user
    user = _user
    global non_account_user
    non_account_user = _non_account_user
    global non_account_alt_user
    non_account_alt_user = _non_account_alt_user
    global config
    config = _config or Config()
    realm_meta_checkpoint(realm)

def get_user():
    return user.id if user is not None else ''

def get_tenant():
    return config.tenant if config is not None and config.tenant is not None else ''

def get_realm():
    return realm

log = logging.getLogger('rgw_multi.tests')

num_buckets = 0
run_prefix=''.join(random.choice(string.ascii_lowercase) for _ in range(6))

num_roles = 0
num_topic = 0

def mdlog_list(zone, period = None):
    cmd = ['mdlog', 'list']
    if period:
        cmd += ['--period', period]
    (mdlog_json, _) = zone.cluster.admin(cmd, read_only=True)
    return json.loads(mdlog_json)

def mdlog_autotrim(zone):
    zone.cluster.admin(['mdlog', 'autotrim'])

def datalog_list(zone, args = None):
    cmd = ['datalog', 'list'] + (args or [])
    (datalog_json, _) = zone.cluster.admin(cmd, read_only=True)
    return json.loads(datalog_json)

def datalog_status(zone):
    cmd = ['datalog', 'status']
    (datalog_json, _) = zone.cluster.admin(cmd, read_only=True)
    return json.loads(datalog_json)

def datalog_autotrim(zone):
    zone.cluster.admin(['datalog', 'autotrim'])

def bilog_list(zone, bucket, args = None):
    cmd = ['bilog', 'list', '--bucket', bucket] + (args or [])
    cmd += ['--tenant', config.tenant, '--uid', user.name] if config.tenant else []
    bilog, _ = zone.cluster.admin(cmd, read_only=True)
    return json.loads(bilog)

def bucket_list(zone, bucket, args = None):
    cmd = ['bucket', 'list', '--bucket', bucket, '--max-entries', '100000', '--uid', user.name] + (args or [])
    cmd += ['--tenant', config.tenant] if config.tenant else []
    output, _ = zone.cluster.admin(cmd, read_only=True)
    return json.loads(output)

def bilog_autotrim(zone, args = None):
    cmd = ['bilog', 'autotrim'] + (args or []) + zone.zone_args()
    zone.cluster.admin(cmd, debug_rgw=20)

def bucket_layout(zone, bucket, args = None):
    (bl_output,_) = zone.cluster.admin(['bucket', 'layout', '--bucket', bucket] + (args or []))
    return json.loads(bl_output)

def check_bucket_instance_metadata(zone, bucket):
    cmd = ['metadata', 'list', 'bucket.instance'] + zone.zone_args()
    metadata_list, ret = zone.cluster.admin(cmd, check_retcode=False, read_only=True)
    if metadata_list.find(bucket+":") >= 0:
        log.critical('zone %s contains bucket instance %s', zone, bucket)
        return False

    return True

def parse_meta_sync_status(meta_sync_status_json):
    log.debug('current meta sync status=%s', meta_sync_status_json)
    sync_status = json.loads(meta_sync_status_json)

    sync_info = sync_status['sync_status']['info']
    global_sync_status = sync_info['status']
    num_shards = sync_info['num_shards']
    period = sync_info['period']
    realm_epoch = sync_info['realm_epoch']

    sync_markers=sync_status['sync_status']['markers']
    log.debug('sync_markers=%s', sync_markers)
    assert(num_shards == len(sync_markers))

    markers={}
    for i in range(num_shards):
        # get marker, only if it's an incremental marker for the same realm epoch
        if realm_epoch > sync_markers[i]['val']['realm_epoch'] or sync_markers[i]['val']['state'] == 0:
            markers[i] = ''
        else:
            markers[i] = sync_markers[i]['val']['marker']

    return global_sync_status, period, realm_epoch, num_shards, markers

def meta_sync_status(zone):
    for _ in range(config.checkpoint_retries):
        cmd = ['metadata', 'sync', 'status'] + zone.zone_args()
        meta_sync_status_json, retcode = zone.cluster.admin(cmd, check_retcode=False, read_only=True)
        if retcode == 0:
            return parse_meta_sync_status(meta_sync_status_json)
        assert(retcode == 2) # ENOENT
        time.sleep(config.checkpoint_delay)

    assert False, 'failed to read metadata sync status for zone=%s' % zone.name

def meta_master_log_status(master_zone):
    cmd = ['mdlog', 'status'] + master_zone.zone_args()
    mdlog_status_json, retcode = master_zone.cluster.admin(cmd, read_only=True)
    mdlog_status = json.loads(mdlog_status_json)

    markers = {i: s['marker'] for i, s in enumerate(mdlog_status)}
    log.debug('master meta markers=%s', markers)
    return markers

def compare_meta_status(zone, log_status, sync_status):
    if len(log_status) != len(sync_status):
        log.error('len(log_status)=%d, len(sync_status)=%d', len(log_status), len(sync_status))
        return False

    msg = ''
    for i, l, s in zip(log_status, log_status.values(), sync_status.values()):
        if l > s:
            if len(msg):
                msg += ', '
            msg += 'shard=' + str(i) + ' master=' + l + ' target=' + s

    if len(msg) > 0:
        log.warning('zone %s behind master: %s', zone.name, msg)
        return False

    return True

def zone_meta_checkpoint(zone, meta_master_zone = None, master_status = None):
    if not meta_master_zone:
        meta_master_zone = zone.realm().meta_master_zone()
    if not master_status:
        master_status = meta_master_log_status(meta_master_zone)

    current_realm_epoch = realm.current_period.data['realm_epoch']

    log.info('starting meta checkpoint for zone=%s', zone.name)

    for _ in range(config.checkpoint_retries):
        global_status, period, realm_epoch, num_shards, sync_status = meta_sync_status(zone)
        if global_status != 'sync':
            log.warning('zone %s has not started sync yet, state=%s', zone.name, global_status)
        elif realm_epoch < current_realm_epoch:
            log.warning('zone %s is syncing realm epoch=%d, behind current realm epoch=%d',
                        zone.name, realm_epoch, current_realm_epoch)
        else:
            log.debug('log_status=%s', master_status)
            log.debug('sync_status=%s', sync_status)
            if compare_meta_status(zone, master_status, sync_status):
                log.info('finish meta checkpoint for zone=%s', zone.name)
                return

        time.sleep(config.checkpoint_delay)
    assert False, 'failed meta checkpoint for zone=%s' % zone.name

def zonegroup_meta_checkpoint(zonegroup, meta_master_zone = None, master_status = None):
    if not meta_master_zone:
        meta_master_zone = zonegroup.realm().meta_master_zone()
    if not master_status:
        master_status = meta_master_log_status(meta_master_zone)

    for zone in zonegroup.zones:
        if zone == meta_master_zone:
            continue
        zone_meta_checkpoint(zone, meta_master_zone, master_status)

def realm_meta_checkpoint(realm):
    log.info('meta checkpoint')

    meta_master_zone = realm.meta_master_zone()
    master_status = meta_master_log_status(meta_master_zone)

    for zonegroup in realm.current_period.zonegroups:
        zonegroup_meta_checkpoint(zonegroup, meta_master_zone, master_status)

def parse_data_sync_status(data_sync_status_json):
    log.debug('current data sync status=%s', data_sync_status_json)
    sync_status = json.loads(data_sync_status_json)

    global_sync_status=sync_status['sync_status']['info']['status']
    num_shards=sync_status['sync_status']['info']['num_shards']

    sync_markers=sync_status['sync_status']['markers']
    log.debug('sync_markers=%s', sync_markers)
    assert(num_shards == len(sync_markers))

    markers={}
    for i in range(num_shards):
        markers[i] = sync_markers[i]['val']['marker']

    return (num_shards, markers)

def data_sync_status(target_zone, source_zone):
    if target_zone == source_zone:
        return None

    for _ in range(config.checkpoint_retries):
        cmd = ['data', 'sync', 'status'] + target_zone.zone_args()
        cmd += ['--source-zone', source_zone.name]
        data_sync_status_json, retcode = target_zone.cluster.admin(cmd, check_retcode=False, read_only=True)
        if retcode == 0:
            return parse_data_sync_status(data_sync_status_json)

        assert(retcode == 2) # ENOENT
        time.sleep(config.checkpoint_delay)

    assert False, 'failed to read data sync status for target_zone=%s source_zone=%s' % \
                  (target_zone.name, source_zone.name)

def bucket_sync_status(target_zone, source_zone, bucket_name):
    if target_zone == source_zone:
        return None

    cmd = ['bucket', 'sync', 'markers'] + target_zone.zone_args()
    cmd += ['--source-zone', source_zone.name]
    cmd += ['--bucket', bucket_name]
    cmd += ['--tenant', config.tenant, '--uid', user.name] if config.tenant else []
    while True:
        bucket_sync_status_json, retcode = target_zone.cluster.admin(cmd, check_retcode=False, read_only=True)
        if retcode == 0:
            break

        assert(retcode == 2) # ENOENT

    sync_status = json.loads(bucket_sync_status_json)

    markers={}
    for entry in sync_status:
        val = entry['val']
        pos = val['inc_marker']['position'].split('#')[-1] # get rid of shard id; e.g., 6#00000000002.132.3 -> 00000000002.132.3
        markers[entry['key']] = pos

    return markers

def data_source_log_status(source_zone):
    source_cluster = source_zone.cluster
    cmd = ['datalog', 'status'] + source_zone.zone_args()
    datalog_status_json, retcode = source_cluster.admin(cmd, read_only=True)
    datalog_status = json.loads(datalog_status_json)

    markers = {i: s['marker'] for i, s in enumerate(datalog_status)}
    log.debug('data markers for zone=%s markers=%s', source_zone.name, markers)
    return markers

def bucket_source_log_status(source_zone, bucket_name):
    cmd = ['bilog', 'status'] + source_zone.zone_args()
    cmd += ['--bucket', bucket_name]
    cmd += ['--tenant', config.tenant, '--uid', user.name] if config.tenant else []
    source_cluster = source_zone.cluster
    bilog_status_json, retcode = source_cluster.admin(cmd, read_only=True)
    bilog_status = json.loads(bilog_status_json)

    m={}
    markers={}
    try:
        m = bilog_status['markers']
    except:
        pass

    for s in m:
        key = s['key']
        val = s['val']
        markers[key] = val

    log.debug('bilog markers for zone=%s bucket=%s markers=%s', source_zone.name, bucket_name, markers)
    return markers

def compare_data_status(target_zone, source_zone, log_status, sync_status):
    if len(log_status) != len(sync_status):
        log.error('len(log_status)=%d len(sync_status)=%d', len(log_status), len(sync_status))
        return False

    msg =  ''
    for i, l, s in zip(log_status, log_status.values(), sync_status.values()):
        if l > s:
            if len(msg):
                msg += ', '
            msg += 'shard=' + str(i) + ' master=' + l + ' target=' + s

    if len(msg) > 0:
        log.warning('data of zone %s behind zone %s: %s', target_zone.name, source_zone.name, msg)
        return False

    return True

def compare_bucket_status(target_zone, source_zone, bucket_name, log_status, sync_status):
    if len(log_status) != len(sync_status):
        log.error('len(log_status)=%d len(sync_status)=%d', len(log_status), len(sync_status))
        return False

    msg =  ''
    for i, l, s in zip(log_status, log_status.values(), sync_status.values()):
        if l > s:
            if len(msg):
                msg += ', '
            msg += 'shard=' + str(i) + ' master=' + l + ' target=' + s

    if len(msg) > 0:
        log.warning('bucket %s zone %s behind zone %s: %s', bucket_name, target_zone.name, source_zone.name, msg)
        return False

    return True

def zone_data_checkpoint(target_zone, source_zone):
    if not target_zone.syncs_from(source_zone.name):
        return

    log_status = data_source_log_status(source_zone)
    log.info('starting data checkpoint for target_zone=%s source_zone=%s', target_zone.name, source_zone.name)

    for _ in range(config.checkpoint_retries):
        num_shards, sync_status = data_sync_status(target_zone, source_zone)

        log.debug('log_status=%s', log_status)
        log.debug('sync_status=%s', sync_status)

        if compare_data_status(target_zone, source_zone, log_status, sync_status):
            log.info('finished data checkpoint for target_zone=%s source_zone=%s',
                     target_zone.name, source_zone.name)
            return
        time.sleep(config.checkpoint_delay)

    assert False, 'failed data checkpoint for target_zone=%s source_zone=%s' % \
                  (target_zone.name, source_zone.name)

def zonegroup_data_checkpoint(zonegroup_conns):
    for source_conn in zonegroup_conns.rw_zones:
        for target_conn in zonegroup_conns.zones:
            if source_conn.zone == target_conn.zone:
                continue
            log.debug('data checkpoint: source=%s target=%s', source_conn.zone.name, target_conn.zone.name)
            zone_data_checkpoint(target_conn.zone, source_conn.zone)

def zone_bucket_checkpoint(target_zone, source_zone, bucket_name):
    if not target_zone.syncs_from(source_zone.name):
        return

    cmd = ['bucket', 'sync', 'checkpoint']
    cmd += ['--bucket', bucket_name, '--source-zone', source_zone.name]
    retry_delay_ms = config.checkpoint_delay * 1000
    timeout_sec = config.checkpoint_retries * config.checkpoint_delay
    cmd += ['--retry-delay-ms', str(retry_delay_ms), '--timeout-sec', str(timeout_sec)]
    cmd += target_zone.zone_args()
    target_zone.cluster.admin(cmd, debug_rgw=1)

def zonegroup_bucket_checkpoint(zonegroup_conns, bucket_name):
    for source_conn in zonegroup_conns.rw_zones:
        for target_conn in zonegroup_conns.zones:
            if source_conn.zone == target_conn.zone:
                continue
            log.debug('bucket checkpoint: source=%s target=%s bucket=%s', source_conn.zone.name, target_conn.zone.name, bucket_name)
            zone_bucket_checkpoint(target_conn.zone, source_conn.zone, bucket_name)
    for source_conn, target_conn in combinations(zonegroup_conns.zones, 2):
        if target_conn.zone.has_buckets():
            target_conn.check_bucket_eq(source_conn, bucket_name)

def get_oldest_incremental_change_not_applied_epoch(zone):
    cmd = ['sync', 'status'] + zone.zone_args()
    sync_status_output, retcode = zone.cluster.admin(cmd, check_retcode=False, read_only=True)
    if retcode != 0:
        # sync status failed for some reason, return epoch 0 to signal no progress
        return 0.0

    # extract the "data sync source:" section from the output
    data_sync_match = re.search(r"data sync source:.*", sync_status_output, re.DOTALL)
    if not data_sync_match:
        # no data sync section found; return epoch 0 to signal no progress
        return 0.0

    data_sync_section = data_sync_match.group(0)

    # 1) look for "oldest incremental change not applied" in the data sync section
    match = re.search(r"oldest incremental change not applied:\s*([0-9T:\.\+\-Z]+)", data_sync_section)
    if match:
        return datetime.strptime(match.group(1), "%Y-%m-%dT%H:%M:%S.%f%z").timestamp()

    # 2) if data is caught up with source, return None (no work pending)
    if "data is caught up with source" in data_sync_section:
        return None

    # 3) data sync section exists but neither marker found; return epoch 0
    #    so the caller knows data sync is not making progress
    return 0.0

def data_sync_making_progress(zone):
    oldest_inc_change = None
    result = False
    for _ in range(config.checkpoint_retries):
        new_reading = get_oldest_incremental_change_not_applied_epoch(zone)
        if new_reading is not None:
            if oldest_inc_change is None:
                oldest_inc_change = new_reading
            elif oldest_inc_change != new_reading:
                result = True
                oldest_inc_change = new_reading
                break
        time.sleep(config.checkpoint_delay)
    return result or oldest_inc_change is None

def set_master_zone(zone, period_args=None):
    zone.modify(zone.cluster, ['--master'])
    zonegroup = zone.zonegroup
    zonegroup.period.update(zone, period_args, commit=True)
    zonegroup.master_zone = zone
    log.info('Set master zone=%s, waiting %ds for reconfiguration..', zone.name, config.reconfigure_delay)
    time.sleep(config.reconfigure_delay)

def set_sync_from_all(zone, flag):
    s = 'true' if flag else 'false'
    zone.modify(zone.cluster, ['--sync-from-all={}'.format(s)])
    zonegroup = zone.zonegroup
    zonegroup.period.update(zone, commit=True)
    log.info('Set sync_from_all flag on zone %s to %s', zone.name, s)
    time.sleep(config.reconfigure_delay)

def set_redirect_zone(zone, redirect_zone):
    id_str = redirect_zone.id if redirect_zone else ''
    zone.modify(zone.cluster, ['--redirect-zone={}'.format(id_str)])
    zonegroup = zone.zonegroup
    zonegroup.period.update(zone, commit=True)
    log.info('Set redirect_zone zone %s to "%s"', zone.name, id_str)
    time.sleep(config.reconfigure_delay)

def enable_bucket_sync(zone, bucket_name):
    cmd = ['bucket', 'sync', 'enable', '--bucket', bucket_name] + zone.zone_args()
    zone.cluster.admin(cmd)

def disable_bucket_sync(zone, bucket_name):
    cmd = ['bucket', 'sync', 'disable', '--bucket', bucket_name] + zone.zone_args()
    zone.cluster.admin(cmd)

def check_buckets_sync_disabled(zonegroup, buckets):
    """ verify that no zone is actively (full or incremental) syncing the
    given buckets from any other zone, ie that bucket sync is disabled.
    this polls because it can take a few seconds for the disabled state to
    propagate via metadata sync """
    active_states = ('full-sync', 'incremental-sync')
    zones = zonegroup.zones
    for _ in range(config.checkpoint_retries):
        still_syncing = False
        for zone in zones:
            for source_zone in zones:
                if source_zone == zone:
                    continue
                for bucket_name in buckets:
                    state = get_bucket_sync_state(zone, source_zone, bucket_name)
                    if state in active_states:
                        still_syncing = True
                        break
                if still_syncing:
                    break
            if still_syncing:
                break
        if not still_syncing:
            return
        time.sleep(config.checkpoint_delay)
    assert False

def gen_bucket_name():
    global num_buckets

    num_buckets += 1
    return run_prefix + '-' + str(num_buckets)

def gen_role_name():
    global num_roles

    num_roles += 1
    return "roles" + '-' + run_prefix + '-' + str(num_roles)


def gen_topic_name():
    global num_topic

    num_topic += 1
    return "topic" + '-' + run_prefix + '-' + str(num_topic)

class ZonegroupConns:
    def __init__(self, zonegroup):
        self.zonegroup = zonegroup
        self.zones = []
        self.non_account_zones = []
        self.non_account_alt_zones = []
        self.ro_zones = []
        self.non_account_ro_zones = []
        self.non_account_alt_ro_zones = []
        self.rw_zones = []
        self.non_account_rw_zones = []
        self.non_account_alt_rw_zones = []
        self.master_zone = None

        for z in zonegroup.zones:
            log.debug('=== Debug get_conn for zone=%s ===', z.name)
            zone_conn = z.get_conn(user.credentials)
            non_account_zone_conn = z.get_conn(non_account_user.credentials)
            non_account_alt_zone_conn = z.get_conn(non_account_alt_user.credentials)
            self.zones.append(zone_conn)
            self.non_account_zones.append(non_account_zone_conn)
            self.non_account_alt_zones.append(non_account_alt_zone_conn)
            if z.is_read_only():
                self.ro_zones.append(zone_conn)
                self.non_account_ro_zones.append(non_account_zone_conn)
                self.non_account_alt_ro_zones.append(non_account_alt_zone_conn)
            else:
                self.rw_zones.append(zone_conn)
                self.non_account_rw_zones.append(non_account_zone_conn)
                self.non_account_alt_rw_zones.append(non_account_alt_zone_conn)

            if z == zonegroup.master_zone:
                self.master_zone = zone_conn

def check_all_buckets_exist(zone_conn, buckets):
    if not zone_conn.zone.has_buckets():
        return True

    for b in buckets:
        try:
            zone_conn.get_bucket(b)
        except ClientError as e:
            errcode = e.response['Error']['Code']
            if errcode in ['404', 'NoSuchBucket']:
                log.critical('zone %s does not contain bucket %s', zone_conn.zone.name, b)
            else:
                log.critical('zone %s unexpected error checking bucket %s: %s', zone_conn.zone.name, b, errcode)
            return False

    return True

def check_all_buckets_dont_exist(zone_conn, buckets):
    if not zone_conn.zone.has_buckets():
        return True

    remaining = []
    for b in buckets:
        try:
            zone_conn.get_bucket(b)
        except ClientError as e:
            errcode = e.response['Error']['Code']
            if errcode in ['404', 'NoSuchBucket']:
                continue
            log.critical('zone %s unexpected error checking bucket %s: %s', zone_conn.zone, b, errcode)
            return False
        log.critical('zone %s contains bucket %s', zone_conn.zone, b)
        remaining.append(b)

    return len(remaining) == 0


def get_topics(zone):
    """
    Get list of topics in cluster.
    """
    cmd = ['topic', 'list'] + zone.zone_args()
    topics_json, _ = zone.cluster.admin(cmd, read_only=True)
    return json.loads(topics_json)


def create_topic_per_zone(zonegroup_conns, topics_per_zone=1):
    topics = []
    zone_topic = []
    for zone in zonegroup_conns.rw_zones:
        for _ in range(topics_per_zone):
            topic_name = gen_topic_name()
            log.info('create topic zone=%s name=%s', zone.name, topic_name)
            attributes = {
                "push-endpoint": "http://kaboom:9999",
                "persistent": "true",
            }
            topic_arn = zone.create_topic(topic_name, attributes)
            topics.append(topic_arn)
            zone_topic.append((zone, topic_arn))

    return topics, zone_topic

def create_role_per_zone(zonegroup_conns, roles_per_zone = 1):
    roles = []
    zone_role = []
    for zone in zonegroup_conns.rw_zones:
        for i in range(roles_per_zone):
            role_name = gen_role_name()
            log.info('create role zone=%s name=%s', zone.name, role_name)
            policy_document = json.dumps({'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Principal': {'AWS': 'arn:aws:iam:::user/testuser'}, 'Action': ['sts:AssumeRole']}]})
            zone.iam_conn.create_role(RoleName=role_name, AssumeRolePolicyDocument=policy_document)
            roles.append(role_name)
            zone_role.append((zone, role_name))

    return roles, zone_role

def create_bucket_per_zone(zonegroup_conns, buckets_per_zone = 1):
    buckets = []
    zone_bucket = []
    for zone in zonegroup_conns.rw_zones:
        for i in range(buckets_per_zone):
            bucket_name = gen_bucket_name()
            log.info('create bucket zone=%s name=%s', zone.name, bucket_name)
            bucket = zone.create_bucket(bucket_name)
            buckets.append(bucket_name)
            zone_bucket.append((zone, bucket))

    return buckets, zone_bucket

def create_bucket_per_zone_in_realm():
    buckets = []
    zone_bucket = []
    for zonegroup in realm.current_period.zonegroups:
        zg_conn = ZonegroupConns(zonegroup)
        b, z = create_bucket_per_zone(zg_conn)
        buckets.extend(b)
        zone_bucket.extend(z)
    realm_meta_checkpoint(realm)
    return buckets, zone_bucket

def test_bucket_create():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    zonegroup_meta_checkpoint(zonegroup)

    buckets, _ = create_bucket_per_zone(zonegroup_conns)
    zonegroup_meta_checkpoint(zonegroup)

    for zone in zonegroup_conns.zones:
        assert check_all_buckets_exist(zone, buckets)

def test_bucket_create_with_tenant():

    ''' create a bucket from secondary zone under tenant namespace. check if it successfully syncs
        under the same namespace'''

    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    access_key = 'abcd'
    secret_key = 'efgh'
    tenant = 'testx'
    uid = 'test'

    # create s3 clients for tenant user
    tenant_secondary_conn = boto3.client(
        's3',
        endpoint_url=f'http://{secondary.zone.gateways[0].host}:{secondary.zone.gateways[0].port}',
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name='default'
    )

    tenant_primary_conn = boto3.client(
        's3',
        endpoint_url=f'http://{primary.zone.gateways[0].host}:{primary.zone.gateways[0].port}',
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name='default'
    )

    cmd = ['user', 'create', '--tenant', tenant, '--uid', uid, '--access-key', access_key, '--secret-key', secret_key, '--display-name', 'tenanted-user']
    primary.zone.cluster.admin(cmd)
    zonegroup_meta_checkpoint(zonegroup)
    try:
        bucket_name = 'tenanted-bucket'
        tenant_secondary_conn.create_bucket(Bucket=bucket_name)
        zonegroup_meta_checkpoint(zonegroup)
        tenant_primary_conn.head_bucket(Bucket=bucket_name)
        log.info("bucket exists in tenant namespace")

        try:
            primary.s3_client.head_bucket(Bucket=bucket_name)
            assert False, "Expected 404 error - bucket should not exist in default namespace"
        except ClientError as e:
            assert e.response['Error']['Code'] == '404'
        log.info("bucket does not exist in default user namespace")
    finally:
        cmd = ['user', 'rm', '--tenant', tenant, '--uid', uid, '--purge-data']
        primary.zone.cluster.admin(cmd)

def test_bucket_recreate():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    buckets, _ = create_bucket_per_zone(zonegroup_conns)
    zonegroup_meta_checkpoint(zonegroup)


    for zone in zonegroup_conns.zones:
        assert check_all_buckets_exist(zone, buckets)

    # recreate buckets on all zones, make sure they weren't removed
    for zone in zonegroup_conns.rw_zones:
        for bucket_name in buckets:
            bucket = zone.create_bucket(bucket_name)

    for zone in zonegroup_conns.zones:
        assert check_all_buckets_exist(zone, buckets)

    zonegroup_meta_checkpoint(zonegroup)

    for zone in zonegroup_conns.zones:
        assert check_all_buckets_exist(zone, buckets)

def test_bucket_remove():
    for zonegroup in realm.current_period.zonegroups:
        zonegroup_conns = ZonegroupConns(zonegroup)
        buckets, zone_buckets = create_bucket_per_zone(zonegroup_conns)
        zonegroup_meta_checkpoint(zonegroup)

        for zone in zonegroup_conns.zones:
            assert check_all_buckets_exist(zone, buckets)

        for zone, bucket in zone_buckets:
            zone.s3_client.delete_bucket(Bucket=bucket.name)

        zonegroup_meta_checkpoint(zonegroup)

        for zone in zonegroup_conns.zones:
            log.info("Checking zone=%s for deleted buckets", zone.name)
            result = check_all_buckets_dont_exist(zone, buckets)
            if not result:
                log.error("Zone %s still has buckets", zone.name)
            assert result

def test_bucket_remove_via_admin():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    # bucket removal via radosgw-admin from a secondary zone
    empty_bucket = gen_bucket_name()
    primary.create_bucket(empty_bucket)
    zonegroup_meta_checkpoint(zonegroup)

    for zone in zonegroup_conns.zones:
        assert check_all_buckets_exist(zone, [empty_bucket])

    secondary.zone.cluster.admin(
        ['bucket', 'rm', '--bucket', empty_bucket] + secondary.zone.zone_args())

    zonegroup_meta_checkpoint(zonegroup)

    for zone in zonegroup_conns.zones:
        assert check_all_buckets_dont_exist(zone, [empty_bucket])


def check_bucket_eq(zone_conn1, zone_conn2, bucket):
    if zone_conn2.zone.has_buckets():
        zone_conn2.check_bucket_eq(zone_conn1, bucket.name)

def check_role_eq(zone_conn1, zone_conn2, role_name):
    iam1 = zone_conn1.iam_conn
    iam2 = zone_conn2.iam_conn

    r1 = iam1.get_role(RoleName=role_name)
    r2 = iam2.get_role(RoleName=role_name)
    eq(r1['Role'], r2['Role'])

    # compare inline policies
    policies1 = iam1.get_paginator('list_role_policies').paginate(RoleName=role_name)
    policies2 = iam2.get_paginator('list_role_policies').paginate(RoleName=role_name)
    for p1, p2 in zip(policies1, policies2):
        eq(p1['PolicyNames'], p2['PolicyNames'])

    # compare managed policies
    policies1 = iam1.get_paginator('list_attached_role_policies').paginate(RoleName=role_name)
    policies2 = iam2.get_paginator('list_attached_role_policies').paginate(RoleName=role_name)
    for p1, p2 in zip(policies1, policies2):
        eq(p1['AttachedPolicies'], p2['AttachedPolicies'])

def check_roles_eq(zone_conn1, zone_conn2):
    iam1 = zone_conn1.iam_conn
    iam2 = zone_conn2.iam_conn

    roles1 = iam1.get_paginator('list_roles').paginate()
    roles2 = iam2.get_paginator('list_roles').paginate()
    for r1, r2 in zip(roles1, roles2):
        eq(r1['Roles'], r2['Roles'])

        for role in r1['Roles']:
            check_role_eq(zone_conn1, zone_conn2, role['RoleName'])

def check_user_eq(zone_conn1, zone_conn2, user_name):
    iam1 = zone_conn1.iam_conn
    iam2 = zone_conn2.iam_conn

    r1 = iam1.get_user(UserName=user_name)
    r2 = iam2.get_user(UserName=user_name)
    eq(r1['User'], r2['User'])

    # compare access keys
    keys1 = iam1.get_paginator('list_access_keys').paginate(UserName=user_name)
    keys2 = iam2.get_paginator('list_access_keys').paginate(UserName=user_name)
    for k1, k2 in zip(keys1, keys2):
        eq(k1['AccessKeyMetadata'], k2['AccessKeyMetadata'])

    # compare group memberships
    groups1 = iam1.get_paginator('list_groups_for_user').paginate(UserName=user_name)
    groups2 = iam2.get_paginator('list_groups_for_user').paginate(UserName=user_name)
    for g1, g2 in zip(groups1, groups2):
        eq(g1['Groups'], g2['Groups'])

    # compare inline policies
    policies1 = iam1.get_paginator('list_user_policies').paginate(UserName=user_name)
    policies2 = iam2.get_paginator('list_user_policies').paginate(UserName=user_name)
    for p1, p2 in zip(policies1, policies2):
        eq(p1['PolicyNames'], p2['PolicyNames'])

    # compare managed policies
    policies1 = iam1.get_paginator('list_attached_user_policies').paginate(UserName=user_name)
    policies2 = iam2.get_paginator('list_attached_user_policies').paginate(UserName=user_name)
    for p1, p2 in zip(policies1, policies2):
        eq(p1['AttachedPolicies'], p2['AttachedPolicies'])

def check_users_eq(zone_conn1, zone_conn2):
    iam1 = zone_conn1.iam_conn
    iam2 = zone_conn2.iam_conn

    users1 = iam1.get_paginator('list_users').paginate()
    users2 = iam2.get_paginator('list_users').paginate()
    for u1, u2 in zip(users1, users2):
        eq(u1['Users'], u2['Users'])

        for user in u1['Users']:
            check_user_eq(zone_conn1, zone_conn2, user['UserName'])

def check_group_eq(zone_conn1, zone_conn2, group_name):
    iam1 = zone_conn1.iam_conn
    iam2 = zone_conn2.iam_conn

    r1 = iam1.get_group(GroupName=group_name)
    r2 = iam2.get_group(GroupName=group_name)
    eq(r1['Group'], r2['Group'])

    # compare inline policies
    policies1 = iam1.get_paginator('list_group_policies').paginate(GroupName=group_name)
    policies2 = iam2.get_paginator('list_group_policies').paginate(GroupName=group_name)
    for p1, p2 in zip(policies1, policies2):
        eq(p1['PolicyNames'], p2['PolicyNames'])

    # compare managed policies
    policies1 = iam1.get_paginator('list_attached_group_policies').paginate(GroupName=group_name)
    policies2 = iam2.get_paginator('list_attached_group_policies').paginate(GroupName=group_name)
    for p1, p2 in zip(policies1, policies2):
        eq(p1['AttachedPolicies'], p2['AttachedPolicies'])

def check_groups_eq(zone_conn1, zone_conn2):
    iam1 = zone_conn1.iam_conn
    iam2 = zone_conn2.iam_conn

    groups1 = iam1.get_paginator('list_groups').paginate()
    groups2 = iam2.get_paginator('list_groups').paginate()
    for g1, g2 in zip(groups1, groups2):
        eq(g1['Groups'], g2['Groups'])

        for group in g1['Groups']:
            check_group_eq(zone_conn1, zone_conn2, group['GroupName'])

def check_oidc_provider_eq(zone_conn1, zone_conn2, arn):
    iam1 = zone_conn1.iam_conn
    iam2 = zone_conn2.iam_conn

    p1 = iam1.get_open_id_connect_provider(OpenIDConnectProviderArn=arn)
    p2 = iam2.get_open_id_connect_provider(OpenIDConnectProviderArn=arn)
    # Remove transport metadata
    p1.pop('ResponseMetadata', None)
    p2.pop('ResponseMetadata', None)
    eq(p1, p2)

def check_oidc_providers_eq(zone_conn1, zone_conn2):
    iam1 = zone_conn1.iam_conn
    iam2 = zone_conn2.iam_conn

    providers1 = iam1.list_open_id_connect_providers()['OpenIDConnectProviderList']
    providers2 = iam2.list_open_id_connect_providers()['OpenIDConnectProviderList']
    for p1, p2 in zip(providers1, providers2):
        eq(p1, p2)
        check_oidc_provider_eq(zone_conn1, zone_conn2, p1['Arn'])

def test_object_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns)

    objnames = ['myobj', '_myobj', ':', '&', '.', '..', '...', '.o', '.o.']
    content = 'asdasd'

    # upload objects
    for zone, bucket in zone_bucket:
        for objname in objnames:
            zone.s3_client.put_object(Bucket=bucket.name, Key=objname, Body=content)

    zonegroup_meta_checkpoint(zonegroup)

    for source_conn, bucket in zone_bucket:
        for target_conn in zonegroup_conns.zones:
            if source_conn.zone == target_conn.zone:
                continue

            zone_bucket_checkpoint(target_conn.zone, source_conn.zone, bucket.name)
            check_bucket_eq(source_conn, target_conn, bucket)

def test_object_delete():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns)

    objname = 'myobj'
    content = 'asdasd'

    # upload objects
    for zone, bucket in zone_bucket:
        zone.s3_client.put_object(Bucket=bucket.name, Key=objname, Body=content)

    zonegroup_meta_checkpoint(zonegroup)

    # check object exists
    for source_conn, bucket in zone_bucket:
        for target_conn in zonegroup_conns.zones:
            if source_conn.zone == target_conn.zone:
                continue

            zone_bucket_checkpoint(target_conn.zone, source_conn.zone, bucket.name)
            check_bucket_eq(source_conn, target_conn, bucket)

    # delete objects
    for source_conn, bucket in zone_bucket:
        source_conn.s3_client.delete_object(Bucket=bucket.name, Key=objname)
        
        for target_conn in zonegroup_conns.zones:
            if source_conn.zone == target_conn.zone:
                continue

            zone_bucket_checkpoint(target_conn.zone, source_conn.zone, bucket.name)
            check_bucket_eq(source_conn, target_conn, bucket)

def test_multi_object_delete():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns)

    objnames = [f'obj{i}' for i in range(1, 50)]
    content = 'asdasd'

    # upload objects
    for zone, bucket in zone_bucket:
        for objname in objnames:
            zone.s3_client.put_object(Bucket=bucket.name, Key=objname, Body=content)

    zonegroup_meta_checkpoint(zonegroup)

    # check objects exist
    for source_conn, bucket in zone_bucket:
        for target_conn in zonegroup_conns.zones:
            if source_conn.zone == target_conn.zone:
                continue

            zone_bucket_checkpoint(target_conn.zone, source_conn.zone, bucket.name)
            check_bucket_eq(source_conn, target_conn, bucket)

    # delete objects
    for source_conn, bucket in zone_bucket:
        objects = [{'Key': obj} for obj in objnames]
        source_conn.s3_client.delete_objects(
            Bucket=bucket.name,
            Delete={'Objects': objects}
        )
        
        for target_conn in zonegroup_conns.zones:
            if source_conn.zone == target_conn.zone:
                continue

            zone_bucket_checkpoint(target_conn.zone, source_conn.zone, bucket.name)
            check_bucket_eq(source_conn, target_conn, bucket)

def test_versioned_object_incremental_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns)

    # enable versioning
    for zone, bucket in zone_bucket:
        zone.s3_client.put_bucket_versioning(
            Bucket=bucket.name,
            VersioningConfiguration={'Status': 'Enabled'}
        )

    zonegroup_meta_checkpoint(zonegroup)

    # upload a dummy object to each bucket and wait for sync. this forces each
    # bucket to finish a full sync and switch to incremental
    for source_conn, bucket in zone_bucket:
        source_conn.s3_client.put_object(Bucket=bucket.name, Key='dummy', Body='')
        for target_conn in zonegroup_conns.zones:
            if source_conn.zone == target_conn.zone:
                continue
            zone_bucket_checkpoint(target_conn.zone, source_conn.zone, bucket.name)

    for _, bucket in zone_bucket:
        # create and delete multiple versions of an object from each zone
        for zone_conn in zonegroup_conns.rw_zones:
            obj = 'obj-' + zone_conn.name

            resp1 = zone_conn.s3_client.put_object(Bucket=bucket.name, Key=obj, Body='version1')
            version_id_1 = resp1['VersionId']
            log.debug('version1 id=%s', version_id_1)
            # don't delete version1 - this tests that the initial version
            # doesn't get squashed into later versions

            # create and delete the following object versions to test that
            # the operations don't race with each other during sync
            resp2 = zone_conn.s3_client.put_object(Bucket=bucket.name, Key=obj, Body='version2')
            version_id_2 = resp2['VersionId']
            log.debug('version2 id=%s', version_id_2)
            zone_conn.s3_client.delete_object(Bucket=bucket.name, Key=obj, VersionId=version_id_2)
            
            # Create and delete version3
            resp3 = zone_conn.s3_client.put_object(Bucket=bucket.name, Key=obj, Body='version3')
            version_id_3 = resp3['VersionId']
            log.debug('version3 id=%s', version_id_3)
            zone_conn.s3_client.delete_object(Bucket=bucket.name, Key=obj, VersionId=version_id_3)

    for _, bucket in zone_bucket:
        zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # update ACLs to test metadata-only entries
    for _, bucket in zone_bucket:
        for zone_conn in zonegroup_conns.rw_zones:
            obj = 'obj-' + zone_conn.name
            
            # get latest version
            response = zone_conn.s3_client.list_object_versions(
                Bucket=bucket.name,
                Prefix=obj,
                MaxKeys=1
            )
            if response.get('Versions'):
                latest = response['Versions'][0]
                zone_conn.s3_client.put_object_acl(
                    Bucket=bucket.name,
                    Key=obj,
                    VersionId=latest['VersionId'],
                    ACL='public-read'
                )

    for _, bucket in zone_bucket:
        zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

def _test_null_version_id_delete(delete_null_version):
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    zone = zonegroup_conns.rw_zones[0]

    # create a non-versioned bucket
    bucket = zone.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)
    obj = 'obj'

    # upload an initial object
    resp1 = zone.s3_client.put_object(Bucket=bucket.name, Key=obj, Body='')
    version_id_1 = resp1.get('VersionId', 'null')
    log.debug('created initial version id=%s', version_id_1)
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # enable versioning
    zone.s3_client.put_bucket_versioning(
        Bucket=bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    zonegroup_meta_checkpoint(zonegroup)

    # re-upload the object as a new version
    resp2 = zone.s3_client.put_object(Bucket=bucket.name, Key=obj, Body='')
    version_id_2 = resp2['VersionId']
    log.debug('created new version id=%s', version_id_2)
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # delete null version
    response = delete_null_version(zone.s3_client, bucket.name, obj)
    assert not response.get('Errors'), response
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # delete version 2
    zone.s3_client.delete_object(Bucket=bucket.name, Key=obj, VersionId=version_id_2)

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

def test_null_version_id_delete():
    _test_null_version_id_delete(
        lambda client, bucket_name, key: client.delete_object(
            Bucket=bucket_name, Key=key, VersionId='null'))

def test_null_version_id_multi_delete():
    _test_null_version_id_delete(
        lambda client, bucket_name, key: client.delete_objects(
            Bucket=bucket_name,
            Delete={'Objects': [{'Key': key, 'VersionId': 'null'}]}))

def test_concurrent_versioned_object_incremental_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    zone = zonegroup_conns.rw_zones[0]

    # create a versioned bucket
    bucket = zone.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    
    zone.s3_client.put_bucket_versioning(
        Bucket=bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )

    zonegroup_meta_checkpoint(zonegroup)

    # upload a dummy object and wait for sync
    zone.s3_client.put_object(Bucket=bucket.name, Key='dummy', Body='')
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # create several concurrent versions on each zone
    obj = 'obj'
    for i in range(10):
        for zone_conn in zonegroup_conns.rw_zones:
            resp = zone_conn.s3_client.put_object(Bucket=bucket.name, Key=obj, Body='version1')
            log.debug('zone=%s version=%s', zone_conn.zone.name, resp['VersionId'])

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)
    zonegroup_data_checkpoint(zonegroup_conns)

def test_version_suspended_incremental_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    zone = zonegroup_conns.rw_zones[0]

    # create a non-versioned bucket
    bucket = zone.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # upload an initial object
    resp1 = zone.s3_client.put_object(Bucket=bucket.name, Key='obj', Body='')
    log.debug('created initial version id=%s', resp1.get('VersionId', 'null'))
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # enable versioning
    zone.s3_client.put_bucket_versioning(
        Bucket=bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    zonegroup_meta_checkpoint(zonegroup)

    # re-upload the object as a new version
    resp2 = zone.s3_client.put_object(Bucket=bucket.name, Key='obj', Body='')
    log.debug('created new version id=%s', resp2['VersionId'])
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # suspend versioning
    zone.s3_client.put_bucket_versioning(
        Bucket=bucket.name,
        VersioningConfiguration={'Status': 'Suspended'}
    )
    zonegroup_meta_checkpoint(zonegroup)

    # re-upload the object as a 'null' version
    resp3 = zone.s3_client.put_object(Bucket=bucket.name, Key='obj', Body='')
    log.debug('created null version id=%s', resp3.get('VersionId', 'null'))
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

def test_delete_marker_full_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns)

    # enable versioning
    for zone, bucket in zone_bucket:
        zone.s3_client.put_bucket_versioning(
            Bucket=bucket.name,
            VersioningConfiguration={'Status': 'Enabled'}
        )
    zonegroup_meta_checkpoint(zonegroup)

    for zone, bucket in zone_bucket:
        # upload an initial object
        zone.s3_client.put_object(Bucket=bucket.name, Key='obj', Body='')

        # create delete markers
        zone.s3_client.delete_object(Bucket=bucket.name, Key='obj')
        zone.s3_client.delete_object(Bucket=bucket.name, Key='obj')
        zone.s3_client.delete_object(Bucket=bucket.name, Key='obj')

    # wait for full sync
    for _, bucket in zone_bucket:
        zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

def test_suspended_delete_marker_full_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns)

    # enable/suspend versioning
    for zone, bucket in zone_bucket:
        zone.s3_client.put_bucket_versioning(
            Bucket=bucket.name,
            VersioningConfiguration={'Status': 'Enabled'}
        )
        zone.s3_client.put_bucket_versioning(
            Bucket=bucket.name,
            VersioningConfiguration={'Status': 'Suspended'}
        )
    zonegroup_meta_checkpoint(zonegroup)

    for zone, bucket in zone_bucket:
        # upload an initial object
        zone.s3_client.put_object(Bucket=bucket.name, Key='obj', Body='')

        # create delete markers
        zone.s3_client.delete_object(Bucket=bucket.name, Key='obj')
        zone.s3_client.delete_object(Bucket=bucket.name, Key='obj')
        zone.s3_client.delete_object(Bucket=bucket.name, Key='obj')

    # wait for full sync
    for _, bucket in zone_bucket:
        zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

def test_concurrent_delete_markers_incremental_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    zone = zonegroup_conns.rw_zones[0]

    # create a versioned bucket
    bucket = zone.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    
    zone.s3_client.put_bucket_versioning(
        Bucket=bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )

    zonegroup_meta_checkpoint(zonegroup)

    obj = 'obj'

    # upload a dummy object and wait for sync
    zone.s3_client.put_object(Bucket=bucket.name, Key=obj, Body='')
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # create several concurrent delete markers on each zone
    for i in range(2):
        for zone_conn in zonegroup_conns.rw_zones:
            zone_conn.s3_client.delete_object(Bucket=bucket.name, Key=obj)

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

def test_suspended_delete_marker_incremental_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    zone = zonegroup_conns.rw_zones[0]

    # create a versioned bucket
    bucket = zone.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    
    zone.s3_client.put_bucket_versioning(
        Bucket=bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    zone.s3_client.put_bucket_versioning(
        Bucket=bucket.name,
        VersioningConfiguration={'Status': 'Suspended'}
    )

    zonegroup_meta_checkpoint(zonegroup)

    obj = 'obj'

    # upload a dummy object and wait for sync
    zone.s3_client.put_object(Bucket=bucket.name, Key=obj, Body='')
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # create a delete marker on source zone
    zone.s3_client.delete_object(Bucket=bucket.name, Key=obj)

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

def test_bucket_versioning():
    buckets, zone_bucket = create_bucket_per_zone_in_realm()
    for zone, bucket in zone_bucket:
        zone.s3_client.put_bucket_versioning(
            Bucket=bucket.name,
            VersioningConfiguration={'Status': 'Enabled'}
        )
        response = zone.s3_client.get_bucket_versioning(Bucket=bucket.name)
        assert response.get('Status') == 'Enabled'

def test_bucket_acl():
    buckets, zone_bucket = create_bucket_per_zone_in_realm()
    for zone, bucket in zone_bucket:
        acl = zone.s3_client.get_bucket_acl(Bucket=bucket.name)
        assert len(acl['Grants']) == 1  # single grant on owner
        
        zone.s3_client.put_bucket_acl(Bucket=bucket.name, ACL='public-read')
        
        acl = zone.s3_client.get_bucket_acl(Bucket=bucket.name)
        assert len(acl['Grants']) == 2  # new grant on AllUsers

def test_bucket_cors():
    buckets, zone_bucket = create_bucket_per_zone_in_realm()
    for zone, bucket in zone_bucket:
        cors_cfg = {
            'CORSRules': [{
                'AllowedMethods': ['DELETE'],
                'AllowedOrigins': ['https://www.example.com'],
                'AllowedHeaders': ['*'],
                'MaxAgeSeconds': 3000
            }]
        }
        zone.s3_client.put_bucket_cors(Bucket=bucket.name, CORSConfiguration=cors_cfg)
        
        response = zone.s3_client.get_bucket_cors(Bucket=bucket.name)
        assert response['CORSRules'] == cors_cfg['CORSRules']

def test_bucket_delete_notempty():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns)
    zonegroup_meta_checkpoint(zonegroup)

    for zone_conn, bucket in zone_bucket:
        # upload an object to each bucket on its own zone
        zone_conn.s3_client.put_object(Bucket=bucket.name, Key='foo', Body='bar')
        
        # attempt to delete the bucket before this object can sync
        try:
            zone_conn.s3_client.delete_bucket(Bucket=bucket.name)
        except ClientError as e:
            assert e.response['Error']['Code'] == 'BucketNotEmpty'
            continue
        assert False  # expected BucketNotEmpty

    # assert that each bucket still exists on the master
    for _, bucket in zone_bucket:
        zonegroup_conns.master_zone.s3_client.head_bucket(Bucket=bucket.name)

def test_multi_period_incremental_sync():
    zonegroup = realm.master_zonegroup()
    if len(zonegroup.zones) < 3:
        raise SkipTest("test_multi_period_incremental_sync skipped. Requires 3 or more zones in master zonegroup.")

    # periods to include in mdlog comparison
    mdlog_periods = [realm.current_period.id]

    # create a bucket in each zone
    zonegroup_conns = ZonegroupConns(zonegroup)
    buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns)

    zonegroup_meta_checkpoint(zonegroup)

    z1, z2, z3 = zonegroup.zones[0:3]
    assert(z1 == zonegroup.master_zone)

    # kill zone 3 gateways to freeze sync status to incremental in first period
    z3.stop()

    # change master to zone 2 -> period 2
    set_master_zone(z2)
    mdlog_periods += [realm.current_period.id]

    for zone_conn, _ in zone_bucket:
        if zone_conn.zone == z3:
            continue
        bucket_name = gen_bucket_name()
        log.info('create bucket zone=%s name=%s', zone_conn.name, bucket_name)
        zone_conn.s3_client.create_bucket(Bucket=bucket_name)
        buckets.append(bucket_name)

    # wait for zone 1 to sync
    zone_meta_checkpoint(z1)

    # change master back to zone 1 -> period 3
    set_master_zone(z1)
    mdlog_periods += [realm.current_period.id]

    for zone_conn, _ in zone_bucket:
        if zone_conn.zone == z3:
            continue
        bucket_name = gen_bucket_name()
        log.info('create bucket zone=%s name=%s', zone_conn.name, bucket_name)
        zone_conn.s3_client.create_bucket(Bucket=bucket_name)
        buckets.append(bucket_name)

    # restart zone 3 gateway and wait for sync
    z3.start()
    zonegroup_meta_checkpoint(zonegroup)

    # verify that we end up with the same objects
    for bucket_name in buckets:
        for source_conn, _ in zone_bucket:
            for target_conn in zonegroup_conns.zones:
                if source_conn.zone == target_conn.zone:
                    continue
                if target_conn.zone.has_buckets():
                    target_conn.check_bucket_eq(source_conn, bucket_name)

    # verify that mdlogs are not empty and match for each period
    for period in mdlog_periods:
        master_mdlog = mdlog_list(z1, period)
        assert len(master_mdlog) > 0
        for zone in zonegroup.zones:
            if zone == z1:
                continue
            mdlog = mdlog_list(zone, period)
            assert len(mdlog) == len(master_mdlog)

    # autotrim mdlogs for master zone
    mdlog_autotrim(z1)

    # autotrim mdlogs for peers
    for zone in zonegroup.zones:
        if zone == z1:
            continue
        mdlog_autotrim(zone)

    # verify that mdlogs are empty for each period
    for period in mdlog_periods:
        for zone in zonegroup.zones:
            mdlog = mdlog_list(zone, period)
            assert len(mdlog) == 0

def test_failover_failback():
    zonegroup = realm.master_zonegroup()
    if len(zonegroup.zones) < 2:
        raise SkipTest("test_failover_failback requires 2 or more zones")

    orig = zonegroup.master_zone
    zonegroup_conns = ZonegroupConns(zonegroup)
    orig_conn = next(z for z in zonegroup_conns.rw_zones if z.zone == orig)
    secondary_conn = next(z for z in zonegroup_conns.rw_zones if z.zone != orig)
    secondary = secondary_conn.zone
    buckets = []

    def create_and_put(zone_conn, key, body):
        bucket_name = gen_bucket_name()
        log.info('create bucket zone=%s name=%s', zone_conn.name, bucket_name)
        zone_conn.create_bucket(bucket_name)
        zone_conn.s3_client.put_object(Bucket=bucket_name, Key=key, Body=body)
        buckets.append(bucket_name)

    def checkpoint_buckets():
        zonegroup_meta_checkpoint(zonegroup)
        for bucket_name in buckets:
            zonegroup_bucket_checkpoint(zonegroup_conns, bucket_name)

    try:
        zonegroup_meta_checkpoint(zonegroup)

        create_and_put(orig_conn, 'before-failover', 'before')
        checkpoint_buckets()

        set_master_zone(secondary, ['--yes-i-really-mean-it'])
        create_and_put(secondary_conn, 'after-failover', 'during')
        zone_meta_checkpoint(orig)
        checkpoint_buckets()

        set_master_zone(orig, ['--yes-i-really-mean-it'])
        create_and_put(orig_conn, 'after-failback', 'after')
        checkpoint_buckets()
    finally:
        if zonegroup.master_zone != orig:
            log.info('restoring original master zone=%s', orig.name)
            set_master_zone(orig, ['--yes-i-really-mean-it'])

def test_datalog_autotrim():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns)

    # upload an object to each zone to generate a datalog entry
    for zone, bucket in zone_bucket:
        zone.s3_client.put_object(Bucket=bucket.name, Key='key', Body='body')

    # wait for metadata and data sync to catch up
    zonegroup_meta_checkpoint(zonegroup)
    zonegroup_data_checkpoint(zonegroup_conns)
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)
    time.sleep(config.checkpoint_delay)
    zonegroup_data_checkpoint(zonegroup_conns)

    # trim each datalog
    for zone, _ in zone_bucket:
        # read max markers for each shard
        status = datalog_status(zone.zone)

        datalog_autotrim(zone.zone)

        for shard_id, shard_status in enumerate(status):
            try:
                before_trim = dateutil.parser.isoparse(shard_status['last_update'])
            except: # empty timestamps look like "0.000000" and will fail here
                continue
            entries = datalog_list(zone.zone, ['--shard-id', str(shard_id), '--max-entries', '1'])
            if not len(entries):
                continue
            after_trim = dateutil.parser.isoparse(entries[0]['timestamp'])
            assert before_trim < after_trim, "any datalog entries must be newer than trim"

def test_multi_zone_redirect():
    zonegroup = realm.master_zonegroup()
    if len(zonegroup.rw_zones) < 2:
        raise SkipTest("test_multi_zone_redirect skipped. Requires 2 or more zones in master zonegroup.")

    zonegroup_conns = ZonegroupConns(zonegroup)
    (zc1, zc2) = zonegroup_conns.rw_zones[0:2]
    z1, z2 = (zc1.zone, zc2.zone)

    set_sync_from_all(z2, False)

    bucket_name = gen_bucket_name()
    log.info('create bucket zone=%s name=%s', z1.name, bucket_name)
    zc1.s3_client.create_bucket(Bucket=bucket_name)
    
    obj = 'testredirect'
    data = 'A' * 512
    zc1.s3_client.put_object(Bucket=bucket_name, Key=obj, Body=data)

    zonegroup_meta_checkpoint(zonegroup)

    try:
        # try to read object from second zone (should fail)
        try:
            zc2.s3_client.get_object(Bucket=bucket_name, Key=obj)
            assert False, "Expected NoSuchKey error"
        except ClientError as e:
            assert e.response['Error']['Code'] == 'NoSuchKey'

        set_redirect_zone(z2, z1)

        # verify redirect is configured by checking for 301 response
        try:
            zc2.s3_client.get_object(Bucket=bucket_name, Key=obj)
            assert False, "expected 301 error (boto3 doesn't follow redirects \
                        https://github.com/boto/botocore/issues/2571)"
        except ClientError as e:
            assert e.response['Error']['Code'] == '301', \
                f"Expected 301 but got {e.response['Error']['Code']}"

    finally:
        set_sync_from_all(z2, True)
        set_redirect_zone(z2, None)

def test_zonegroup_remove():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    if len(zonegroup.zones) < 2:
        raise SkipTest("test_zonegroup_remove skipped. Requires 2 or more zones in master zonegroup.")

    zonegroup_meta_checkpoint(zonegroup)
    z1, z2 = zonegroup.zones[0:2]
    c1, c2 = (z1.cluster, z2.cluster)

    # get admin credentials out of existing zone
    system_key = z1.data['system_key']
    admin_creds = Credentials(system_key['access_key'], system_key['secret_key'])

    # create a new zone in zonegroup on c2 and commit
    zone = Zone('remove', zonegroup, c2)
    zone.create(c2, admin_creds.credential_args())
    zonegroup.zones.append(zone)
    zonegroup.period.update(zone, commit=True)

    zonegroup.remove(c1, zone)

    # another 'zonegroup remove' should fail with ENOENT
    _, retcode = zonegroup.remove(c1, zone, check_retcode=False)
    assert(retcode == 2) # ENOENT

    # delete the new zone
    zone.delete(c2)

    # validate the resulting period
    zonegroup.period.update(z1, commit=True)


def test_zg_master_zone_delete():

    master_zg = realm.master_zonegroup()
    master_zone = master_zg.master_zone

    assert(len(master_zg.zones) >= 1)
    master_cluster = master_zg.zones[0].cluster

    rm_zg = ZoneGroup('remove_zg')
    rm_zg.create(master_cluster)

    rm_zone = Zone('remove', rm_zg, master_cluster)
    rm_zone.create(master_cluster)
    master_zg.period.update(master_zone, commit=True)


    rm_zone.delete(master_cluster)
    # Period update: This should now fail as the zone will be the master zone
    # in that zg
    _, retcode = master_zg.period.update(master_zone, check_retcode=False)
    assert(retcode == errno.EINVAL)

    # Proceed to delete the zonegroup as well, previous period now does not
    # contain a dangling master_zone, this must succeed
    rm_zg.delete(master_cluster)
    master_zg.period.update(master_zone, commit=True)

def test_zonegroup_rename():
    master_zg = realm.master_zonegroup()
    master_zone = master_zg.master_zone
    master_cluster = master_zone.cluster

    old_name = 'rename_test_zg'
    new_name = 'rename_test_zg_renamed'

    # create a temporary zonegroup with a zone and commit the period
    test_zg = ZoneGroup(old_name, master_zg.period)
    test_zg.create(master_cluster)
    test_zone = Zone('rename_test_zone', test_zg, master_cluster)
    test_zone.create(master_cluster)
    master_zg.period.update(master_zone, commit=True)

    realm_meta_checkpoint(realm)

    # rename the zonegroup on the master and commit the updated period
    r = test_zg.rename(master_cluster, new_name)
    assert r == 0, "zonegroup rename failed with %d" % r
    master_zg.period.update(master_zone, commit=True)

    realm_meta_checkpoint(realm)

    time.sleep(config.reconfigure_delay)

    # verify on each zone:
    new_zg = ZoneGroup(new_name, master_zg.period)
    old_zg = ZoneGroup(old_name, master_zg.period)
    for zone in master_zg.zones:
        for _ in range(config.checkpoint_retries):
            _, r = new_zg.get(zone.cluster, check_retcode=False)
            if r == 0:
                break
            time.sleep(config.checkpoint_delay)
        assert r == 0, \
            "new zonegroup name '%s' not found on zone %s" % (new_name, zone.name)

        for _ in range(config.checkpoint_retries):
            _, r = old_zg.get(zone.cluster, check_retcode=False)
            if r == errno.ENOENT:
                break
            time.sleep(config.checkpoint_delay)
        assert r == errno.ENOENT, \
            "old zonegroup name '%s' still present on zone %s (r=%d)" % (old_name, zone.name, r)

    # clean up
    test_zone.delete(master_cluster)
    test_zg.delete(master_cluster)
    master_zg.period.update(master_zone, commit=True)
    time.sleep(config.reconfigure_delay)

def test_set_bucket_website():
    buckets, zone_bucket = create_bucket_per_zone_in_realm()
    for zone, bucket in zone_bucket:
        website_cfg = {
            'IndexDocument': {'Suffix': 'index.html'},
            'ErrorDocument': {'Key': 'error.html'}
        }
        try:
            zone.s3_client.put_bucket_website(
                Bucket=bucket.name,
                WebsiteConfiguration=website_cfg
            )
        except ClientError as e:
            if e.response['Error']['Code'] == 'MethodNotAllowed':
                raise SkipTest("test_set_bucket_website skipped. Requires rgw_enable_static_website = 1.")
        
        response = zone.s3_client.get_bucket_website(Bucket=bucket.name)
        assert response['IndexDocument']['Suffix'] == 'index.html'
        assert response['ErrorDocument']['Key'] == 'error.html'

def test_set_bucket_policy():
    policy = '''{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": "*"
  }]
}'''
    buckets, zone_bucket = create_bucket_per_zone_in_realm()
    for zone, bucket in zone_bucket:
        zone.s3_client.put_bucket_policy(Bucket=bucket.name, Policy=policy)
        response = zone.s3_client.get_bucket_policy(Bucket=bucket.name)
        assert response['Policy'] == policy

@attr('bucket_sync_disable')
def test_bucket_sync_disable():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns)
    zonegroup_meta_checkpoint(zonegroup)

    for bucket_name in buckets:
        disable_bucket_sync(realm.meta_master_zone(), bucket_name)
    zonegroup_meta_checkpoint(zonegroup)

    check_buckets_sync_disabled(zonegroup, buckets)

    zonegroup_data_checkpoint(zonegroup_conns)

@attr('bucket_sync_disable')
def test_bucket_sync_enable_right_after_disable():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns)

    objnames = ['obj1', 'obj2', 'obj3', 'obj4']
    content = 'asdasd'

    for zone, bucket in zone_bucket:
        for objname in objnames:
            zone.s3_client.put_object(Bucket=bucket.name, Key=objname, Body=content)

    zonegroup_meta_checkpoint(zonegroup)

    for bucket_name in buckets:
        zonegroup_bucket_checkpoint(zonegroup_conns, bucket_name)

    for bucket_name in buckets:
        disable_bucket_sync(realm.meta_master_zone(), bucket_name)
        enable_bucket_sync(realm.meta_master_zone(), bucket_name)

    objnames_2 = ['obj5', 'obj6', 'obj7', 'obj8']

    for zone, bucket in zone_bucket:
        for objname in objnames_2:
            zone.s3_client.put_object(Bucket=bucket.name, Key=objname, Body=content)

    for bucket_name in buckets:
        zonegroup_bucket_checkpoint(zonegroup_conns, bucket_name)

    zonegroup_data_checkpoint(zonegroup_conns)

@attr('bucket_sync_disable')
def test_bucket_sync_disable_enable():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns)

    objnames = ['obj1', 'obj2', 'obj3', 'obj4']
    content = 'asdasd'

    for zone, bucket in zone_bucket:
        for objname in objnames:
            zone.s3_client.put_object(Bucket=bucket.name, Key=objname, Body=content)

    zonegroup_meta_checkpoint(zonegroup)

    for bucket_name in buckets:
        zonegroup_bucket_checkpoint(zonegroup_conns, bucket_name)

    for bucket_name in buckets:
        disable_bucket_sync(realm.meta_master_zone(), bucket_name)

    zonegroup_meta_checkpoint(zonegroup)

    objnames_2 = ['obj5', 'obj6', 'obj7', 'obj8']

    for zone, bucket in zone_bucket:
        for objname in objnames_2:
            zone.s3_client.put_object(Bucket=bucket.name, Key=objname, Body=content)

    for bucket_name in buckets:
        enable_bucket_sync(realm.meta_master_zone(), bucket_name)

    for bucket_name in buckets:
        zonegroup_bucket_checkpoint(zonegroup_conns, bucket_name)

    zonegroup_data_checkpoint(zonegroup_conns)

@attr('bucket_sync_disable')
def test_versioned_bucket_sync_disable_enable_object_delete():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    # create a bucket
    bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # enable versioning
    primary.s3_client.put_bucket_versioning(
        Bucket=bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    zonegroup_meta_checkpoint(zonegroup)

    obj = 'obj'

    # upload an initial object
    resp1 = primary.s3_client.put_object(Bucket=bucket.name, Key=obj, Body='')
    version_id_1 = resp1.get('VersionId', 'null')
    log.debug('created initial version id=%s', version_id_1)
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # upload the second version
    resp2 = primary.s3_client.put_object(Bucket=bucket.name, Key=obj, Body='')
    version_id_2 = resp2['VersionId']
    log.debug('created new version id=%s', version_id_2)
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # upload the third version
    resp3 = primary.s3_client.put_object(Bucket=bucket.name, Key=obj, Body='')
    version_id_3 = resp3['VersionId']
    log.debug('created new version id=%s', version_id_3)
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # test deleting the non-head from the secondary

    log.debug(f"Disabling bucket sync for bucket:{bucket.name}")
    disable_bucket_sync(realm.meta_master_zone(), bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # upload the fourth version - do this before the following object delete
    # so it has a slightly smaller epoch
    resp4 = primary.s3_client.put_object(Bucket=bucket.name, Key=obj, Body='')
    version_id_4 = resp4['VersionId']
    log.debug('created new version id=%s', version_id_4)

    # Delete the second object version
    cmd = ['object', 'rm', '--bucket', bucket.name, '--object', obj, '--object-version', version_id_2]
    secondary.zone.cluster.admin(cmd + secondary.zone.zone_args())

    log.debug(f"Enabling bucket sync for bucket:{bucket.name}")
    enable_bucket_sync(realm.meta_master_zone(), bucket.name)

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # test deleting the head from the secondary

    log.debug(f"Disabling bucket sync for bucket:{bucket.name}")
    disable_bucket_sync(realm.meta_master_zone(), bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # Delete the fourth object version
    cmd = ['object', 'rm', '--bucket', bucket.name, '--object', obj, '--object-version', version_id_4]
    secondary.zone.cluster.admin(cmd + secondary.zone.zone_args())

    log.debug(f"Enabling bucket sync for bucket:{bucket.name}")
    enable_bucket_sync(realm.meta_master_zone(), bucket.name)

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # test deleting everything from the secondary

    log.debug(f"Disabling bucket sync for bucket:{bucket.name}")
    disable_bucket_sync(realm.meta_master_zone(), bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # Delete all object versions
    cmd = ['object', 'rm', '--bucket', bucket.name, '--object', obj, '--object-version', version_id_1]
    secondary.zone.cluster.admin(cmd + secondary.zone.zone_args())
    cmd = ['object', 'rm', '--bucket', bucket.name, '--object', obj, '--object-version', version_id_2]
    secondary.zone.cluster.admin(cmd + secondary.zone.zone_args())
    cmd = ['object', 'rm', '--bucket', bucket.name, '--object', obj, '--object-version', version_id_3]
    secondary.zone.cluster.admin(cmd + secondary.zone.zone_args())
    cmd = ['object', 'rm', '--bucket', bucket.name, '--object', obj, '--object-version', version_id_4]
    secondary.zone.cluster.admin(cmd + secondary.zone.zone_args())

    log.debug(f"Enabling bucket sync for bucket:{bucket.name}")
    enable_bucket_sync(realm.meta_master_zone(), bucket.name)

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

@attr('bucket_sync_disable')
def test_versioned_bucket_full_sync_null_version():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    # create a non-versioned bucket
    bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # upload the null versions
    for obj in ('obj', 'nullonly'):
        primary.s3_client.put_object(Bucket=bucket.name, Key=obj, Body='null')

    # enable versioning
    primary.s3_client.put_bucket_versioning(
        Bucket=bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    zonegroup_meta_checkpoint(zonegroup)

    # 'obj' gets a newer version, 'nullonly' keeps only its null version
    version_id = primary.s3_client.put_object(Bucket=bucket.name, Key='obj', Body='v1')['VersionId']
    resp = primary.s3_client.put_object(Bucket=bucket.name, Key='nullonly', Body='v1')
    primary.s3_client.delete_object(Bucket=bucket.name, Key='nullonly', VersionId=resp['VersionId'])
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # remove the null versions from the secondary only, so full sync restores
    # them: 'obj' under a head that only holds the olh, 'nullonly' without a head
    log.debug(f"Disabling bucket sync for bucket:{bucket.name}")
    disable_bucket_sync(realm.meta_master_zone(), bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    for obj in ('obj', 'nullonly'):
        cmd = ['object', 'rm', '--bucket', bucket.name, '--object', obj, '--object-version', 'null']
        secondary.zone.cluster.admin(cmd + secondary.zone.zone_args())

    log.debug(f"Enabling bucket sync for bucket:{bucket.name}")
    enable_bucket_sync(realm.meta_master_zone(), bucket.name)

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    def secondary_versions(key):
        resp = secondary.s3_client.list_object_versions(Bucket=bucket.name, Prefix=key)
        return sorted((v['VersionId'], v['IsLatest'])
                      for v in resp.get('Versions', []) if v['Key'] == key)

    for obj in ('obj', 'nullonly'):
        resp = secondary.s3_client.get_object(Bucket=bucket.name, Key=obj, VersionId='null')
        assert resp['Body'].read() == b'null'
    assert secondary_versions('obj') == sorted([('null', False), (version_id, True)])
    assert secondary_versions('nullonly') == [('null', True)]

    # deleting the null versions removes them from the secondary as well, and
    # the newer version of 'obj' stays current
    for obj in ('obj', 'nullonly'):
        primary.s3_client.delete_object(Bucket=bucket.name, Key=obj, VersionId='null')

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    assert secondary_versions('obj') == [(version_id, True)]
    assert secondary_versions('nullonly') == []

def test_multipart_object_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns)

    zone, bucket = zone_bucket[0]

    # initiate a multipart upload
    key_name = 'MULTIPART'
    response = zone.s3_client.create_multipart_upload(Bucket=bucket.name, Key=key_name)
    upload_id = response['UploadId']
    
    part_size = 5 * 1024 * 1024  # 5M min part size
    parts = []
    
    for part_num, char in enumerate(['a', 'b', 'c', 'd'], start=1):
        part_response = zone.s3_client.upload_part(
            Bucket=bucket.name,
            Key=key_name,
            PartNumber=part_num,
            UploadId=upload_id,
            Body=char * part_size
        )
        parts.append({'PartNumber': part_num, 'ETag': part_response['ETag']})
    
    zone.s3_client.complete_multipart_upload(
        Bucket=bucket.name,
        Key=key_name,
        UploadId=upload_id,
        MultipartUpload={'Parts': parts}
    )

    zonegroup_meta_checkpoint(zonegroup)
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

def test_encrypted_object_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    if len(zonegroup.rw_zones) < 2:
        raise SkipTest("test_encrypted_object_sync skipped. Requires 2 or more zones in master zonegroup.")

    (zone1, zone2) = zonegroup_conns.rw_zones[0:2]

    bucket_name = gen_bucket_name()
    log.info('create bucket zone=%s name=%s', zone1.name, bucket_name)
    zone1.s3_client.create_bucket(Bucket=bucket_name)

    data = 'A' * 512
    
    # upload an object with sse-c encryption
    zone1.s3_client.put_object(
        Bucket=bucket_name,
        Key='testobj-sse-c',
        Body=data,
        SSECustomerAlgorithm='AES256',
        SSECustomerKey='pO3upElrwuEXSoFwCfnZPdSsmt/xWeFa0N9KgDijwVs=',
        SSECustomerKeyMD5='DWygnHRtgiJ77HCm+1rvHw=='
    )

    # upload an object with sse-kms encryption
    zone1.s3_client.put_object(
        Bucket=bucket_name,
        Key='testobj-sse-kms',
        Body=data,
        ServerSideEncryption='aws:kms',
        SSEKMSKeyId='testkey-1'
    )

    zonegroup_meta_checkpoint(zonegroup)
    zone_bucket_checkpoint(zone2.zone, zone1.zone, bucket_name)

    # read the encrypted objects from the second zone
    response = zone2.s3_client.get_object(
        Bucket=bucket_name,
        Key='testobj-sse-c',
        SSECustomerAlgorithm='AES256',
        SSECustomerKey='pO3upElrwuEXSoFwCfnZPdSsmt/xWeFa0N9KgDijwVs=',
        SSECustomerKeyMD5='DWygnHRtgiJ77HCm+1rvHw=='
    )
    eq(data, response['Body'].read().decode('ascii'))

    response = zone2.s3_client.get_object(Bucket=bucket_name, Key='testobj-sse-kms')
    eq(data, response['Body'].read().decode('ascii'))

@attr('bucket_trim')
def test_bucket_index_log_trim():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    zone = zonegroup_conns.rw_zones[0]

    # create a test bucket, upload some objects, and wait for sync
    def make_test_bucket():
        name = gen_bucket_name()
        log.info('create bucket zone=%s name=%s', zone.name, name)
        bucket = zone.create_bucket(name)
        for objname in ('a', 'b', 'c', 'd'):
            zone.s3_client.put_object(Bucket=bucket.name, Key=objname, Body='foo')
        zonegroup_meta_checkpoint(zonegroup)
        zonegroup_bucket_checkpoint(zonegroup_conns, name)
        return bucket

    # create a 'cold' bucket
    cold_bucket = make_test_bucket()

    # trim with max-buckets=0 to clear counters for cold bucket. this should
    # prevent it from being considered 'active' by the next autotrim
    bilog_autotrim(zone.zone, [
        '--rgw-sync-log-trim-max-buckets', '0',
    ])

    # create an 'active' bucket
    active_bucket = make_test_bucket()

    # trim with max-buckets=1 min-cold-buckets=0 to trim active bucket only
    bilog_autotrim(zone.zone, [
        '--rgw-sync-log-trim-max-buckets', '1',
        '--rgw-sync-log-trim-min-cold-buckets', '0',
    ])

    # verify active bucket has empty bilog
    active_bilog = bilog_list(zone.zone, active_bucket.name)
    assert(len(active_bilog) == 0)

    # verify cold bucket has nonempty bilog
    cold_bilog = bilog_list(zone.zone, cold_bucket.name)
    assert(len(cold_bilog) > 0)

    # trim with min-cold-buckets=999 to trim all buckets
    bilog_autotrim(zone.zone, [
        '--rgw-sync-log-trim-max-buckets', '999',
        '--rgw-sync-log-trim-min-cold-buckets', '999',
    ])

    # verify cold bucket has empty bilog
    cold_bilog = bilog_list(zone.zone, cold_bucket.name)
    assert(len(cold_bilog) == 0)

# TODO: disable failing tests temporarily
# until they are fixed

@attr('fails_with_rgw')
def test_bucket_reshard_index_log_trim():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    zone = zonegroup_conns.rw_zones[0]

    # create a test bucket, upload some objects, and wait for sync
    def make_test_bucket():
        name = gen_bucket_name()
        log.info('create bucket zone=%s name=%s', zone.name, name)
        bucket = zone.create_bucket(name)
        for objname in ('a', 'b', 'c', 'd'):
            zone.s3_client.put_object(Bucket=bucket.name, Key=objname, Body='foo')
        zonegroup_meta_checkpoint(zonegroup)
        zonegroup_bucket_checkpoint(zonegroup_conns, name)
        return bucket

    # create a 'test' bucket
    test_bucket = make_test_bucket()

    # checking bucket layout before resharding
    json_obj_1 = bucket_layout(zone.zone, test_bucket.name)
    assert(len(json_obj_1['layout']['logs']) == 1)

    first_gen = json_obj_1['layout']['current_index']['gen']

    before_reshard_bilog = bilog_list(zone.zone, test_bucket.name, ['--gen', str(first_gen)])
    assert(len(before_reshard_bilog) == 4)

    # Resharding the bucket
    zone.zone.cluster.admin(['bucket', 'reshard',
        '--bucket', test_bucket.name,
        '--num-shards', '13',
        '--yes-i-really-mean-it'])

    # checking bucket layout after 1st resharding
    json_obj_2 = bucket_layout(zone.zone, test_bucket.name)
    assert(len(json_obj_2['layout']['logs']) == 2)

    second_gen = json_obj_2['layout']['current_index']['gen']

    after_reshard_bilog = bilog_list(zone.zone, test_bucket.name, ['--gen', str(second_gen)])
    assert(len(after_reshard_bilog) == 0)

    # upload more objects
    for objname in ('e', 'f', 'g', 'h'):
        zone.s3_client.put_object(Bucket=test_bucket.name, Key=objname, Body='foo')

    zonegroup_bucket_checkpoint(zonegroup_conns, test_bucket.name)

    # Resharding the bucket again
    zone.zone.cluster.admin(['bucket', 'reshard',
        '--bucket', test_bucket.name,
        '--num-shards', '15',
        '--yes-i-really-mean-it'])

    # checking bucket layout after 2nd resharding
    json_obj_3 = bucket_layout(zone.zone, test_bucket.name)
    assert(len(json_obj_3['layout']['logs']) == 3)

    zonegroup_bucket_checkpoint(zonegroup_conns, test_bucket.name)

    # trim until only the active generation remains
    for _ in range(6):
        bilog_autotrim(zone.zone)
        time.sleep(config.checkpoint_delay)
        if len(bucket_layout(zone.zone, test_bucket.name)['layout']['logs']) == 1:
            break
    assert len(bucket_layout(zone.zone, test_bucket.name)['layout']['logs']) == 1

    # upload more objects
    for objname in ('i', 'j', 'k', 'l'):
        zone.s3_client.put_object(Bucket=test_bucket.name, Key=objname, Body='foo')

    zonegroup_bucket_checkpoint(zonegroup_conns, test_bucket.name)

    # verify the bucket has non-empty bilog
    test_bilog = bilog_list(zone.zone, test_bucket.name)
    assert(len(test_bilog) > 0)

@attr('bucket_trim')
def test_bucket_log_trim_after_delete_bucket_primary_reshard():

    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    primary = zonegroup_conns.rw_zones[0]

    # create a test bucket, upload some objects, and wait for sync
    def make_test_bucket():
        name = gen_bucket_name()
        log.info('create bucket zone=%s name=%s', primary.zone.name, name)
        bucket = primary.create_bucket(name)
        for objname in ('a', 'b', 'c', 'd'):
            primary.s3_client.put_object(Bucket=bucket.name, Key=objname, Body='foo')
        zonegroup_meta_checkpoint(zonegroup)
        zonegroup_bucket_checkpoint(zonegroup_conns, name)
        return bucket

    # create a 'test' bucket
    test_bucket = make_test_bucket()

    # Resharding the bucket
    primary.zone.cluster.admin(['bucket', 'reshard',
        '--bucket', test_bucket.name,
        '--num-shards', '13'])

    # Delete the objects
    for obj in ('a', 'b', 'c', 'd'):
        cmd = ['object', 'rm'] + primary.zone.zone_args()
        cmd += ['--bucket', test_bucket.name]
        cmd += ['--object', obj]
        primary.zone.cluster.admin(cmd)

    # delete bucket and test bilog autotrim
    primary.s3_client.delete_bucket(Bucket=test_bucket.name)
    zonegroup_data_checkpoint(zonegroup_conns)

    bilog_autotrim(primary.zone, ['--rgw-sync-log-trim-max-buckets', '50'],)
    time.sleep(config.checkpoint_delay)

    bilog_autotrim(primary.zone, ['--rgw-sync-log-trim-max-buckets', '50'],)

    for zonegroup in realm.current_period.zonegroups:
        zonegroup_conns = ZonegroupConns(zonegroup)
        zonegroup_meta_checkpoint(zonegroup)

        for zone in zonegroup_conns.zones:
            log.info('trimming on zone=%s', zone.name)
            bilog_autotrim(zone.zone, ['--rgw-sync-log-trim-max-buckets', '50'],)
            time.sleep(config.checkpoint_delay)

    # run bilog trim twice on primary zone where the bucket was resharded
    bilog_autotrim(primary.zone, ['--rgw-sync-log-trim-max-buckets', '50'],)

    for zonegroup in realm.current_period.zonegroups:
        zonegroup_conns = ZonegroupConns(zonegroup)
        for zone in zonegroup_conns.zones:
            assert check_bucket_instance_metadata(zone.zone, test_bucket.name)

@attr('bucket_trim')
def test_bucket_log_trim_after_delete_bucket_secondary_reshard():

    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    # create a test bucket, upload some objects, and wait for sync
    def make_test_bucket():
        name = gen_bucket_name()
        log.info('create bucket zone=%s name=%s', primary.zone.name, name)
        bucket = primary.create_bucket(name)
        for objname in ('a', 'b', 'c', 'd'):
            primary.s3_client.put_object(Bucket=bucket.name, Key=objname, Body='foo')
        zonegroup_meta_checkpoint(zonegroup)
        zonegroup_bucket_checkpoint(zonegroup_conns, name)
        return bucket

    # create a 'test' bucket
    test_bucket = make_test_bucket()

    # Resharding the bucket on secondary
    secondary.zone.cluster.admin(['bucket', 'reshard',
        '--bucket', test_bucket.name,
        '--num-shards', '13',
        '--yes-i-really-mean-it'] + secondary.zone.zone_args())

    # Delete the objects
    for obj in ('a', 'b', 'c', 'd'):
        cmd = ['object', 'rm'] + primary.zone.zone_args()
        cmd += ['--bucket', test_bucket.name]
        cmd += ['--object', obj]
        primary.zone.cluster.admin(cmd + primary.zone.zone_args())

    # delete bucket and test bilog autotrim
    primary.s3_client.delete_bucket(Bucket=test_bucket.name)
    zonegroup_data_checkpoint(zonegroup_conns)

    bilog_autotrim(secondary.zone, ['--rgw-sync-log-trim-max-buckets', '50'],)
    time.sleep(config.checkpoint_delay)

    bilog_autotrim(secondary.zone, ['--rgw-sync-log-trim-max-buckets', '50'],)

    for zonegroup in realm.current_period.zonegroups:
        zonegroup_conns = ZonegroupConns(zonegroup)
        zonegroup_meta_checkpoint(zonegroup)

        for zone in zonegroup_conns.zones:
            log.info('trimming on zone=%s', zone.name)
            bilog_autotrim(zone.zone, ['--rgw-sync-log-trim-max-buckets', '50'],)
            time.sleep(config.checkpoint_delay)

    # run bilog trim twice on primary zone where the bucket was resharded
    bilog_autotrim(secondary.zone, ['--rgw-sync-log-trim-max-buckets', '50'],)
    time.sleep(config.checkpoint_delay)

    for zonegroup in realm.current_period.zonegroups:
        zonegroup_conns = ZonegroupConns(zonegroup)
        for zone in zonegroup_conns.zones:
            assert check_bucket_instance_metadata(zone.zone, test_bucket.name)


@attr('bucket_trim')
def test_bucket_log_trim_enoent_race_after_reshard():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    all_clusters = set()
    for zg in realm.current_period.zonegroups:
        for zone in zg.zones:
            all_clusters.add(zone.cluster)

    def set_meta_sync_delay(delay_sec):
        for cluster in all_clusters:
            if delay_sec > 0:
                cluster.ceph_admin(
                    ['config', 'set', 'client', 'rgw_inject_delay_sec', str(delay_sec)])
                cluster.ceph_admin(
                    ['config', 'set', 'client', 'rgw_inject_delay_pattern', 'delay_meta_sync_bucket_instance_store'])
            else:
                cluster.ceph_admin(
                    ['config', 'rm', 'client', 'rgw_inject_delay_sec'])
                cluster.ceph_admin(
                    ['config', 'rm', 'client', 'rgw_inject_delay_pattern'])

    def make_test_bucket():
        name = gen_bucket_name()
        log.info('create bucket zone=%s name=%s', primary.zone.name, name)
        bucket = primary.create_bucket(name)
        for objname in ('a', 'b', 'c', 'd'):
            primary.s3_client.put_object(Bucket=bucket.name, Key=objname, Body='foo')
        zonegroup_meta_checkpoint(zonegroup)
        zonegroup_bucket_checkpoint(zonegroup_conns, name)
        return bucket

    test_bucket = make_test_bucket()

    # reshard on secondary to create a generation mismatch
    secondary.zone.cluster.admin(['bucket', 'reshard',
        '--bucket', test_bucket.name,
        '--num-shards', '13',
        '--yes-i-really-mean-it'] + secondary.zone.zone_args())

    for obj in ('a', 'b', 'c', 'd'):
        cmd = ['object', 'rm'] + primary.zone.zone_args()
        cmd += ['--bucket', test_bucket.name]
        cmd += ['--object', obj]
        primary.zone.cluster.admin(cmd + primary.zone.zone_args())

    log.info('setting metadata sync delay to reproduce ENOENT trim race')
    set_meta_sync_delay(30)
    time.sleep(10)  # let the delay config reach the radosgws before deleting

    try:
        primary.s3_client.delete_bucket(Bucket=test_bucket.name)
        zonegroup_data_checkpoint(zonegroup_conns)

        # run autotrim on primary first — primary has the Deleted flag
        # so it will fully clean up including removing its own
        # bucket.instance metadata
        bilog_autotrim(primary.zone, ['--rgw-sync-log-trim-max-buckets', '50'],)
        time.sleep(config.checkpoint_delay)
        bilog_autotrim(primary.zone, ['--rgw-sync-log-trim-max-buckets', '50'],)
        time.sleep(config.checkpoint_delay)

        # now autotrim on secondary — secondary queries primary, but
        # primary's instance metadata is gone so primary responds -ENOENT.
        # secondary doesn't have the Deleted flag yet (metadata sync is
        # stalled). In #70858, this leaves StatusShards{gen=0, shards=[]}
        # causing take_min_status() to fail with -EINVAL.
        bilog_autotrim(secondary.zone, ['--rgw-sync-log-trim-max-buckets', '50'],)
        time.sleep(config.checkpoint_delay)
        bilog_autotrim(secondary.zone, ['--rgw-sync-log-trim-max-buckets', '50'],)
    finally:
        log.info('removing metadata sync delay')
        set_meta_sync_delay(0)

    for zonegroup in realm.current_period.zonegroups:
        zonegroup_conns = ZonegroupConns(zonegroup)
        zonegroup_meta_checkpoint(zonegroup)

        for zone in zonegroup_conns.zones:
            log.info('trimming on zone=%s', zone.name)
            bilog_autotrim(zone.zone, ['--rgw-sync-log-trim-max-buckets', '50'],)
            time.sleep(config.checkpoint_delay)

    bilog_autotrim(secondary.zone, ['--rgw-sync-log-trim-max-buckets', '50'],)
    time.sleep(config.checkpoint_delay)

    for zonegroup in realm.current_period.zonegroups:
        zonegroup_conns = ZonegroupConns(zonegroup)
        for zone in zonegroup_conns.zones:
            assert check_bucket_instance_metadata(zone.zone, test_bucket.name)


@attr('bucket_trim')
def test_bucket_log_trim_live_empty_bucket_not_removed():
    # A live bucket with no data written yet also returns -ENOENT for its bucket sync
    # status on every peer as sync status is not initialized until data flows.
    # autotrim must NOT mistake that for a deletion and remove the bucket
    # instance metadata. This is a guard testcase for the -ENOENT disambiguation
    # (tracker #70858): i.e., if the entrypoint still exists, so the bucket is live.
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]

    # create a bucket but write no objects, so no bucket sync status is created
    name = gen_bucket_name()
    log.info('create empty bucket zone=%s name=%s', primary.zone.name, name)
    bucket = primary.create_bucket(name)

    # make sure the entrypoint and instance metadata reach every zone
    zonegroup_meta_checkpoint(zonegroup)

    # run autotrim everywhere; peers return -ENOENT for sync status, but the
    # bucket is live (entrypoint present) and must be left intact.
    for zg in realm.current_period.zonegroups:
        zg_conns = ZonegroupConns(zg)
        for zone in zg_conns.zones:
            log.info('trimming on zone=%s', zone.name)
            bilog_autotrim(zone.zone, ['--rgw-sync-log-trim-max-buckets', '50'])
            time.sleep(config.checkpoint_delay)

    # the bucket instance metadata must still be present on every zone.
    # check_bucket_instance_metadata() returns False when the instance is still
    # present (i.e. it was NOT trimmed away).
    for zg in realm.current_period.zonegroups:
        zg_conns = ZonegroupConns(zg)
        for zone in zg_conns.zones:
            assert not check_bucket_instance_metadata(zone.zone, bucket.name), \
                'live bucket %s instance wrongly removed on zone %s' % (bucket.name, zone.name)


@attr('bucket_trim')
def test_bucket_log_trim_new_bucket_entrypoint_not_synced():
    # A bucket freshly created on the primary syncs its INSTANCE metadata to the
    # secondary before its ENTRYPOINT (creation writes the instance first, see
    # put_linked_bucket_info() in rgw_rados.cc). If autotrim runs on the secondary
    # in that window, every peer returns -ENOENT (new, data-less bucket => sync
    # status uninitialized). autotrim must confirm the deletion against the
    # metadata master (which already has the entrypoint) rather than the secondary's
    # not-yet-synced local copy, and so must leave the live bucket's instance intact.
    #
    # Force the window described above by delaying entrypoint ("bucket" section) metadata
    # sync on the secondary while letting the instance ("bucket.instance") go through.
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    def set_entrypoint_sync_delay(delay_sec):
        cluster = secondary.zone.cluster
        if delay_sec > 0:
            cluster.ceph_admin(['config', 'set', 'client', 'rgw_inject_delay_sec', str(delay_sec)])
            cluster.ceph_admin(['config', 'set', 'client', 'rgw_inject_delay_pattern', 'delay_meta_sync_bucket_entrypoint_store'])
        else:
            cluster.ceph_admin(['config', 'rm', 'client', 'rgw_inject_delay_sec'])
            cluster.ceph_admin(['config', 'rm', 'client', 'rgw_inject_delay_pattern'])

    # metadata list is per-zone, so this reads the secondary's LOCAL entrypoints
    def secondary_has_entrypoint(name):
        cmd = ['metadata', 'list', 'bucket'] + secondary.zone.zone_args()
        out, _ = secondary.zone.cluster.admin(cmd, check_retcode=False, read_only=True)
        try:
            return name in json.loads(out)
        except ValueError:
            return False

    with override_config(checkpoint_retries=30, checkpoint_delay=2):
        set_entrypoint_sync_delay(config.checkpoint_retries * config.checkpoint_delay)
        try:
            time.sleep(10)  # let the delay config reach the radosgws before creating

            name = gen_bucket_name()
            log.info('create bucket zone=%s name=%s (no objects)', primary.zone.name, name)
            primary.create_bucket(name)

            # wait until the INSTANCE has synced to the secondary
            # while its ENTRYPOINT is still delayed (absent)
            window_hit = False
            for _ in range(config.checkpoint_retries):
                time.sleep(config.checkpoint_delay)
                inst_present = not check_bucket_instance_metadata(secondary.zone, name)
                ep_present = secondary_has_entrypoint(name)
                log.info('secondary sync state: instance=%s entrypoint=%s', inst_present, ep_present)
                if inst_present and not ep_present:
                    window_hit = True
                    break
                if inst_present and ep_present:
                    break  # entrypoint arrived too; window missed
            assert window_hit, \
                'could not reproduce instance-synced-but-entrypoint-not window on secondary'

            # autotrim on the secondary while its local entrypoint is still absent
            log.info('running autotrim on secondary while entrypoint is not yet synced')
            bilog_autotrim(secondary.zone, ['--rgw-sync-log-trim-max-buckets', '50'])
            time.sleep(config.checkpoint_delay)

            # the instance metadata must NOT have been removed since the bucket is live
            assert not check_bucket_instance_metadata(secondary.zone, name), \
                'live (mid-sync) bucket %s instance wrongly removed on secondary zone' % name
        finally:
            set_entrypoint_sync_delay(0)
            # let metadata sync catch up so the entrypoint lands and state is consistent
            zonegroup_meta_checkpoint(zonegroup)


def reshard_bucket_retrying_cancel(zone_conn, bucket_name, num_shards, retries=5):
    """Reshard, retrying a transient -ECANCELED.

    On a secondary zone, metadata sync can apply another zone's reshard of the
    same bucket while this command writes the bucket instance. radosgw-admin
    then exits 125 (-ECANCELED). The reshard state machine treats that as
    "someone else won"; once that writer finishes, trying again succeeds.
    """
    # Linux errno ECANCELED, which radosgw-admin returns as a positive status.
    ecanceled = errno.ECANCELED
    last = None
    for attempt in range(retries):
        _, last = zone_conn.zone.cluster.admin(
            ['bucket', 'reshard',
             '--bucket', bucket_name,
             '--num-shards', str(num_shards),
             '--yes-i-really-mean-it'],
            check_retcode=False)
        if last == 0:
            return
        if last != ecanceled or attempt + 1 == retries:
            break
        log.info('bucket reshard canceled (-ECANCELED), retry %s/%s bucket=%s',
                 attempt + 1, retries, bucket_name)
        time.sleep(2)
    assert last == 0, 'bucket reshard failed with status %s' % last


@attr('bucket_reshard')
def test_bucket_reshard_incremental():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    zone = zonegroup_conns.rw_zones[0]

    bucket = zone.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # upload some objects
    for objname in ('a', 'b', 'c', 'd'):
        zone.s3_client.put_object(Bucket=bucket.name, Key=objname, Body='foo')
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # reshard in each zone. The secondary races metadata sync of the primary
    # reshard and can fail once with -ECANCELED.
    for z in zonegroup_conns.rw_zones:
        reshard_bucket_retrying_cancel(z, bucket.name, 3)

    # upload more objects
    for objname in ('e', 'f', 'g', 'h'):
        zone.s3_client.put_object(Bucket=bucket.name, Key=objname, Body='foo')
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

@attr('bucket_reshard')
def test_bucket_reshard_full():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    zone = zonegroup_conns.rw_zones[0]

    # create a bucket
    bucket = zone.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # stop gateways in other zones so we can force the bucket to full sync
    for z in zonegroup_conns.rw_zones[1:]:
        z.zone.stop()

    # use try-finally to restart gateways even if something fails
    try:
        # upload some objects
        for objname in ('a', 'b', 'c', 'd'):
            zone.s3_client.put_object(Bucket=bucket.name, Key=objname, Body='foo')

        # reshard on first zone
        zone.zone.cluster.admin(['bucket', 'reshard',
            '--bucket', bucket.name,
            '--num-shards', '3',
            '--yes-i-really-mean-it'])

        # upload more objects
        for objname in ('e', 'f', 'g', 'h'):
            zone.s3_client.put_object(Bucket=bucket.name, Key=objname, Body='foo')
    finally:
        for z in zonegroup_conns.rw_zones[1:]:
            z.zone.start()

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

def test_bucket_creation_time():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    zonegroup_meta_checkpoint(zonegroup)

    zone_buckets = []
    for zone in zonegroup_conns.rw_zones:
        response = zone.s3_client.list_buckets()
        zone_buckets.append(response['Buckets'])
    
    for z1, z2 in combinations(zone_buckets, 2):
        for a, b in zip(z1, z2):
            eq(a['Name'], b['Name'])
            eq(a['CreationDate'], b['CreationDate'])

def get_bucket_shard_objects(zone, num_shards):
    """
    Get one object for each shard of the bucket index log
    """
    cmd = ['bucket', 'shard', 'objects'] + zone.zone_args()
    cmd += ['--num-shards', str(num_shards)]
    shardobjs_json, ret = zone.cluster.admin(cmd, read_only=True)
    assert ret == 0
    shardobjs = json.loads(shardobjs_json)
    return shardobjs['objs']

def write_most_shards(zone, bucket_name, num_shards):
    """
    Write one object to most (but not all) bucket index shards.
    """
    objs = get_bucket_shard_objects(zone.zone, num_shards)
    random.shuffle(objs)
    del objs[-(len(objs)//10):]
    for obj in objs:
        zone.s3_client.put_object(Bucket=bucket_name, Key=obj, Body='foo')

def reshard_bucket(zone, bucket_name, num_shards):
    """
    Reshard a bucket
    """
    cmd = ['bucket', 'reshard'] + zone.zone_args()
    cmd += ['--bucket', bucket_name]
    cmd += ['--num-shards', str(num_shards)]
    cmd += ['--yes-i-really-mean-it']
    zone.cluster.admin(cmd)

def get_obj_names(zone, bucket_name, maxobjs):
    """
    Get names of objects in a bucket.
    """
    cmd = ['bucket', 'list'] + zone.zone_args()
    cmd += ['--bucket', bucket_name]
    cmd += ['--max-entries', str(maxobjs)]
    objs_json, _ = zone.cluster.admin(cmd, read_only=True)
    objs = json.loads(objs_json)
    return [o['name'] for o in objs]

def bucket_keys_eq(zone1, zone2, bucket_name):
    """
    Ensure that two buckets have the same keys, but get the lists through
    radosgw-admin rather than S3 so it can be used when radosgw isn't running.
    Only works for buckets of 10,000 objects since the tests calling it don't
    need more, and the output from bucket list doesn't have an obvious marker
    with which to continue.
    """
    keys1 = get_obj_names(zone1, bucket_name, 10000)
    keys2 = get_obj_names(zone2, bucket_name, 10000)
    for key1, key2 in zip_longest(keys1, keys2):
        if key1 is None:
            log.critical('key=%s is missing from zone=%s', key1.name,
                         zone1.name)
            assert False
        if key2 is None:
            log.critical('key=%s is missing from zone=%s', key2.name,
                         zone2.name)
            assert False


@attr('fails_with_rgw')
@attr('bucket_reshard')
def test_bucket_sync_run_basic_incremental():
    """
    Create several generations of objects, then run bucket sync
    run to ensure they're all processed.
    """
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]

    # create a bucket write objects to it and wait for them to sync, ensuring
    # we are in incremental.
    bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)
    write_most_shards(primary, bucket.name, 11)
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    try:
        # stop gateways in other zones so we can rely on bucket sync run
        for secondary in zonegroup_conns.rw_zones[1:]:
            secondary.zone.stop()

        # build up multiple generations each with some objects written to
        # them.
        generations = [17, 19, 23, 29, 31, 37]
        for num_shards in generations:
            reshard_bucket(primary.zone, bucket.name, num_shards)
            write_most_shards(primary, bucket.name, num_shards)

        # bucket sync run on every secondary
        for secondary in zonegroup_conns.rw_zones[1:]:
            cmd = ['bucket', 'sync', 'run'] + secondary.zone.zone_args()
            cmd += ['--bucket', bucket.name, '--source-zone', primary.name]
            secondary.zone.cluster.admin(cmd)

            bucket_keys_eq(primary.zone, secondary.zone, bucket.name)

    finally:
        # Restart so bucket_checkpoint can actually fetch things from the
        # secondaries. Put this in a finally block so they restart even on
        # error.
        for secondary in zonegroup_conns.rw_zones[1:]:
            secondary.zone.start()

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

def trash_bucket(zone, bucket_name):
    """
    Remove objects through radosgw-admin, zapping bilog to prevent the deletes
    from replicating.
    """
    objs = get_obj_names(zone, bucket_name, 10000)
    # Delete the objects
    for obj in objs:
        cmd = ['object', 'rm'] + zone.zone_args()
        cmd += ['--bucket', bucket_name]
        cmd += ['--object', obj]
        zone.cluster.admin(cmd)

    # Zap the bilog
    cmd = ['bilog', 'trim'] + zone.zone_args()
    cmd += ['--bucket', bucket_name, '--yes-i-really-mean-it']
    zone.cluster.admin(cmd)

@attr('fails_with_rgw')
@attr('bucket_reshard')
def test_zap_init_bucket_sync_run():
    """
    Create several generations of objects, trash them, then run bucket sync init
    and bucket sync run.
    """
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]

    bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # Write zeroth generation
    for obj in range(1, 6):
        primary.s3_client.put_object(Bucket=bucket.name, Key=f'obj{obj * 11}', Body='foo')
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # Write several more generations
    generations = [17, 19, 23, 29, 31, 37]
    for num_shards in generations:
        reshard_bucket(primary.zone, bucket.name, num_shards)
        for obj in range(1, 6):
            primary.s3_client.put_object(Bucket=bucket.name, Key=f'obj{obj * num_shards}', Body='foo')
        zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)


    # Stop gateways, trash bucket, init, sync, and restart for every secondary
    for secondary in zonegroup_conns.rw_zones[1:]:
        try:
            secondary.zone.stop()

            trash_bucket(secondary.zone, bucket.name)

            cmd = ['bucket', 'sync', 'init'] + secondary.zone.zone_args()
            cmd += ['--bucket', bucket.name]
            cmd += ['--source-zone', primary.name]
            secondary.zone.cluster.admin(cmd)

            cmd = ['bucket', 'sync', 'run'] + secondary.zone.zone_args()
            cmd += ['--bucket', bucket.name, '--source-zone', primary.name]
            secondary.zone.cluster.admin(cmd)

            bucket_keys_eq(primary.zone, secondary.zone, bucket.name)

        finally:
            # Do this as a finally so we bring the zone back up even on error.
            secondary.zone.start()

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

def get_bucket_sync_state(zone, source_zone, bucket_name):
    cmd = ['bucket', 'sync', 'status'] + zone.zone_args()
    cmd += ['--bucket', bucket_name]
    cmd += ['--source-zone', source_zone.name]
    cmd += ['--format', 'json']
    status_json, retcode = zone.cluster.admin(cmd, check_retcode=False, read_only=True)
    if retcode != 0:
        return None
    status = json.loads(status_json)
    sources = status.get('sources', [])
    if not sources:
        return None
    # 'status' field is set for non-incremental states. It is absent
    # when the bucket is in incremental sync.
    source_status = sources[0].get('status', '')
    if not source_status:
        return 'incremental-sync'
    if source_status.startswith('full sync'):
        return 'full-sync'
    if source_status.startswith('init'):
        return 'init'
    if source_status.startswith('stopped'):
        return 'stopped'
    return source_status

@attr('bucket_sync_disable')
def test_bucket_sync_run_during_full_sync():
    """
    Test that 'bucket sync run' completes full sync and transitions the bucket
    to incremental-sync state, even when the background sync is running
    concurrently and may hold the bucket-wide lock.
    """
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]
    num_objects = 1000

    # 1. Create bucket on primary.
    bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # 2. Disable bucket sync so objects do not replicate while we upload.
    disable_bucket_sync(realm.meta_master_zone(), bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # 3. Upload 1000 objects to the primary while sync is disabled.
    log.debug('uploading %d objects to bucket=%s', num_objects, bucket.name)
    for i in range(num_objects):
        primary.s3_client.put_object(Bucket=bucket.name, Key=f'obj{i}', Body=b'data')

    # 4. Re-enable bucket sync. This resets the secondary to full sync state.
    enable_bucket_sync(realm.meta_master_zone(), bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # 5. Immediately run 'bucket sync run' on the secondary.
    log.debug('running bucket sync run on secondary zone=%s', secondary.name)
    cmd = ['bucket', 'sync', 'run'] + secondary.zone.zone_args()
    cmd += ['--bucket', bucket.name, '--source-zone', primary.name]
    secondary.zone.cluster.admin(cmd)
    
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # 6. Validate all 1000 objects are present on the secondary.
    bucket_keys_eq(primary.zone, secondary.zone, bucket.name)

    # 7. Validate that sync state has moved to incremental-sync.
    state = get_bucket_sync_state(secondary.zone, primary.zone, bucket.name)
    log.debug('bucket sync state after bucket sync run: %s', state)
    assert state == 'incremental-sync', \
        f'Expected incremental-sync after bucket sync run, got: {state}'

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

def test_list_bucket_key_marker_encoding():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # test for object names with '%' character.
    for obj in range(1, 1100):
        primary.s3_client.put_object(Bucket=bucket.name, Key=f'obj%{obj * 11}', Body='foo')

    # wait for the secondary to catch up
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    cmd = ['bucket', 'sync', 'init'] + secondary.zone.zone_args()
    cmd += ['--bucket', bucket.name]
    cmd += ['--source-zone', primary.name]
    secondary.zone.cluster.admin(cmd)

    cmd = ['bucket', 'sync', 'run'] + secondary.zone.zone_args()
    cmd += ['--bucket', bucket.name, '--source-zone', primary.name]
    secondary.zone.cluster.admin(cmd)
    
    # write an object during incremental sync.
    objname = 'test_incremental'
    primary.s3_client.put_object(Bucket=bucket.name, Key=objname, Body='foo')
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)
    
    # the object uploaded after bucket sync init should be replicated
    check_object_exists(secondary, bucket.name, objname)
    

def test_role_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    roles, zone_role = create_role_per_zone(zonegroup_conns)

    zonegroup_meta_checkpoint(zonegroup)

    for source_conn, target_conn in combinations(zonegroup_conns.zones, 2):
        if target_conn.zone.has_roles():
            check_roles_eq(source_conn, target_conn)

def test_role_delete_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    role_name = gen_role_name()
    log.info('create role zone=%s name=%s', zonegroup_conns.master_zone.name, role_name)
    policy_document = "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"AWS\":[\"arn:aws:iam:::user/testuser\"]},\"Action\":[\"sts:AssumeRole\"]}]}"
    zonegroup_conns.master_zone.iam_conn.create_role(RoleName=role_name, AssumeRolePolicyDocument=policy_document)

    zonegroup_meta_checkpoint(zonegroup)

    for zone in zonegroup_conns.zones:
        log.info(f'checking if zone: {zone.name} has role: {role_name}')
        zone.iam_conn.get_role(RoleName=role_name)
        log.info(f'success, zone: {zone.name} has role: {role_name}')

    # attach a role policy that prevents role deletion
    policy_arn = 'arn:aws:iam::aws:policy/AmazonS3FullAccess'
    zonegroup_conns.master_zone.iam_conn.attach_role_policy(RoleName=role_name, PolicyArn=policy_arn)

    for zone in zonegroup_conns.zones:
        try:
            zone.iam_conn.delete_role(RoleName=role_name)
            assert False, "Expected DeleteConflictException"
        except zone.iam_conn.exceptions.DeleteConflictException as e:
            assert e.response['Error']['Code'] == 'DeleteConflict'
            assert e.response['Error']['Message']

    zonegroup_conns.master_zone.iam_conn.detach_role_policy(RoleName=role_name, PolicyArn=policy_arn)

    log.info(f"deleting role: {role_name}")
    zonegroup_conns.master_zone.iam_conn.delete_role(RoleName=role_name)
    zonegroup_meta_checkpoint(zonegroup)

    for zone in zonegroup_conns.zones:
        log.info(f'checking if zone: {zone.name} does not have role: {role_name}')
        try:
            zone.iam_conn.get_role(RoleName=role_name)
            assert False, "Expected NoSuchEntityException"
        except zone.iam_conn.exceptions.NoSuchEntityException:
            pass  # expected
        log.info(f'success, zone: {zone.name} does not have role: {role_name}')

def test_forwarded_put_bucket_policy_error():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]

    # create a bucket that blocks public policy
    bucket = gen_bucket_name()
    primary.create_bucket(bucket)
    realm_meta_checkpoint(realm)

    # try to write a policy that can't be parsed
    policy = 'Invalid policy document'
    try:
        for zone in zonegroup_conns.rw_zones:
            try:
                zone.s3_client.put_bucket_policy(Bucket=bucket, Policy=policy)
                assert False, "Expected InvalidArgument error"
            except ClientError as e:
                eq(e.response['Error']['Code'], 'InvalidArgument')
                assert e.response['Error']['Message']
    finally:
        zonegroup_conns.rw_zones[0].delete_bucket(bucket)
        realm_meta_checkpoint(realm)

def test_replication_status():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    zone = zonegroup_conns.rw_zones[0]

    bucket = zone.create_bucket(gen_bucket_name())
    obj_name = "a"
    zone.s3_client.put_object(Bucket=bucket.name, Key=obj_name, Body='foo')
    zonegroup_meta_checkpoint(zonegroup)
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    head_res = zone.head_object(bucket.name, obj_name)
    log.info("checking if object has PENDING ReplicationStatus")
    assert(head_res["ReplicationStatus"] == "PENDING")

    bilog_autotrim(zone.zone)
    zonegroup_data_checkpoint(zonegroup_conns)
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    head_res = zone.head_object(bucket.name, obj_name)
    log.info("checking if object has COMPLETED ReplicationStatus")
    assert(head_res["ReplicationStatus"] == "COMPLETED")

    log.info("checking that ReplicationStatus update did not write a bilog")
    bilog = bilog_list(zone.zone, bucket.name)
    assert(len(bilog) == 0)

def test_object_acl():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)

    # upload a dummy object and wait for sync.
    objname = 'dummy'
    primary.s3_client.put_object(Bucket=bucket.name, Key=objname, Body='foo')
    zonegroup_meta_checkpoint(zonegroup)
    zonegroup_data_checkpoint(zonegroup_conns)

    # check object on secondary before setacl
    before_acl = secondary.s3_client.get_object_acl(Bucket=bucket.name, Key=objname)
    assert len(before_acl['Grants']) == 1

    # set object acl on secondary and wait for sync
    secondary.s3_client.put_object_acl(Bucket=bucket.name, Key=objname, ACL='public-read')
    log.debug('set acl on bucket=%s', bucket.name)
    zonegroup_data_checkpoint(zonegroup_conns)
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # check object on primary after setacl
    after_acl = primary.s3_client.get_object_acl(Bucket=bucket.name, Key=objname)
    assert len(after_acl['Grants']) == 2  # read grant added on AllUsers

def test_assume_role_after_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    access_key = 'abcd'
    secret_key = 'efgh'
    tenant = 'testx'
    uid = 'test'
    cmd = ['user', 'create', '--tenant', tenant, '--uid', uid, '--access-key', access_key, '--secret-key', secret_key, '--display-name', 'tenanted-user']
    zonegroup_conns.master_zone.zone.cluster.admin(cmd)
    credentials = Credentials(access_key, secret_key)

    role_name = gen_role_name()
    log.info('create role zone=%s name=%s', zonegroup_conns.master_zone.name, role_name)
    policy_document = "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"AWS\":[\"arn:aws:iam::testx:user/test\"]},\"Action\":[\"sts:AssumeRole\"]}]}"
    role = zonegroup_conns.master_zone.create_role("/", role_name, policy_document, "")
    policy_document = "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Resource\":\"*\",\"Action\":\"s3:*\"}]}"
    zonegroup_conns.master_zone.put_role_policy(role_name, "Policy1", policy_document)

    zonegroup_meta_checkpoint(zonegroup)

    for zone in zonegroup_conns.zones:
        log.info(f'checking if zone: {zone.name} has role: {role_name}')
        assert(zone.has_role(role_name))
        log.info(f'success, zone: {zone.name} has role: {role_name}')

    for zone in zonegroup_conns.zones:
        if zone == zonegroup_conns.master_zone:
            log.info(f'creating bucket in primary zone')
            bucket = "bucket1"
            zone.assume_role_create_bucket(bucket, role['Role']['Arn'], "primary", credentials)
        if zone != zonegroup_conns.master_zone:
            log.info(f'creating bucket in secondary zone')
            bucket = "bucket2"
            zone.assume_role_create_bucket(bucket, role['Role']['Arn'], "secondary", credentials)

@attr('fails_with_rgw')
@attr('data_sync_init')
def test_bucket_full_sync_after_data_sync_init():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    try:
        # stop secondary zone before it starts a bucket full sync
        secondary.zone.stop()

        # write some objects that don't sync yet
        for obj in range(1, 6):
            primary.s3_client.put_object(Bucket=bucket.name, Key=f'obj{obj * 11}', Body='foo')

        cmd = ['data', 'sync', 'init'] + secondary.zone.zone_args()
        cmd += ['--source-zone', primary.name]
        secondary.zone.cluster.admin(cmd)
    finally:
        # Do this as a finally so we bring the zone back up even on error.
        secondary.zone.start()

    # expect all objects to replicate via 'bucket full sync'
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)
    zonegroup_data_checkpoint(zonegroup_conns)

@attr('fails_with_rgw')
@attr('data_sync_init')
@attr('bucket_reshard')
def test_resharded_bucket_full_sync_after_data_sync_init():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    try:
        # stop secondary zone before it starts a bucket full sync
        secondary.zone.stop()

        # Write zeroth generation
        for obj in range(1, 6):
            primary.s3_client.put_object(Bucket=bucket.name, Key=f'obj{obj * 11}', Body='foo')

        # Write several more generations
        generations = [17, 19, 23, 29, 31, 37]
        for num_shards in generations:
            reshard_bucket(primary.zone, bucket.name, num_shards)
            for obj in range(1, 6):
                primary.s3_client.put_object(Bucket=bucket.name, Key=f'obj{obj * num_shards}', Body='foo')

        cmd = ['data', 'sync', 'init'] + secondary.zone.zone_args()
        cmd += ['--source-zone', primary.name]
        secondary.zone.cluster.admin(cmd)
    finally:
        # Do this as a finally so we bring the zone back up even on error.
        secondary.zone.start()

    # expect all objects to replicate via 'bucket full sync'
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)
    zonegroup_data_checkpoint(zonegroup_conns)

@attr('fails_with_rgw')
@attr('data_sync_init')
def test_bucket_incremental_sync_after_data_sync_init():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # upload a dummy object and wait for sync. this forces each zone to finish
    # a full sync and switch to incremental
    primary.s3_client.put_object(Bucket=bucket.name, Key='dummy', Body='foo')
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    try:
        # stop secondary zone before it syncs the rest
        secondary.zone.stop()

        # Write more objects to primary
        for obj in range(1, 6):
            primary.s3_client.put_object(Bucket=bucket.name, Key=f'obj{obj * 11}', Body='foo')

        cmd = ['data', 'sync', 'init'] + secondary.zone.zone_args()
        cmd += ['--source-zone', primary.name]
        secondary.zone.cluster.admin(cmd)
    finally:
        # Do this as a finally so we bring the zone back up even on error.
        secondary.zone.start()

    # expect remaining objects to replicate via 'bucket incremental sync'
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)
    zonegroup_data_checkpoint(zonegroup_conns)

@attr('fails_with_rgw')
@attr('data_sync_init')
@attr('bucket_reshard')
def test_resharded_bucket_incremental_sync_latest_after_data_sync_init():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # Write zeroth generation to primary
    for obj in range(1, 6):
        primary.s3_client.put_object(Bucket=bucket.name, Key=f'obj{obj * 11}', Body='foo')

    # Write several more generations
    generations = [17, 19, 23, 29, 31, 37]
    for num_shards in generations:
        reshard_bucket(primary.zone, bucket.name, num_shards)
        for obj in range(1, 6):
            primary.s3_client.put_object(Bucket=bucket.name, Key=f'obj{obj * num_shards}', Body='foo')


    # wait for the secondary to catch up to the latest gen
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    try:
        # stop secondary zone before it syncs the rest
        secondary.zone.stop()

        # write some more objects to the last gen
        for obj in range(1, 6):
            primary.s3_client.put_object(Bucket=bucket.name, Key=f'obj{obj * generations[-1]}', Body='foo')

        cmd = ['data', 'sync', 'init'] + secondary.zone.zone_args()
        cmd += ['--source-zone', primary.name]
        secondary.zone.cluster.admin(cmd)
    finally:
        # Do this as a finally so we bring the zone back up even on error.
        secondary.zone.start()

    # expect remaining objects in last gen to replicate via 'bucket incremental sync'
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)
    zonegroup_data_checkpoint(zonegroup_conns)

@attr('fails_with_rgw')
@attr('data_sync_init')
@attr('bucket_reshard')
def test_resharded_bucket_incremental_sync_oldest_after_data_sync_init():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # Write zeroth generation to primary
    for obj in range(1, 6):
        primary.s3_client.put_object(Bucket=bucket.name, Key=f'obj{obj * 11}', Body='foo')

    # wait for the secondary to catch up
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    try:
        # stop secondary zone before it syncs later generations
        secondary.zone.stop()

        # Write several more generations
        generations = [17, 19, 23, 29, 31, 37]
        for num_shards in generations:
            reshard_bucket(primary.zone, bucket.name, num_shards)
            for obj in range(1, 6):
                primary.s3_client.put_object(Bucket=bucket.name, Key=f'obj{obj * num_shards}', Body='foo')


        cmd = ['data', 'sync', 'init'] + secondary.zone.zone_args()
        cmd += ['--source-zone', primary.name]
        secondary.zone.cluster.admin(cmd)
    finally:
        # Do this as a finally so we bring the zone back up even on error.
        secondary.zone.start()

    # expect all generations to replicate via 'bucket incremental sync'
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)
    zonegroup_data_checkpoint(zonegroup_conns)

def sync_info(cluster, bucket = None):
    cmd = ['sync', 'info']
    if bucket:
        cmd += ['--bucket', bucket]
    (result_json, retcode) = cluster.admin(cmd)
    if retcode != 0:
        assert False, 'failed to get sync policy'

    return json.loads(result_json)

def get_sync_policy(cluster, bucket = None):
    cmd = ['sync', 'policy', 'get']
    if bucket:
        cmd += ['--bucket', bucket]
    (result_json, retcode) = cluster.admin(cmd)
    if retcode != 0:
        assert False, 'failed to get sync policy'

    return json.loads(result_json)

def create_sync_policy_group(cluster, group, status = "allowed", bucket = None):
    cmd = ['sync', 'group', 'create', '--group-id', group, '--status' , status]
    if bucket:
        cmd += ['--bucket', bucket]
    (result_json, retcode) = cluster.admin(cmd)
    if retcode != 0:
        assert False, 'failed to create sync policy group id=%s, bucket=%s' % (group, bucket)
    return json.loads(result_json)

def set_sync_policy_group_status(cluster, group, status, bucket = None):
    cmd = ['sync', 'group', 'modify', '--group-id', group, '--status' , status]
    if bucket:
        cmd += ['--bucket', bucket]
    (result_json, retcode) = cluster.admin(cmd)
    if retcode != 0:
        assert False, 'failed to set sync policy group id=%s, bucket=%s' % (group, bucket)
    return json.loads(result_json)

def get_sync_policy_group(cluster, group, bucket = None):
    cmd = ['sync', 'group', 'get', '--group-id', group]
    if bucket:
        cmd += ['--bucket', bucket]
    (result_json, retcode) = cluster.admin(cmd)
    if retcode != 0:
        assert False, 'failed to get sync policy group id=%s, bucket=%s' % (group, bucket)
    return json.loads(result_json)

def remove_sync_policy_group(cluster, group, bucket = None):
    cmd = ['sync', 'group', 'remove', '--group-id', group]
    if bucket:
        cmd += ['--bucket', bucket]
    (result_json, retcode) = cluster.admin(cmd)
    if retcode != 0:
        assert False, 'failed to remove sync policy group id=%s, bucket=%s' % (group, bucket)
    return json.loads(result_json)

def remove_sync_flow(cluster, group, flow, type, source=None, dest=None, bucket = None):
    cmd = ['sync', 'group', 'flow', 'remove', '--group-id', group, '--flow-id', flow, '--flow-type', type]
    if source:
        cmd += ['--source-zone', source]
    if dest:
        cmd += ['--dest-zone', dest]
    if bucket:
        cmd += ['--bucket', bucket]
    (result_json, retcode) = cluster.admin(cmd)
    if retcode != 0:
        assert False, 'failed to remove sync flow id=%s, bucket=%s' % (flow, bucket)
    return json.loads(result_json)

def create_sync_group_flow_symmetrical(cluster, group, flow_id, zones, bucket = None):
    cmd = ['sync', 'group', 'flow', 'create', '--group-id', group, '--flow-id' , flow_id, '--flow-type', 'symmetrical', '--zones=%s' % zones]
    if bucket:
        cmd += ['--bucket', bucket]
    (result_json, retcode) = cluster.admin(cmd)
    if retcode != 0:
        assert False, 'failed to create sync group flow symmetrical groupid=%s, flow_id=%s, zones=%s, bucket=%s' % (group, flow_id, zones, bucket)
    return json.loads(result_json)

def create_sync_group_flow_directional(cluster, group, flow_id, src_zones, dest_zones, bucket = None):
    cmd = ['sync', 'group', 'flow', 'create', '--group-id', group, '--flow-id' , flow_id, '--flow-type', 'directional', '--source-zone=%s' % src_zones, '--dest-zone=%s' % dest_zones]
    if bucket:
        cmd += ['--bucket', bucket]
    (result_json, retcode) = cluster.admin(cmd)
    if retcode != 0:
        assert False, 'failed to create sync group flow directional groupid=%s, flow_id=%s, src_zones=%s, dest_zones=%s, bucket=%s' % (group, flow_id, src_zones, dest_zones, bucket)
    return json.loads(result_json)

def remove_sync_group_flow_symmetrical(cluster, group, flow_id, zones = None, bucket = None):
    cmd = ['sync', 'group', 'flow', 'remove', '--group-id', group, '--flow-id' , flow_id, '--flow-type', 'symmetrical']
    if zones:
        cmd += ['--zones=%s' % zones]
    if bucket:
        cmd += ['--bucket', bucket]
    (result_json, retcode) = cluster.admin(cmd)
    if retcode != 0:
        assert False, 'failed to remove sync group flow symmetrical groupid=%s, flow_id=%s, zones=%s, bucket=%s' % (group, flow_id, zones, bucket)
    return json.loads(result_json)

def remove_sync_group_flow_directional(cluster, group, flow_id, src_zones, dest_zones, bucket = None):
    cmd = ['sync', 'group', 'flow', 'remove', '--group-id', group, '--flow-id' , flow_id, '--flow-type', 'directional', '--source-zone=%s' % src_zones, '--dest-zone=%s' % dest_zones]
    if bucket:
        cmd += ['--bucket', bucket]
    (result_json, retcode) = cluster.admin(cmd)
    if retcode != 0:
        assert False, 'failed to remove sync group flow directional groupid=%s, flow_id=%s, src_zones=%s, dest_zones=%s, bucket=%s' % (group, flow_id, src_zones, dest_zones, bucket)
    return json.loads(result_json)

def create_sync_group_pipe(cluster, group, pipe_id, src_zones, dest_zones, bucket = None, args = []):
    cmd = ['sync', 'group', 'pipe', 'create', '--group-id', group, '--pipe-id' , pipe_id, '--source-zones=%s' % src_zones, '--dest-zones=%s' % dest_zones]
    if bucket:
        b_args = '--bucket=' + bucket
        cmd.append(b_args)
    if args:
        cmd += args
    (result_json, retcode) = cluster.admin(cmd)
    if retcode != 0:
        assert False, 'failed to create sync group pipe groupid=%s, pipe_id=%s, src_zones=%s, dest_zones=%s, bucket=%s' % (group, pipe_id, src_zones, dest_zones, bucket)
    return json.loads(result_json)

def remove_sync_group_pipe(cluster, group, pipe_id, bucket = None, args = None):
    cmd = ['sync', 'group', 'pipe', 'remove', '--group-id', group, '--pipe-id' , pipe_id]
    if bucket:
        b_args = '--bucket=' + bucket
        cmd.append(b_args)
    if args:
        cmd.append(args)
    (result_json, retcode) = cluster.admin(cmd)
    if retcode != 0:
        assert False, 'failed to remove sync group pipe groupid=%s, pipe_id=%s, src_zones=%s, dest_zones=%s, bucket=%s' % (group, pipe_id, src_zones, dest_zones, bucket)
    return json.loads(result_json)

def create_zone_bucket(zone):
    b_name = gen_bucket_name()
    log.info('create bucket zone=%s name=%s', zone.name, b_name)
    bucket = zone.create_bucket(b_name)
    return bucket

def create_object(zone_conn, bucket, objname, content):
    bucket_name = bucket.name if hasattr(bucket, 'name') else bucket
    zone_conn.s3_client.put_object(Bucket=bucket_name, Key=objname, Body=content)

def create_objects(zone_conn, bucket, obj_arr, content):
    bucket_name = bucket.name if hasattr(bucket, 'name') else bucket
    for objname in obj_arr:
        zone_conn.s3_client.put_object(Bucket=bucket_name, Key=objname, Body=content)

def check_object_exists(zone_or_client, bucket_name, objname, content=None):
    # handle both zone connection and direct client request
    client = zone_or_client.s3_client if hasattr(zone_or_client, 's3_client') else zone_or_client

    try:
        response = client.get_object(Bucket=bucket_name, Key=objname)
        if content is not None:
            actual_content = response['Body'].read()
            if isinstance(content, str):
                actual_content = actual_content.decode('utf-8')
            assert_equal(actual_content, content)
    except ClientError as e:
        if e.response['Error']['Code'] == 'NoSuchKey':
            assert False, f"Object {objname} does not exist in bucket {bucket_name}"
        raise

def check_objects_exist(zone_or_client, bucket_name, obj_arr, content=None):
    if isinstance(obj_arr, str):
        obj_arr = [obj_arr]
    for objname in obj_arr:
        check_object_exists(zone_or_client, bucket_name, objname, content)

def check_object_not_exists(zone_or_client, bucket_name, objname):
    client = zone_or_client.s3_client if hasattr(zone_or_client, 's3_client') else zone_or_client
    try:
        client.head_object(Bucket=bucket_name, Key=objname)
        assert False, f"Object {objname} should not exist in bucket {bucket_name}"
    except ClientError as e:
        assert e.response['Error']['Code'] == '404'

def check_objects_not_exist(zone_or_client, bucket_name, obj_arr):
    if isinstance(obj_arr, str):
        obj_arr = [obj_arr]
    for objname in obj_arr:
        check_object_not_exists(zone_or_client, bucket_name, objname)

@attr('fails_with_rgw')
@attr('sync_policy')
def test_sync_policy_config_zonegroup():
    """
    test_sync_policy_config_zonegroup:
        test configuration of all sync commands
    """
    zonegroup = realm.master_zonegroup()
    zonegroup_meta_checkpoint(zonegroup)

    zonegroup_conns = ZonegroupConns(zonegroup)
    z1, z2 = zonegroup.zones[0:2]
    c1, c2 = (z1.cluster, z2.cluster)

    zones = z1.name+","+z2.name

    c1.admin(['sync', 'policy', 'get'])

    # (a) zonegroup level
    create_sync_policy_group(c1, "sync-group")
    set_sync_policy_group_status(c1, "sync-group", "enabled")
    get_sync_policy_group(c1, "sync-group")

    get_sync_policy(c1)

    create_sync_group_flow_symmetrical(c1, "sync-group", "sync-flow1", zones)
    create_sync_group_flow_directional(c1, "sync-group", "sync-flow2", z1.name, z2.name)

    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zones, zones)
    get_sync_policy_group(c1, "sync-group")

    zonegroup.period.update(z1, commit=True)

    # (b)  bucket level
    zc1, zc2 = zonegroup_conns.zones[0:2]
    bucket = create_zone_bucket(zc1)
    bucket_name = bucket.name

    create_sync_policy_group(c1, "sync-bucket", "allowed", bucket_name)
    set_sync_policy_group_status(c1, "sync-bucket", "enabled", bucket_name)
    get_sync_policy_group(c1, "sync-bucket", bucket_name)

    get_sync_policy(c1, bucket_name)

    create_sync_group_flow_symmetrical(c1, "sync-bucket", "sync-flow1", zones, bucket_name)
    create_sync_group_flow_directional(c1, "sync-bucket", "sync-flow2", z1.name, z2.name, bucket_name)

    create_sync_group_pipe(c1, "sync-bucket", "sync-pipe", zones, zones, bucket_name)
    get_sync_policy_group(c1, "sync-bucket", bucket_name)

    zonegroup_meta_checkpoint(zonegroup)

    remove_sync_group_pipe(c1, "sync-bucket", "sync-pipe", bucket_name)
    remove_sync_group_flow_directional(c1, "sync-bucket", "sync-flow2", z1.name, z2.name, bucket_name)
    remove_sync_group_flow_symmetrical(c1, "sync-bucket", "sync-flow1", zones, bucket_name)
    remove_sync_policy_group(c1, "sync-bucket", bucket_name)

    get_sync_policy(c1, bucket_name)

    zonegroup_meta_checkpoint(zonegroup)

    remove_sync_group_pipe(c1, "sync-group", "sync-pipe")
    remove_sync_group_flow_directional(c1, "sync-group", "sync-flow2", z1.name, z2.name)
    remove_sync_group_flow_symmetrical(c1, "sync-group", "sync-flow1")
    remove_sync_policy_group(c1, "sync-group")

    get_sync_policy(c1)

    zonegroup.period.update(z1, commit=True)

    return

@attr('fails_with_rgw')
@attr('sync_policy')
def test_sync_flow_symmetrical_zonegroup_all():
    """
    test_sync_flow_symmetrical_zonegroup_all:
        allows sync from all the zones to all other zones (default case)
    """

    zonegroup = realm.master_zonegroup()
    zonegroup_meta_checkpoint(zonegroup)

    zonegroup_conns = ZonegroupConns(zonegroup)

    (zoneA, zoneB) = zonegroup.zones[0:2]
    (zcA, zcB) = zonegroup_conns.zones[0:2]

    c1 = zoneA.cluster

    c1.admin(['sync', 'policy', 'get'])

    zones = zoneA.name + ',' + zoneB.name
    create_sync_policy_group(c1, "sync-group")
    create_sync_group_flow_symmetrical(c1, "sync-group", "sync-flow1", zones)
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zones, zones)
    set_sync_policy_group_status(c1, "sync-group", "enabled")

    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    objnames = ['obj1', 'obj2']
    content = 'asdasd'

    # create bucket & object in all zones
    bucketA = create_zone_bucket(zcA)
    zcA.s3_client.put_object(Bucket=bucketA.name, Key=objnames[0], Body=content)

    bucketB = create_zone_bucket(zcB)
    zcB.s3_client.put_object(Bucket=bucketB.name, Key=objnames[1], Body=content)

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneB, zoneA)

    # verify objects synced
    check_object_exists(zcB, bucketA.name, objnames[0], content)
    check_object_exists(zcA, bucketB.name, objnames[1], content)

    remove_sync_policy_group(c1, "sync-group")
    return

@attr('fails_with_rgw')
@attr('sync_policy')
def test_sync_flow_symmetrical_zonegroup_select():
    """
    test_sync_flow_symmetrical_zonegroup_select:
        allow sync between zoneA & zoneB
        verify zoneC doesnt sync the data
    """

    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    if len(zonegroup.zones) < 3:
        raise SkipTest("test_sync_flow_symmetrical_zonegroup_select skipped. Requires 3 or more zones in master zonegroup.")

    zonegroup_meta_checkpoint(zonegroup)

    (zoneA, zoneB, zoneC) = zonegroup.zones[0:3]
    (zcA, zcB, zcC) = zonegroup_conns.zones[0:3]

    c1 = zoneA.cluster

    # configure sync policy
    zones = zoneA.name + ',' + zoneB.name
    c1.admin(['sync', 'policy', 'get'])
    create_sync_policy_group(c1, "sync-group")
    create_sync_group_flow_symmetrical(c1, "sync-group", "sync-flow", zones)
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zones, zones)
    set_sync_policy_group_status(c1, "sync-group", "enabled")

    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    buckets = []
    content = 'asdasd'

    # create bucketA & objects in zoneA
    objnamesA = ['obj1', 'obj2', 'obj3']
    bucketA = create_zone_bucket(zcA)
    buckets.append(bucketA)
    create_objects(zcA, bucketA, objnamesA, content)

    # create bucketB & objects in zoneB
    objnamesB = ['obj4', 'obj5', 'obj6']
    bucketB = create_zone_bucket(zcB)
    buckets.append(bucketB)
    create_objects(zcB, bucketB, objnamesB, content)

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneB, zoneA)
    zone_data_checkpoint(zoneA, zoneB)

    # verify if objnamesA synced to only zoneB but not zoneC
    check_objects_exist(zcB, bucketA.name, objnamesA, content)
    check_objects_not_exist(zcC, bucketA.name, objnamesA)

    # verify if objnamesB synced to only zoneA but not zoneC
    check_objects_exist(zcA, bucketB.name, objnamesB, content)
    check_objects_not_exist(zcC, bucketB.name, objnamesB)

    remove_sync_policy_group(c1, "sync-group")
    return

@attr('fails_with_rgw')
@attr('sync_policy')
def test_sync_flow_directional_zonegroup_select():
    """
    test_sync_flow_directional_zonegroup_select:
        allow sync from only zoneA to zoneB
        
        verify that data doesn't get synced to zoneC and
        zoneA shouldn't sync data from zoneB either
    """

    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    if len(zonegroup.zones) < 3:
        raise SkipTest("test_sync_flow_directional_zonegroup_select skipped. Requires 3 or more zones in master zonegroup.")

    zonegroup_meta_checkpoint(zonegroup)

    (zoneA, zoneB, zoneC) = zonegroup.zones[0:3]
    (zcA, zcB, zcC) = zonegroup_conns.zones[0:3]

    c1 = zoneA.cluster

    # configure sync policy
    zones = zoneA.name + ',' + zoneB.name
    c1.admin(['sync', 'policy', 'get'])
    create_sync_policy_group(c1, "sync-group")
    create_sync_group_flow_directional(c1, "sync-group", "sync-flow", zoneA.name, zoneB.name)
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zoneA.name, zoneB.name)
    set_sync_policy_group_status(c1, "sync-group", "enabled")

    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    buckets = []
    content = 'asdasd'

    # create bucketA & objects in zoneA
    objnamesA = [ 'obj1', 'obj2', 'obj3' ]
    bucketA = create_zone_bucket(zcA)
    buckets.append(bucketA)
    create_objects(zcA, bucketA, objnamesA, content)

    # create bucketB & objects in zoneB
    objnamesB = [ 'obj4', 'obj5', 'obj6' ]
    bucketB = create_zone_bucket(zcB)
    buckets.append(bucketB)
    create_objects(zcB, bucketB, objnamesB, content)

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneB, zoneA)

    # verify if objnamesA synced to only zoneB but not zoneC
    check_objects_exist(zcB, bucketA.name, objnamesA, content)
    check_objects_not_exist(zcC, bucketA.name, objnamesA)

    # verify if objnamesB are not synced to either zoneA or zoneC
    check_objects_not_exist(zcA, bucketB.name, objnamesB)
    check_objects_not_exist(zcC, bucketB.name, objnamesB)

    """
        verify the same at bucketA level
        configure another policy at bucketA level with src and dest
        zones specified to zoneA and zoneB resp.

        verify zoneA bucketA syncs to zoneB BucketA but not viceversa.
    """
    # reconfigure zonegroup pipe & flow
    remove_sync_group_pipe(c1, "sync-group", "sync-pipe")
    remove_sync_group_flow_directional(c1, "sync-group", "sync-flow", zoneA.name, zoneB.name)
    create_sync_group_flow_symmetrical(c1, "sync-group", "sync-flow1", zones)
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zones, zones)

    # change state to allowed
    set_sync_policy_group_status(c1, "sync-group", "allowed")

    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    # configure sync policy for only bucketA and enable it
    create_sync_policy_group(c1, "sync-bucket", "allowed", bucketA.name)
    create_sync_group_flow_symmetrical(c1, "sync-bucket", "sync-flowA", zones, bucketA.name)
    args = ['--source-bucket=*', '--dest-bucket=*']
    create_sync_group_pipe(c1, "sync-bucket", "sync-pipe", zoneA.name, zoneB.name, bucketA.name, args)
    set_sync_policy_group_status(c1, "sync-bucket", "enabled", bucketA.name)

    get_sync_policy(c1, bucketA.name)

    zonegroup_meta_checkpoint(zonegroup)

    # create objects in bucketA in zoneA and zoneB
    objnamesC = [ 'obj7', 'obj8', 'obj9' ]
    objnamesD = [ 'obj10', 'obj11', 'obj12' ]
    create_objects(zcA, bucketA, objnamesC, content)
    create_objects(zcB, bucketA, objnamesD, content)

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneB, zoneA)

    # verify that objnamesC are synced to bucketA in zoneB
    check_objects_exist(zcB, bucketA.name, objnamesC, content)

    # verify that objnamesD are not synced to bucketA in zoneA
    check_objects_not_exist(zcA, bucketA.name, objnamesD)

    remove_sync_policy_group(c1, "sync-bucket", bucketA.name)
    remove_sync_policy_group(c1, "sync-group")
    return


@attr('fails_with_rgw')
@attr('sync_policy')
def test_sync_single_bucket():
    """
    test_sync_single_bucket:
        Allow data sync for only bucketA but not for other buckets via
        below 2 methods

        (a) zonegroup: symmetrical flow but configure pipe for only bucketA.
        (b) bucket level: configure policy for bucketA
    """

    zonegroup = realm.master_zonegroup()
    zonegroup_meta_checkpoint(zonegroup)

    zonegroup_conns = ZonegroupConns(zonegroup)

    (zoneA, zoneB) = zonegroup.zones[0:2]
    (zcA, zcB) = zonegroup_conns.zones[0:2]

    c1 = zoneA.cluster

    c1.admin(['sync', 'policy', 'get'])

    zones = zoneA.name + ',' + zoneB.name
    get_sync_policy(c1)

    objnames = [ 'obj1', 'obj2', 'obj3' ]
    content = 'asdasd'
    buckets = []

    # create bucketA & bucketB in zoneA
    bucketA = create_zone_bucket(zcA)
    buckets.append(bucketA)
    bucketB = create_zone_bucket(zcA)
    buckets.append(bucketB)

    zonegroup_meta_checkpoint(zonegroup)

    """
        Method (a): configure pipe for only bucketA
    """
    # configure sync policy & pipe for only bucketA
    create_sync_policy_group(c1, "sync-group")
    create_sync_group_flow_symmetrical(c1, "sync-group", "sync-flow1", zones)
    args = ['--source-bucket=' +  bucketA.name, '--dest-bucket=' + bucketA.name]

    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zones, zones, None, args)
    set_sync_policy_group_status(c1, "sync-group", "enabled")
    get_sync_policy(c1)
    zonegroup.period.update(zoneA, commit=True)
    
    sync_info(c1)

    # create objects in bucketA & bucketB
    create_objects(zcA, bucketA, objnames, content)
    create_object(zcA, bucketB, objnames, content)

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneB, zoneA)

    # verify if bucketA objects are synced
    check_objects_exist(zcB, bucketA.name, objnames, content)

    # bucketB objects should not be synced
    check_objects_not_exist(zcB, bucketB.name, objnames)


    """
        Method (b): configure policy at only bucketA level 
    """
    # reconfigure group pipe
    remove_sync_group_pipe(c1, "sync-group", "sync-pipe")
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zones, zones)

    # change state to allowed
    set_sync_policy_group_status(c1, "sync-group", "allowed")

    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)


    # configure sync policy for only bucketA and enable it
    create_sync_policy_group(c1, "sync-bucket", "allowed", bucketA.name)
    create_sync_group_flow_symmetrical(c1, "sync-bucket", "sync-flowA", zones, bucketA.name)
    create_sync_group_pipe(c1, "sync-bucket", "sync-pipe", zones, zones, bucketA.name)
    set_sync_policy_group_status(c1, "sync-bucket", "enabled", bucketA.name)

    get_sync_policy(c1, bucketA.name)

    # create object in bucketA
    create_object(zcA, bucketA, objnames[2], content)

    # create object in bucketA too
    create_object(zcA, bucketB, objnames[2], content)

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneB, zoneA)

    # verify if bucketA objects are synced
    check_object_exists(zcB, bucketA.name, objnames[2], content)

    # bucketB objects should not be synced
    check_object_not_exists(zcB, bucketB.name, objnames[2])

    remove_sync_policy_group(c1, "sync-bucket", bucketA.name)
    remove_sync_policy_group(c1, "sync-group")
    return

@attr('fails_with_rgw')
@attr('sync_policy')
def test_sync_different_buckets():
    """
    test_sync_different_buckets:
        sync zoneA bucketA to zoneB bucketB via below methods

        (a) zonegroup: directional flow but configure pipe for zoneA bucketA to zoneB bucketB
        (b) bucket: configure another policy at bucketA level with pipe set to
        another bucket(bucketB) in target zone.

        sync zoneA bucketA from zoneB bucketB
        (c) configure another policy at bucketA level with pipe set from
        another bucket(bucketB) in source zone.

    """

    zonegroup = realm.master_zonegroup()
    zonegroup_meta_checkpoint(zonegroup)

    zonegroup_conns = ZonegroupConns(zonegroup)

    (zoneA, zoneB) = zonegroup.zones[0:2]
    (zcA, zcB) = zonegroup_conns.zones[0:2]
    zones = zoneA.name + ',' + zoneB.name

    c1 = zoneA.cluster

    c1.admin(['sync', 'policy', 'get'])

    objnames = [ 'obj1', 'obj2' ]
    objnamesB = [ 'obj3', 'obj4' ]
    content = 'asdasd'
    buckets = []

    # create bucketA & bucketB in zoneA
    bucketA = create_zone_bucket(zcA)
    buckets.append(bucketA)
    bucketB = create_zone_bucket(zcA)
    buckets.append(bucketB)

    zonegroup_meta_checkpoint(zonegroup)

    """
        Method (a): zonegroup - configure pipe for only bucketA
    """
    # configure pipe from zoneA bucketA to zoneB bucketB
    create_sync_policy_group(c1, "sync-group")
    create_sync_group_flow_symmetrical(c1, "sync-group", "sync-flow1", zones)
    args = ['--source-bucket=' +  bucketA.name, '--dest-bucket=' + bucketB.name]
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zoneA.name, zoneB.name, None, args)
    set_sync_policy_group_status(c1, "sync-group", "enabled")
    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    # create objects in bucketA
    create_objects(zcA, bucketA, objnames, content)

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneB, zoneA)

    # verify that objects are synced to bucketB in zoneB
    # but not to bucketA
    check_objects_not_exist(zcB, bucketA.name, objnames)
    check_objects_exist(zcB, bucketB.name, objnames, content)

    """
        Method (b): configure policy at only bucketA level with pipe
        set to bucketB in target zone
    """

    remove_sync_group_pipe(c1, "sync-group", "sync-pipe")
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zones, zones)

    # change state to allowed
    set_sync_policy_group_status(c1, "sync-group", "allowed")

    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    # configure sync policy for only bucketA and enable it
    create_sync_policy_group(c1, "sync-bucket", "allowed", bucketA.name)
    create_sync_group_flow_symmetrical(c1, "sync-bucket", "sync-flowA", zones, bucketA.name)
    args = ['--source-bucket=*', '--dest-bucket=' + bucketB.name]
    create_sync_group_pipe(c1, "sync-bucket", "sync-pipeA", zones, zones, bucketA.name, args)
    set_sync_policy_group_status(c1, "sync-bucket", "enabled", bucketA.name)

    get_sync_policy(c1, bucketA.name)

    objnamesC = [ 'obj5', 'obj6' ]

    zonegroup_meta_checkpoint(zonegroup)
    # create objects in bucketA
    create_objects(zcA, bucketA, objnamesC, content)

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneB, zoneA)

    """
    # verify that objects are synced to bucketB in zoneB
    # but not to bucketA
    """
    check_objects_not_exist(zcB, bucketA.name, objnamesC)
    check_objects_exist(zcB, bucketB.name, objnamesC, content)

    remove_sync_policy_group(c1, "sync-bucket", bucketA.name)
    zonegroup_meta_checkpoint(zonegroup)
    get_sync_policy(c1, bucketA.name)

    """
        Method (c): configure policy at only bucketA level with pipe
        set from bucketB in source zone
        verify zoneA bucketA syncs from zoneB BucketB but not bucketA
    """

    # configure sync policy for only bucketA and enable it
    create_sync_policy_group(c1, "sync-bucket", "allowed", bucketA.name)
    create_sync_group_flow_symmetrical(c1, "sync-bucket", "sync-flowA", zones, bucketA.name)
    args = ['--source-bucket=' +  bucketB.name, '--dest-bucket=' + '*']
    create_sync_group_pipe(c1, "sync-bucket", "sync-pipe", zones, zones, bucketA.name, args)
    set_sync_policy_group_status(c1, "sync-bucket", "enabled", bucketA.name)

    get_sync_policy(c1, bucketA.name)

    # create objects in bucketA & B in ZoneB
    objnamesD = [ 'obj7', 'obj8' ]
    objnamesE = [ 'obj9', 'obj10' ]

    create_objects(zcB, bucketA, objnamesD, content)
    create_objects(zcB, bucketB, objnamesE, content)

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneA, zoneB)
    """
    # verify that objects from only bucketB are synced to
    # bucketA in zoneA
    """
    check_objects_not_exist(zcA, bucketA.name, objnamesD)
    check_objects_exist(zcA, bucketA.name, objnamesE, content)

    remove_sync_policy_group(c1, "sync-bucket", bucketA.name)
    remove_sync_policy_group(c1, "sync-group")
    return

@attr('fails_with_rgw')
@attr('sync_policy')
def test_sync_multiple_buckets_to_single():
    """
    test_sync_multiple_buckets_to_single:
        directional flow
        (a) pipe: sync zoneA bucketA,bucketB to zoneB bucketB

        (b) configure another policy at bucketA level with pipe configured
        to sync from multiple buckets (bucketA & bucketB)

        verify zoneA bucketA & bucketB syncs to zoneB BucketB
    """

    zonegroup = realm.master_zonegroup()
    zonegroup_meta_checkpoint(zonegroup)

    zonegroup_conns = ZonegroupConns(zonegroup)

    (zoneA, zoneB) = zonegroup.zones[0:2]
    (zcA, zcB) = zonegroup_conns.zones[0:2]
    zones = zoneA.name + ',' + zoneB.name

    c1 = zoneA.cluster

    c1.admin(['sync', 'policy', 'get'])

    objnamesA = [ 'obj1', 'obj2' ]
    objnamesB = [ 'obj3', 'obj4' ]
    content = 'asdasd'
    buckets = []

    # create bucketA & bucketB in zoneA
    bucketA = create_zone_bucket(zcA)
    buckets.append(bucketA)
    bucketB = create_zone_bucket(zcA)
    buckets.append(bucketB)

    zonegroup_meta_checkpoint(zonegroup)

    # configure pipe from zoneA bucketA,bucketB to zoneB bucketB
    create_sync_policy_group(c1, "sync-group")
    create_sync_group_flow_directional(c1, "sync-group", "sync-flow", zoneA.name, zoneB.name)
    source_buckets = [ bucketA.name, bucketB.name ]
    for source_bucket in source_buckets:
        args = ['--source-bucket=' +  source_bucket, '--dest-bucket=' + bucketB.name]
        create_sync_group_pipe(c1, "sync-group", "sync-pipe-%s" % source_bucket, zoneA.name, zoneB.name, None, args)

    set_sync_policy_group_status(c1, "sync-group", "enabled")
    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    # create objects in bucketA & bucketB
    create_objects(zcA, bucketA, objnamesA, content)
    create_objects(zcA, bucketB, objnamesB, content)

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneB, zoneA)

    # verify that both zoneA bucketA & bucketB objects are synced to
    # bucketB in zoneB but not to bucketA
    check_objects_not_exist(zcB, bucketA.name, objnamesA)
    check_objects_not_exist(zcB, bucketA.name, objnamesB)

    check_objects_exist(zcB, bucketB.name, objnamesA, content)
    check_objects_exist(zcB, bucketB.name, objnamesB, content)

    """
        Method (b): configure at bucket level
    """
    # reconfigure pipe & flow
    for source_bucket in source_buckets:
        remove_sync_group_pipe(c1, "sync-group", "sync-pipe-%s" % source_bucket)
    remove_sync_group_flow_directional(c1, "sync-group", "sync-flow", zoneA.name, zoneB.name)
    create_sync_group_flow_symmetrical(c1, "sync-group", "sync-flow1", zones)
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zones, zones)

    # change state to allowed
    set_sync_policy_group_status(c1, "sync-group", "allowed")

    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    objnamesC = [ 'obj5', 'obj6' ]
    objnamesD = [ 'obj7', 'obj8' ]

    # configure sync policy for only bucketA and enable it
    create_sync_policy_group(c1, "sync-bucket", "allowed", bucketA.name)
    create_sync_group_flow_symmetrical(c1, "sync-bucket", "sync-flowA", zones, bucketA.name)
    source_buckets = [ bucketA.name, bucketB.name ]
    for source_bucket in source_buckets:
        args = ['--source-bucket=' +  source_bucket, '--dest-bucket=' + '*']
        create_sync_group_pipe(c1, "sync-bucket", "sync-pipe-%s" % source_bucket, zoneA.name, zoneB.name, bucketA.name, args)

    set_sync_policy_group_status(c1, "sync-bucket", "enabled", bucketA.name)

    get_sync_policy(c1)

    zonegroup_meta_checkpoint(zonegroup)
    # create objects in bucketA
    create_objects(zcA, bucketA, objnamesC, content)
    create_objects(zcA, bucketB, objnamesD, content)

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneB, zoneA)

    # verify that both zoneA bucketA & bucketB objects are synced to
    # bucketA in zoneB but not to bucketB
    check_objects_not_exist(zcB, bucketB.name, objnamesC)
    check_objects_not_exist(zcB, bucketB.name, objnamesD)

    check_objects_exist(zcB, bucketA.name, objnamesC, content)
    check_objects_exist(zcB, bucketA.name, objnamesD, content)

    remove_sync_policy_group(c1, "sync-bucket", bucketA.name)
    remove_sync_policy_group(c1, "sync-group")
    return

@attr('fails_with_rgw')
@attr('sync_policy')
def test_sync_single_bucket_to_multiple():
    """
    test_sync_single_bucket_to_multiple:
        directional flow
        (a) pipe: sync zoneA bucketA to zoneB bucketA & bucketB

        (b) configure another policy at bucketA level with pipe configured
        to sync to multiple buckets (bucketA & bucketB)

        verify zoneA bucketA syncs to zoneB bucketA & bucketB
    """

    zonegroup = realm.master_zonegroup()
    zonegroup_meta_checkpoint(zonegroup)

    zonegroup_conns = ZonegroupConns(zonegroup)

    (zoneA, zoneB) = zonegroup.zones[0:2]
    (zcA, zcB) = zonegroup_conns.zones[0:2]
    zones = zoneA.name + ',' + zoneB.name

    c1 = zoneA.cluster

    c1.admin(['sync', 'policy', 'get'])

    objnamesA = [ 'obj1', 'obj2' ]
    content = 'asdasd'
    buckets = []

    # create bucketA & bucketB in zoneA
    bucketA = create_zone_bucket(zcA)
    buckets.append(bucketA)
    bucketB = create_zone_bucket(zcA)
    buckets.append(bucketB)

    zonegroup_meta_checkpoint(zonegroup)

    # configure pipe from zoneA bucketA to zoneB bucketA, bucketB
    create_sync_policy_group(c1, "sync-group")
    create_sync_group_flow_symmetrical(c1, "sync-group", "sync-flow1", zones)

    dest_buckets = [ bucketA.name, bucketB.name ]
    for dest_bucket in dest_buckets:
        args = ['--source-bucket=' +  bucketA.name, '--dest-bucket=' + dest_bucket]
        create_sync_group_pipe(c1, "sync-group", "sync-pipe-%s" % dest_bucket, zoneA.name, zoneB.name, None, args)

    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zoneA.name, zoneB.name, None, args)
    set_sync_policy_group_status(c1, "sync-group", "enabled")
    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    # create objects in bucketA
    create_objects(zcA, bucketA, objnamesA, content)

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneB, zoneA)

    # verify that objects from zoneA bucketA are synced to both
    # bucketA & bucketB in zoneB
    check_objects_exist(zcB, bucketA.name, objnamesA, content)
    check_objects_exist(zcB, bucketB.name, objnamesA, content)

    """
        Method (b): configure at bucket level
    """
    remove_sync_group_pipe(c1, "sync-group", "sync-pipe")
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", '*', '*')

    # change state to allowed
    set_sync_policy_group_status(c1, "sync-group", "allowed")

    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    objnamesB = [ 'obj3', 'obj4' ]

    # configure sync policy for only bucketA and enable it
    create_sync_policy_group(c1, "sync-bucket", "allowed", bucketA.name)
    create_sync_group_flow_symmetrical(c1, "sync-bucket", "sync-flowA", zones, bucketA.name)
    dest_buckets = [ bucketA.name, bucketB.name ]
    for dest_bucket in dest_buckets:
        args = ['--source-bucket=' + '*', '--dest-bucket=' + dest_bucket]
        create_sync_group_pipe(c1, "sync-bucket", "sync-pipe-%s" % dest_bucket, zoneA.name, zoneB.name, bucketA.name, args)

    set_sync_policy_group_status(c1, "sync-bucket", "enabled", bucketA.name)

    get_sync_policy(c1)

    zonegroup_meta_checkpoint(zonegroup)
    # create objects in bucketA
    create_objects(zcA, bucketA, objnamesB, content)

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneB, zoneA)

    # verify that objects from zoneA bucketA are synced to both
    # bucketA & bucketB in zoneB
    check_objects_exist(zcB, bucketA.name, objnamesB, content)
    check_objects_exist(zcB, bucketB.name, objnamesB, content)

    remove_sync_policy_group(c1, "sync-bucket", bucketA.name)
    remove_sync_policy_group(c1, "sync-group")
    return

def stop_2nd_rgw(zonegroup):
    rgw_down = False
    for z in zonegroup.zones:
        if len(z.gateways) <= 1:
            continue
        z.gateways[1].stop()
        log.info('gateway stopped zone=%s gateway=%s', z.name, z.gateways[1].endpoint())
        rgw_down = True
    return rgw_down

def start_2nd_rgw(zonegroup):
    for z in zonegroup.zones:
        if len(z.gateways) <= 1:
            continue
        z.gateways[1].start()
        log.info('gateway started zone=%s gateway=%s', z.name, z.gateways[1].endpoint())

@attr('fails_with_rgw')
@attr('rgw_down')
def test_bucket_create_rgw_down():
    zonegroup = realm.master_zonegroup()
    try:
        if not stop_2nd_rgw(zonegroup):
            raise SkipTest("test_bucket_create_rgw_down skipped. More than one rgw needed in any one or multiple zone(s).")

        zonegroup_conns = ZonegroupConns(zonegroup)
        buckets, _ = create_bucket_per_zone(zonegroup_conns, 2)
        zonegroup_meta_checkpoint(zonegroup)

        for zone in zonegroup_conns.zones:
            assert check_all_buckets_exist(zone, buckets)

    finally:
        start_2nd_rgw(zonegroup)

@attr('fails_with_rgw')
@attr('rgw_down')
def test_bucket_remove_rgw_down():
    zonegroup = realm.master_zonegroup()
    try:
        if not stop_2nd_rgw(zonegroup):
            raise SkipTest("test_bucket_remove_rgw_down skipped. More than one rgw needed in any one or multiple zone(s).")

        zonegroup_conns = ZonegroupConns(zonegroup)
        buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns, 2)
        zonegroup_meta_checkpoint(zonegroup)

        for zone in zonegroup_conns.zones:
            assert check_all_buckets_exist(zone, buckets)

        for zone, bucket_name in zone_bucket:
            zone.s3_client.delete_bucket(Bucket=bucket.name)

        zonegroup_meta_checkpoint(zonegroup)

        for zone in zonegroup_conns.zones:
            assert check_all_buckets_dont_exist(zone, buckets)

    finally:
        start_2nd_rgw(zonegroup)

@attr('fails_with_rgw')
@attr('rgw_down')
def test_object_sync_rgw_down():
    zonegroup = realm.master_zonegroup()
    try:
        if not stop_2nd_rgw(zonegroup):
            raise SkipTest("test_object_sync_rgw_down skipped. More than one rgw needed in any one or multiple zone(s).")

        test_object_sync()
    finally:
        start_2nd_rgw(zonegroup)

@attr('fails_with_rgw')
@attr('rgw_down')
def test_object_delete_rgw_down():
    zonegroup = realm.master_zonegroup()
    try:
        if not stop_2nd_rgw(zonegroup):
            raise SkipTest("test_object_delete_rgw_down skipped. More than one rgw needed in any one or multiple zone(s).")

        test_object_delete()
    finally:
        start_2nd_rgw(zonegroup)

@attr('fails_with_rgw')
@attr('rgw_down')
def test_concurrent_versioned_object_incremental_sync_rgw_down():
    zonegroup = realm.master_zonegroup()
    try:
        if not stop_2nd_rgw(zonegroup):
            raise SkipTest("test_concurrent_versioned_object_incremental_sync_rgw_down skipped. More than one rgw needed in any one or multiple zone(s).")

        test_concurrent_versioned_object_incremental_sync()
    finally:
        start_2nd_rgw(zonegroup)

@attr('fails_with_rgw')
@attr('rgw_down')
def test_suspended_delete_marker_full_sync_rgw_down():
    zonegroup = realm.master_zonegroup()
    try:
        if not stop_2nd_rgw(zonegroup):
            raise SkipTest("test_suspended_delete_marker_full_sync_rgw_down skipped. More than one rgw needed in any one or multiple zone(s).")

        test_suspended_delete_marker_full_sync()
    finally:
        start_2nd_rgw(zonegroup)

@attr('fails_with_rgw')
@attr('rgw_down')
def test_bucket_acl_rgw_down():
    zonegroup = realm.master_zonegroup()
    try:
        if not stop_2nd_rgw(zonegroup):
            raise SkipTest("test_bucket_acl_rgw_down skipped. More than one rgw needed in any one or multiple zone(s).")

        test_bucket_acl()
    finally:
        start_2nd_rgw(zonegroup)

@attr('fails_with_rgw')
@attr('rgw_down')
def test_bucket_sync_enable_right_after_disable_rgw_down():
    zonegroup = realm.master_zonegroup()
    try:
        if not stop_2nd_rgw(zonegroup):
            raise SkipTest("test_bucket_sync_enable_right_after_disable_rgw_down skipped. More than one rgw needed in any one or multiple zone(s).")

        test_bucket_sync_enable_right_after_disable()
    finally:
        start_2nd_rgw(zonegroup)

@attr('fails_with_rgw')
@attr('rgw_down')
def test_multipart_object_sync_rgw_down():
    zonegroup = realm.master_zonegroup()
    try:
        if not stop_2nd_rgw(zonegroup):
            raise SkipTest("test_multipart_object_sync_rgw_down skipped. More than one rgw needed in any one or multiple zone(s).")

        test_multipart_object_sync()
    finally:
        start_2nd_rgw(zonegroup)

@attr('fails_with_rgw')
@attr('rgw_down')
def test_bucket_sync_run_basic_incremental_rgw_down():
    zonegroup = realm.master_zonegroup()
    try:
        if not stop_2nd_rgw(zonegroup):
            raise SkipTest("test_bucket_sync_run_basic_incremental_rgw_down skipped. More than one rgw needed in any one or multiple zone(s).")

        test_bucket_sync_run_basic_incremental()
    finally:
        start_2nd_rgw(zonegroup)

@attr('fails_with_rgw')
@attr('rgw_down')
def test_role_sync_rgw_down():
    zonegroup = realm.master_zonegroup()
    try:
        if not stop_2nd_rgw(zonegroup):
            raise SkipTest("test_role_sync_rgw_down skipped. More than one rgw needed in any one or multiple zone(s).")

        test_role_sync()
    finally:
        start_2nd_rgw(zonegroup)

@attr('fails_with_rgw')
@attr('rgw_down')
def test_bucket_full_sync_after_data_sync_init_rgw_down():
    zonegroup = realm.master_zonegroup()
    try:
        if not stop_2nd_rgw(zonegroup):
            raise SkipTest("test_bucket_full_sync_after_data_sync_init_rgw_down skipped. More than one rgw needed in any one or multiple zone(s).")

        test_bucket_full_sync_after_data_sync_init()
    finally:
        start_2nd_rgw(zonegroup)

@attr('fails_with_rgw')
@attr('rgw_down')
def test_sync_policy_config_zonegroup_rgw_down():
    zonegroup = realm.master_zonegroup()
    try:
        if not stop_2nd_rgw(zonegroup):
            raise SkipTest("test_sync_policy_config_zonegroup_rgw_down skipped. More than one rgw needed in any one or multiple zone(s).")

        test_sync_policy_config_zonegroup()
    finally:
        start_2nd_rgw(zonegroup)

@attr('fails_with_rgw')
@attr('rgw_down')
def test_sync_flow_symmetrical_zonegroup_all_rgw_down():
    zonegroup = realm.master_zonegroup()
    try:
        if not stop_2nd_rgw(zonegroup):
            raise SkipTest("test_sync_flow_symmetrical_zonegroup_all_rgw_down skipped. More than one rgw needed in any one or multiple zone(s).")

        test_sync_flow_symmetrical_zonegroup_all()
    finally:
        start_2nd_rgw(zonegroup)

def test_topic_notification_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_meta_checkpoint(zonegroup)
    # let wait for users and other settings to sync across all zones.
    time.sleep(config.checkpoint_delay)
    # create topics in each zone.
    zonegroup_conns = ZonegroupConns(zonegroup)
    topic_arns, zone_topic = create_topic_per_zone(zonegroup_conns)
    log.debug("topic_arns: %s", topic_arns)

    zonegroup_meta_checkpoint(zonegroup)

    # verify topics exists in all zones
    for conn in zonegroup_conns.zones:
        topic_list = conn.list_topics()
        log.debug("topics for zone=%s = %s", conn.name, topic_list)
        assert_equal(len(topic_list), len(topic_arns))
        for topic_arn_map in topic_list:
            assert_true(topic_arn_map['TopicArn'] in topic_arns)

    # verify the queue of each persistent topic exists in all zones. topics
    # created on another zone reach this one through metadata sync, and
    # "topic dump" fails if any of the queue shards is missing
    for conn in zonegroup_conns.zones:
        for topic_arn in topic_arns:
            topic_name = topic_arn.split(':')[-1]
            cmd = ['topic', 'dump', '--topic', topic_name,
                   '--account-id', user.account] + conn.zone.zone_args()
            _, retcode = conn.zone.cluster.admin(cmd, check_retcode=False, read_only=True)
            assert_equal(retcode, 0, 'topic dump failed for zone=%s topic=%s' % (conn.name, topic_name))

    # create a bucket
    bucket = zonegroup_conns.rw_zones[0].create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # create bucket_notification in each zone.
    notification_ids = []
    num = 1
    for zone_conn, topic_arn in zone_topic:
        noti_id = "bn" + '-' + run_prefix + '-' + str(num)
        notification_ids.append(noti_id)
        topic_conf = {'Id': noti_id,
                      'TopicArn': topic_arn,
                      'Events': ['s3:ObjectCreated:*']
                     }
        num += 1
        log.info('creating bucket notification for zone=%s name=%s', zone_conn.name, noti_id)
        zone_conn.create_notification(bucket.name, [topic_conf])
    zonegroup_meta_checkpoint(zonegroup)

    # verify notifications exists in all zones
    for conn in zonegroup_conns.zones:
        notification_list = conn.list_notifications(bucket.name)
        log.debug("notifications for zone=%s = %s", conn.name, notification_list)
        assert_equal(len(notification_list), len(topic_arns))
        for notification in notification_list:
            assert_true(notification['Id'] in notification_ids)

    # verify bucket_topic mapping
    # create a new bucket and subcribe it to first topic.
    bucket_2 = zonegroup_conns.rw_zones[0].create_bucket(gen_bucket_name())
    notif_id = "bn-2" + '-' + run_prefix
    topic_conf = {'Id': notif_id,
                  'TopicArn': topic_arns[0],
                  'Events': ['s3:ObjectCreated:*']
                  }
    zonegroup_conns.rw_zones[0].create_notification(bucket_2.name, [topic_conf])
    zonegroup_meta_checkpoint(zonegroup)
    for conn in zonegroup_conns.zones:
        topics = get_topics(conn.zone)
        for topic in topics:
            if topic['arn'] == topic_arns[0]:
                assert_equal(len(topic['subscribed_buckets']), 2)
                assert_true(bucket_2.name in topic['subscribed_buckets'])
            else:
                assert_equal(len(topic['subscribed_buckets']), 1)
            assert_true(bucket.name in topic['subscribed_buckets'])

    # delete the 2nd bucket and verify the mapping is removed.
    zonegroup_conns.rw_zones[0].delete_bucket(bucket_2.name)
    zonegroup_meta_checkpoint(zonegroup)
    for conn in zonegroup_conns.zones:
        topics = get_topics(conn.zone)
        for topic in topics:
            assert_equal(len(topic['subscribed_buckets']), 1)
        '''TODO(Remove the break once the https://tracker.ceph.com/issues/20802
           is fixed, as the secondary site bucket instance info is currently not
           getting deleted coz of the bug hence the bucket-topic mapping
           deletion is not invoked on secondary sites.)'''
        break

    # delete notifications
    zonegroup_conns.rw_zones[0].delete_notifications(bucket.name)
    log.debug('Deleting all notifications for  bucket=%s', bucket.name)
    zonegroup_meta_checkpoint(zonegroup)

    # verify notification deleted in all zones
    for conn in zonegroup_conns.zones:
        notification_list = conn.list_notifications(bucket.name)
        assert_equal(len(notification_list), 0)

    # delete topics
    for zone_conn, topic_arn in zone_topic:
        log.debug('deleting topic zone=%s arn=%s', zone_conn.name, topic_arn)
        zone_conn.delete_topic(topic_arn)
    zonegroup_meta_checkpoint(zonegroup)

    # verify topics deleted in all zones
    for conn in zonegroup_conns.zones:
        topic_list = conn.list_topics()
        assert_equal(len(topic_list), 0)

def test_account_metadata_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    inline_policy = json.dumps({'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Action': 's3:*', 'Resource': '*'}]})
    managed_policy_arn = 'arn:aws:iam::aws:policy/AmazonS3FullAccess'

    for source_conn in zonegroup_conns.rw_zones:
        iam = source_conn.iam_conn
        name = source_conn.name
        # create user, add access key, user policy, managed policy
        iam.create_user(UserName=name)
        iam.create_access_key(UserName=name)
        iam.put_user_policy(UserName=name, PolicyName='Allow', PolicyDocument=inline_policy)
        iam.attach_user_policy(UserName=name, PolicyArn=managed_policy_arn)
        # create group, group policy, managed policy, add user to group
        iam.create_group(GroupName=name)
        iam.put_group_policy(GroupName=name, PolicyName='Allow', PolicyDocument=inline_policy)
        iam.attach_group_policy(GroupName=name, PolicyArn=managed_policy_arn)
        iam.add_user_to_group(GroupName=name, UserName=name)
        # create role, role policy, managed policy
        iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Principal': {'AWS': 'arn:aws:iam:::user/testuser'}, 'Action': ['sts:AssumeRole']}]}))
        iam.put_role_policy(RoleName=name, PolicyName='Allow', PolicyDocument=inline_policy)
        iam.attach_role_policy(RoleName=name, PolicyArn=managed_policy_arn)
        iam.create_open_id_connect_provider(ClientIDList=['clientid'],
                                            ThumbprintList=['3768084dfb3d2b68b7897bf5f565da8efEXAMPLE'],
                                            Url=f'http://{name}.example.com')

    realm_meta_checkpoint(realm)

    # check that all users/groups/roles are equal across all zones
    for source_conn, target_conn in combinations(zonegroup_conns.zones, 2):
        if target_conn.zone.has_roles():
            check_roles_eq(source_conn, target_conn)
            check_users_eq(source_conn, target_conn)
            check_groups_eq(source_conn, target_conn)
            check_oidc_providers_eq(source_conn, target_conn)

    for source_conn in zonegroup_conns.rw_zones:
        iam = source_conn.iam_conn
        name = source_conn.name

        iam.delete_open_id_connect_provider(
            OpenIDConnectProviderArn=f'arn:aws:iam::RGW11111111111111111:oidc-provider/{name}.example.com')

        iam.detach_role_policy(RoleName=name, PolicyArn=managed_policy_arn)
        iam.delete_role_policy(RoleName=name, PolicyName='Allow')
        iam.delete_role(RoleName=name)

        iam.remove_user_from_group(GroupName=name, UserName=name)
        iam.detach_group_policy(GroupName=name, PolicyArn=managed_policy_arn)
        iam.delete_group_policy(GroupName=name, PolicyName='Allow')
        iam.delete_group(GroupName=name)

        iam.detach_user_policy(UserName=name, PolicyArn=managed_policy_arn)
        iam.delete_user_policy(UserName=name, PolicyName='Allow')
        key_id = iam.list_access_keys(UserName=name)['AccessKeyMetadata'][0]['AccessKeyId']
        iam.delete_access_key(UserName=name, AccessKeyId=key_id)
        iam.delete_user(UserName=name)

    realm_meta_checkpoint(realm)

    # check that all users/groups/roles are equal across all zones
    for source_conn, target_conn in combinations(zonegroup_conns.zones, 2):
        if target_conn.zone.has_roles():
            check_roles_eq(source_conn, target_conn)
            check_users_eq(source_conn, target_conn)
            check_groups_eq(source_conn, target_conn)
            check_oidc_providers_eq(source_conn, target_conn)

def get_bucket_read_tracker(zone_conn, bucket_name):
    """ radosgw-admin runs as its own process"""
    cmd = ['bucket', 'stats', '--bucket', bucket_name] + zone_conn.zone.zone_args()
    stats_json, retcode = zone_conn.zone.cluster.admin(cmd, read_only=True)
    assert(retcode == 0)
    return json.loads(stats_json)['read_tracker']

def test_secondary_local_write_races_meta_sync():
    """
    https://tracker.ceph.com/issues/80389

    In a multisite setup, when user updates metadata in secondary cluster:
       1. forwards the metadata to master
       2. increase the version number and applies on its cluster
       3. receive the master's version from sync and apply the change and set
          master's versions as its version.(It does not increase)

    When multiple metadata happens in secondary cluster, a race condition between
    local PUT and sync PUT cause the metadata version to move backward instead of
    forward.
    """
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    cluster = secondary.zone.cluster
    delay_sec = 60
    config_delay = 10

    def set_meta_sync_delay(enabled):
        if enabled:
            cluster.ceph_admin(['config', 'set', 'client', 'rgw_inject_delay_sec', str(delay_sec)])
            cluster.ceph_admin(['config', 'set', 'client', 'rgw_inject_delay_pattern', 'delay_meta_sync_bucket_instance_store'])
        else:
            cluster.ceph_admin(['config', 'rm', 'client', 'rgw_inject_delay_sec'])
            cluster.ceph_admin(['config', 'rm', 'client', 'rgw_inject_delay_pattern'])
        # sleep so that delay config can reach the radosgw
        time.sleep(config_delay)

    bucket = primary.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # the ver trace in the comments below is the unfixed run.
    # master ver=1, secondary ver=1
    ver_0 = get_bucket_read_tracker(secondary, bucket.name)

    try:
        # short poll so the sync worker picks up each mdlog entry within a
        # second or two instead of waiting out the default interval.
        cluster.ceph_admin(['config', 'set', 'client', 'rgw_meta_sync_poll_interval', '1'])
        set_meta_sync_delay(True)

        secondary.s3_client.put_bucket_versioning(
            Bucket=bucket.name,
            VersioningConfiguration={'Status': 'Enabled'})

        # master ver=2, secondary ver=2. entry #1 is fetched carrying master
        # ver=2, then held for delay_sec.
        ver_1 = get_bucket_read_tracker(secondary, bucket.name)
        assert ver_1 > ver_0, 'local write #1 should advance ver'

        # let the sync worker fetch entry #1 and enter the injected delay.
        time.sleep(15)

        # drop the delay injection so entry#2 is applied immediately.
        set_meta_sync_delay(False)

        secondary.s3_client.put_bucket_versioning(
            Bucket=bucket.name,
            VersioningConfiguration={'Status': 'Suspended'})

        # master ver=3, secondary ver=3. entry #2 is not delayed and stores
        # right away; cls_version_set holds it at 3, the fix would increase it.
        ver_2 = get_bucket_read_tracker(secondary, bucket.name)
        assert ver_2 > ver_1, 'local write #2 should advance ver further'

        # entry #1 still holds master ver=2 and stores last, so it decides the
        # final value: without the fix cls_version_set stamps the stale 2.
        ver_3 = ver_2
        for _ in range(config.checkpoint_retries):
            ver_3 = get_bucket_read_tracker(secondary, bucket.name)
            if ver_3 != ver_2:
                break
            time.sleep(config.checkpoint_delay)
    finally:
        set_meta_sync_delay(False)
        cluster.ceph_admin(['config', 'rm', 'client', 'rgw_meta_sync_poll_interval'])

    # if ver did not change, entry #1 was never stored.
    assert ver_3 != ver_2, \
        'entry #1 delayed store never landed, delay injection had no effect'

    assert ver_3 > ver_2, \
        'ver moved backward (%d -> %d): metadata sync applied an older ' \
        'version on top of a newer local write' % (ver_2, ver_3)

    zonegroup_meta_checkpoint(zonegroup)

@attr('copy_object')
def test_copy_object_same_bucket():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', bucket.name)

    objname = 'dummy'

    # upload a dummy object and wait for sync.
    primary.s3_client.put_object(Bucket=bucket.name, Key=objname, Body='foo')
    zonegroup_meta_checkpoint(zonegroup)

    zonegroup_data_checkpoint(zonegroup_conns)
    log.debug('created object=%s', objname)

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # copy object on primary zone
    primary.s3_client.copy_object(
        Bucket=bucket.name,
        CopySource={'Bucket': bucket.name, 'Key': objname},
        Key=objname + '-copy1'
    )

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # copy object on secondary zone
    secondary.s3_client.copy_object(
        Bucket=bucket.name,
        Key=objname + '-copy2',
        CopySource={'Bucket': bucket.name, 'Key': objname}
    )

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

@attr('copy_object')
def test_copy_object_replacing_tagging():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]

    bucket = primary.create_bucket(gen_bucket_name())
    objname = 'dummy'

    primary.s3_client.put_object(Bucket=bucket.name, Key=objname, Body='foo', Tagging='key1=value1&key2=value2')
    zonegroup_meta_checkpoint(zonegroup)
    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    primary.s3_client.copy_object(
        Bucket=bucket.name,
        CopySource={'Bucket': bucket.name, 'Key': objname},
        Key=objname + '-copy',
        TaggingDirective='REPLACE',
        Tagging='key3=value3&key4=value4'
    )

    zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    expected = [{'Key': 'key3', 'Value': 'value3'}, {'Key': 'key4', 'Value': 'value4'}]
    for zone in zonegroup_conns.rw_zones:
        response = zone.s3_client.get_object_tagging(Bucket=bucket.name, Key=objname + '-copy')
        assert_equal(response['TagSet'], expected)

@attr('copy_object')
def test_copy_object_different_bucket():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]
    secondary = zonegroup_conns.rw_zones[1]

    source_bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', source_bucket.name)

    objname = 'dummy'

    # upload a dummy object and wait for sync.
    primary.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zonegroup_meta_checkpoint(zonegroup)
    
    zonegroup_bucket_checkpoint(zonegroup_conns, source_bucket.name)
    
    # create destination bucket
    dest_bucket = primary.create_bucket(gen_bucket_name())
    log.debug('created bucket=%s', dest_bucket.name)
    
    zonegroup_meta_checkpoint(zonegroup)
            
    # copy object on primary zone
    primary.s3_client.copy_object(
        Bucket=dest_bucket.name,
        Key=objname + '-copy',
        CopySource={'Bucket': source_bucket.name, 'Key': objname}
    )
    
    zonegroup_bucket_checkpoint(zonegroup_conns, dest_bucket.name)

def test_bucket_create_location_constraint():
    for zonegroup in realm.current_period.zonegroups:
        zonegroup_conns = ZonegroupConns(zonegroup)
        for zg in realm.current_period.zonegroups:
            z = zonegroup_conns.rw_zones[0]
            bucket_name = gen_bucket_name()
            if zg.name == zonegroup.name:
                # my zonegroup should pass
                z.s3_client.create_bucket(Bucket=bucket_name, CreateBucketConfiguration={'LocationConstraint': zg.name})
                # check bucket location
                response = z.s3_client.get_bucket_location(Bucket=bucket_name)
                assert_equal(response['LocationConstraint'], zg.name)
            else:
                # other zonegroup should fail with 400
                try:
                    z.s3_client.create_bucket(
                        Bucket=bucket_name,
                        CreateBucketConfiguration={'LocationConstraint': zg.name})
                    assert False, "expected 400 error"
                except ClientError as e:
                    assert e.response['ResponseMetadata']['HTTPStatusCode'] == 400

def test_timestamp_based_epochs():
    """
    test_timestamp_based_epochs:
        the test generates objects/instance in both zones: for each of NUM_OBJECTS NUM_VERSIONS are generated;
        then it waits for the replication to finish and then lists objects/instances in both zones and checks
        that the instances there are listed are in chronological order, with the expectation that without
        time-based epochs the listed order of object versions won't be chronological; with the time-based epochs
        the order should be strictly chronological
    """
    class ObjVersion:
        def __init__ (self, name: str, instance: str, mtime: datetime, ver_epoch: int):
            self.name = name
            self.instance = instance
            self.mtime = mtime
            self.ver_epoch = ver_epoch

    def __eq__ (self, other):
        return (self.name == other.name and
                self.instance == other.instance and
                self.mtime == other.mtime and
                self.ver_epoch == other.ver_epoch)

    def parse_bucket_list_output (data: Any) -> Dict[str, List[ObjVersion]]:
        """
        Parses output of the 'radosgw-admin bucket-list --bucket <name> --format json' command.
        :param output:
        :return:
        """
        if not isinstance(data, list):
            raise ValueError("Expected a list of entries in JSON input")

        results: Dict[str, List[ObjVersion]] = {}
        for entry in data:
            if not isinstance(entry, dict):
                continue

            name = entry["name"]
            instance = entry["instance"]
            mtime = entry.get("meta", {}).get("mtime")
            ver_epoch = entry["versioned_epoch"]

            obj_ver= ObjVersion(name, instance, mtime, ver_epoch)
            if results.get(name) is None:
                results[name] = []
            results[name].append(obj_ver)

        return results

    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.rw_zones[0]

    NUM_OBJECTS = 10
    NUM_VERSIONS = 100

    source_bucket = primary.create_bucket(gen_bucket_name())
    log.info('created bucket=%s', source_bucket.name)

    def create_bucket_objects (zone):
        client = zone.s3_client
        log.info(f"Creating objects for {client.meta.endpoint_url} in bucket {source_bucket.name}")
        for i in range(0, NUM_OBJECTS):
            for vid in range(0, NUM_VERSIONS):
                key=f"obj-{i}.txt"
                response=client.put_object(Key=key, Body=f"This is version {vid}", Bucket=source_bucket.name)
                log.info(f"Instance {key} ({response['ResponseMetadata']['HTTPHeaders']['x-amz-version-id']}) created @ {client.meta.endpoint_url}")
            log.info(f"{NUM_VERSIONS} versions created for object {key} on {client.meta.endpoint_url}")


    # list all objects/versions in the zone and check that their versions are listed in the
    # chronological order - from the newest to the oldest;
    def check_modification_history(zone) -> Dict[str, int]:
        response = bucket_list(zone, source_bucket.name)
        obj_versions = parse_bucket_list_output(response)

        # use this map to keep track of status checks for each object
        obj_status = {f"obj-{oid}.txt" : -1 for oid in range(NUM_OBJECTS)}
        expected_num_versions_per_obj = NUM_VERSIONS * len(zonegroup_conns.rw_zones)
        for obj_name, versions in obj_versions.items():
            log.info(f"Checking object {obj_name}'s' history - there are {len(versions)} versions")
            assert len(versions) == expected_num_versions_per_obj, \
                f"Number of versions ({len(versions)}) for {obj_name} does not match the expected number {expected_num_versions_per_obj}"
            prev_version = versions[0]
            out_of_order_versions = 0
            for idx in range(1, len(versions)):
                version = versions[idx]
                # prior to the timestamp-based epochs we used integer based epochs which are not based on the modification time of the
                # object; so whenever there is an epoch collision we might see that an older object might appear in the bucket
                # listing before the newer one - which is the problem which timestamp-based epochs solve (by increasing epoch
                # resolution significantly thus making epoch collisions virtually impossible); nevertheless, if the 2 versions
                # were created at the exact same time we still rely on the version id to determine which one appears first
                # (more recent) in the modification history even though both have the same timestamp;
                if version.ver_epoch == prev_version.ver_epoch and version.mtime > prev_version.mtime:
                    log.error(f"Version {obj_name}:{version.instance} is newer than {obj_name}:{prev_version.instance} but is listed later in the history")
                    out_of_order_versions += 1
                elif version.ver_epoch + 1 == prev_version.ver_epoch:
                    log.warning(f"Version {version.instance} is just 1ns apart from {prev_version.instance}")

                prev_version = version

            obj_status[obj_name] = out_of_order_versions
            if out_of_order_versions==0:
                log.info(f"{obj_name}: OK")
            else:
                log.warning(f"{obj_name}: {out_of_order_versions} versions are out of order")

        return obj_status

    def set_bucket_versioning(state: bool):
        primary.s3_client.put_bucket_versioning(Bucket=source_bucket.name, VersioningConfiguration=
        {'Status': 'Enabled' if state else 'Disabled'})

    set_bucket_versioning(True)

    # wait for those changes to propagate to the secondary zone;
    zonegroup_meta_checkpoint(zonegroup)

    threads = [threading.Thread(target=create_bucket_objects, args=[zone]) for zone in zonegroup_conns.rw_zones]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # polls bucket sync status for all zones in the zonegroup until they catch up with the checkpoint
    zonegroup_bucket_checkpoint(zonegroup_conns, source_bucket.name)

    # now check modification history in each zone
    threads = [threading.Thread(target=check_modification_history, args=[zone.zone])
               for zone in zonegroup_conns.rw_zones]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # check the results
    for zone in zonegroup_conns.rw_zones:
        log.info(f"Checking modification history for zone {zone.name}")
        obj_status = check_modification_history(zone.zone)
        for name, out_of_order_versions in obj_status.items():
            if out_of_order_versions == 0:
                log.info(f"Object {name}: history OK")
            elif out_of_order_versions == -1:
                assert False, f"Object {name}: has no versions"
            else:
                assert False, f"Object {name}: found {out_of_order_versions} versions which are out of order"

def bucket_check_olh(zone, bucket, args = None):
    cmd = ['bucket', 'check', 'olh', '--bucket', bucket, '--dump-keys', '--hide-progress'] + (args or [])
    keys, _ = zone.cluster.admin(cmd + zone.zone_args(), read_only=True)
    return json.loads(keys)

def bucket_check_unlinked(zone, bucket, args = None):
    cmd = ['bucket', 'check', 'unlinked', '--bucket', bucket, '--dump-keys', '--hide-progress'] + (args or [])
    keys, _ = zone.cluster.admin(cmd + zone.zone_args(), read_only=True)
    return json.loads(keys)

def bucket_lc_process(zone, bucket, args = None):
    cmd = ['lc', 'process', '--bucket', bucket] + (args or [])
    zone.cluster.admin(cmd + zone.zone_args())

def test_versioned_lifecycle_deletes():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    # use a lifecycle policy that removes all versions
    lifecycle = {
        "Rules": [{
            "ID": "ExpireVersions",
            "Status": "Enabled",
            "Prefix": "",
            "Expiration": {
                "ExpiredObjectDeleteMarker": True
            },
            "NoncurrentVersionExpiration": {
                "NoncurrentDays": 1
            }
        }]
    }

    # create a versioned bucket on each zone
    buckets, zone_bucket = create_bucket_per_zone(zonegroup_conns)

    for zone, bucket in zone_bucket:
        zone.s3_client.put_bucket_versioning(Bucket=bucket.name, VersioningConfiguration={'Status': 'Enabled'})
    realm_meta_checkpoint(realm)

    for zone, bucket in zone_bucket:
        zone.s3_client.put_bucket_lifecycle_configuration(Bucket=bucket.name, LifecycleConfiguration=lifecycle)
    realm_meta_checkpoint(realm)

    # upload lots of objects/versions
    NUM_OBJECTS = 20
    NUM_VERSIONS = 20

    for zone, bucket in zone_bucket:
        for i in range(0, NUM_OBJECTS):
            key = f"obj-{i}.txt"
            for vid in range(0, NUM_VERSIONS):
                zone.s3_client.put_object(Bucket=bucket.name, Key=key, Body=f"This is version {vid}")
            # create a delete marker for each name
            zone.s3_client.delete_object(Bucket=bucket.name, Key=key)
        log.info(f"Finished uploads on zone={zone.name} bucket={bucket.name}")

    # wait for all uploads to sync
    for _, bucket in zone_bucket:
        zonegroup_bucket_checkpoint(zonegroup_conns, bucket.name)

    # run lifecycle on each zone to expire all versions. lifecycle changes aren't replicated,
    # so we don't wait for bucket checkpoints before validating the results
    for zone, bucket in zone_bucket:
        # apply NoncurrentVersionExpiration and verify that all Versions were removed
        bucket_lc_process(zone.zone, bucket.name, ['--rgw-lc-debug-interval=1'])
        response = zone.s3_client.list_object_versions(Bucket=bucket.name)
        assert 'Versions' not in response
        assert 'DeleteMarkers' in response

        # apply ExpiredObjectDeleteMarker and verify that all DeleteMarkers were removed
        bucket_lc_process(zone.zone, bucket.name, ['--rgw-lc-debug-interval=1'])
        response = zone.s3_client.list_object_versions(Bucket=bucket.name)
        assert 'Versions' not in response
        assert 'DeleteMarkers' not in response

        # check for orphaned index entries
        olh = bucket_check_olh(zone.zone, bucket.name)
        assert len(olh) == 0
        unlinked = bucket_check_unlinked(zone.zone, bucket.name)
        assert len(unlinked) == 0

def run_per_zonegroup(func):
    def wrapper(*args, **kwargs):
        for zonegroup in realm.current_period.zonegroups:
            func(zonegroup, *args, **kwargs)

    return wrapper

def allow_bucket_replication(function):
    def wrapper(*args, **kwargs):
        zonegroup = realm.master_zonegroup()
        if len(zonegroup.zones) < 2:
            raise SkipTest("More than one zone needed in any one or multiple zone(s).")

        zones = ",".join([z.name for z in zonegroup.zones])
        z = zonegroup.zones[0]
        c = z.cluster

        create_sync_policy_group(c, "sync-group")
        create_sync_group_flow_symmetrical(c, "sync-group", "sync-flow", zones)
        create_sync_group_pipe(c, "sync-group", "sync-pipe", zones, zones)

        zonegroup.period.update(z, commit=True)
        realm_meta_checkpoint(realm)

        try:
            function(*args, **kwargs)
        finally:
            remove_sync_group_pipe(c, "sync-group", "sync-pipe")
            remove_sync_group_flow_symmetrical(c, "sync-group", "sync-flow")
            remove_sync_policy_group(c, "sync-group")

            zonegroup.period.update(z, commit=True)
            realm_meta_checkpoint(realm)

    return wrapper

@allow_bucket_replication
def test_bucket_replication_normal():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    response = source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                }
            }]
        }
    )
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo', Tagging='key1=value1')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object exists in destination bucket
    res = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(res['TagCount'], 1)
    assert_equal(res['Body'].read().decode('utf-8'), 'foo')

@allow_bucket_replication
def test_bucket_replication_normal_delete():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    response = source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                }
            }]
        }
    )
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    time.sleep(config.checkpoint_delay)
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object exists in destination bucket
    response = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(response['Body'].read().decode('utf-8'), 'foo')

    # delete object on source
    source.s3_client.delete_object(Bucket=source_bucket.name, Key=objname)
    time.sleep(config.checkpoint_delay)
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object does not exist in destination bucket
    try:
        dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
        assert False, "Expected NoSuchKey error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'NoSuchKey'

@allow_bucket_replication
def test_bucket_replication_normal_deletemarker():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    # enable versioning
    source.s3_client.put_bucket_versioning(
        Bucket=source_bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    dest_bucket = dest.create_bucket(gen_bucket_name())
    # enable versioning
    dest.s3_client.put_bucket_versioning(
        Bucket=dest_bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    response = source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                }
            }]
        }
    )
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object exists in destination bucket
    response = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(response['Body'].read().decode('utf-8'), 'foo')

    # delete object on source
    source.s3_client.delete_object(Bucket=source_bucket.name, Key=objname)
    time.sleep(config.checkpoint_delay)
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object does not exist in destination bucket
    try:
        dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
        assert False, "Expected NoSuchKey error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'NoSuchKey'

@allow_bucket_replication
def test_bucket_replication_alt_user_forbidden():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_alt_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    response = source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                }
            }]
        }
    )
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object does not exist in destination bucket
    try:
        dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
        assert False, "Expected NoSuchKey error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'NoSuchKey'

@allow_bucket_replication
def test_bucket_replication_alt_user():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_alt_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    response = source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                    'AccessControlTranslation': {
                        'Owner': non_account_alt_user.id,
                    },
                }
            }]
        }
    )
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    # give access to user to write to alt user's bucket
    dest.s3_client.put_bucket_policy(
        Bucket=dest_bucket.name,
        Policy=json.dumps({
            'Version': '2012-10-17',
            'Statement': [{
                'Effect': 'Allow',
                'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                'Action': 's3:ReplicateObject',
                'Resource': f'arn:aws:s3:::{dest_bucket.name}/*',
            }]
        })
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo', Tagging='key1=value1')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object exists in destination bucket
    res = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(res['TagCount'], 1)
    assert_equal(res['Body'].read().decode('utf-8'), 'foo')

@allow_bucket_replication
def test_bucket_replication_reject_versioning_identical():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    dest_bucket = dest.create_bucket(gen_bucket_name())
    source.s3_client.put_bucket_versioning(
        Bucket=source_bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    try:
        source.s3_client.put_bucket_replication(
            Bucket=source_bucket.name,
            ReplicationConfiguration={
                'Role': '',
                'Rules': [{
                    'ID': 'rule1',
                    'Status': 'Enabled',
                    'Destination': {
                        'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                    }
                }]
            })
        assert False, "Expected 400 error"
    except ClientError as e:
        assert e.response['ResponseMetadata']['HTTPStatusCode'] == 400

@allow_bucket_replication
def test_bucket_replication_reject_objectlock_identical():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    dest_bucket_name = gen_bucket_name()
    dest.s3_client.create_bucket(Bucket=dest_bucket_name, ObjectLockEnabledForBucket=True)
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    try:
        source.s3_client.put_bucket_replication(
            Bucket=source_bucket.name,
            ReplicationConfiguration={
                'Role': '',
                'Rules': [{
                    'ID': 'rule1',
                    'Status': 'Enabled',
                    'Destination': {
                        'Bucket': f'arn:aws:s3:::{dest_bucket_name}',
                    }
                }]
            })
        assert False, "Expected 400 error"
    except ClientError as e:
        assert e.response['ResponseMetadata']['HTTPStatusCode'] == 400

@allow_bucket_replication
def test_bucket_replication_non_versioned_to_versioned():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    response = source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [
                {
                    'ID': 'rule1',
                    'Status': 'Enabled',
                    'Destination': {
                        'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                    }
                }
            ]
        }
    )
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    zonegroup_meta_checkpoint(zonegroup)

    # enable versioning on destination bucket
    dest.s3_client.put_bucket_versioning(
        Bucket=dest_bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object not exists in destination bucket
    try:
        dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
        assert False, "Expected NoSuchKey error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'NoSuchKey'

@allow_bucket_replication
def test_bucket_replication_versioned_to_non_versioned():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    response = source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [
                {
                    'ID': 'rule1',
                    'Status': 'Enabled',
                    'Destination': {
                        'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                    }
                }
            ]
        }
    )
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    zonegroup_meta_checkpoint(zonegroup)

    # enable versioning on source bucket
    source.s3_client.put_bucket_versioning(
        Bucket=source_bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object not exists in destination bucket
    try:
        dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
        assert False, "Expected NoSuchKey error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'NoSuchKey'

@allow_bucket_replication
def test_bucket_replication_lock_enabled_to_lock_disabled():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_rw_zones[1]

    source_bucket_name = gen_bucket_name()
    source.create_bucket(source_bucket_name)
    # enabled versioning
    source.s3_client.put_bucket_versioning(
        Bucket=source_bucket_name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    dest_bucket = dest.create_bucket(gen_bucket_name())
    # enabled versioning
    dest.s3_client.put_bucket_versioning(
        Bucket=dest_bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    source.s3_client.put_bucket_replication(
        Bucket=source_bucket_name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                }
            }]
        }
    )
    zonegroup_meta_checkpoint(zonegroup)

    # enable object lock on source bucket
    source.s3_client.put_object_lock_configuration(
        Bucket=source_bucket_name,
        ObjectLockConfiguration={
            'ObjectLockEnabled': 'Enabled',
            'Rule': {
                'DefaultRetention': {
                    'Mode': 'GOVERNANCE',
                    'Days': 1
                }
            }
        }
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket_name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object does not exist in destination bucket
    try:
        dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
        assert False, "Expected NoSuchKey error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'NoSuchKey'

@allow_bucket_replication
def test_bucket_replication_lock_disabled_to_lock_enabled():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    # enabled versioning
    source.s3_client.put_bucket_versioning(
        Bucket=source_bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    dest_bucket_name = gen_bucket_name()
    dest.create_bucket(dest_bucket_name)
    # enabled versioning
    dest.s3_client.put_bucket_versioning(
        Bucket=dest_bucket_name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket_name}',
                }
            }]
        }
    )
    zonegroup_meta_checkpoint(zonegroup)

    # enable object lock on destination bucket
    dest.s3_client.put_object_lock_configuration(
        Bucket=dest_bucket_name,
        ObjectLockConfiguration={
            'ObjectLockEnabled': 'Enabled',
            'Rule': {
                'DefaultRetention': {
                    'Mode': 'GOVERNANCE',
                    'Days': 1
                }
            }
        }
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object does not exist in destination bucket
    try:
        dest.s3_client.get_object(Bucket=dest_bucket_name, Key=objname)
        assert False, "Expected NoSuchKey error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'NoSuchKey'

@attr('sync_policy')
@attr('fails_with_rgw')
def test_bucket_delete_with_zonegroup_sync_policy_directional():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    zonegroup_meta_checkpoint(zonegroup)

    (zoneA, zoneB) = zonegroup.zones[0:2]
    (zcA, zcB) = zonegroup_conns.zones[0:2]

    c1 = zoneA.cluster

    zones = zoneA.name + ',' + zoneB.name
    c1.admin(['sync', 'policy', 'get'])
    create_sync_policy_group(c1, "sync-group")
    create_sync_group_flow_directional(c1, "sync-group", "sync-flow1", zoneA.name, zoneB.name)
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zoneA.name, zoneB.name)
    set_sync_policy_group_status(c1, "sync-group", "enabled")

    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    bucketA = create_zone_bucket(zcA)

    time.sleep(config.checkpoint_delay)
    zonegroup_meta_checkpoint(zonegroup)

    objnameA = 'a'
    objnameB = 'b'

    zcA.s3_client.put_object(Bucket=bucketA.name, Key=objnameA, Body='foo')
    zcB.s3_client.put_object(Bucket=bucketA.name, Key=objnameB, Body='foo')

    zonegroup_meta_checkpoint(zonegroup)
    zone_bucket_checkpoint(zoneB, zoneA, bucketA.name)
    zone_data_checkpoint(zoneB, zoneA)

    # verify sync
    check_object_exists(zcB, bucketA.name, objnameA, 'foo')
    check_object_not_exists(zcA, bucketA.name, objnameB)

    log.debug('deleting object on zone A')
    zcA.s3_client.delete_object(Bucket=bucketA.name, Key=objnameA)
    zone_bucket_checkpoint(zoneB, zoneA, bucketA.name)

    # delete bucket - should fail
    log.debug('deleting bucket')
    try:
        zcA.s3_client.delete_bucket(Bucket=bucketA.name)
        assert False, "Expected BucketNotEmpty error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'BucketNotEmpty'

    assert check_all_buckets_exist(zcA, [bucketA.name])
    assert check_all_buckets_exist(zcB, [bucketA.name])

    # retry after deleting object from zone B
    log.debug('deleting object on zone B')
    zcB.s3_client.delete_object(Bucket=bucketA.name, Key=objnameB)
    time.sleep(config.checkpoint_delay)

    log.debug('retry deleting bucket')
    zcA.s3_client.delete_bucket(Bucket=bucketA.name)

    zonegroup_meta_checkpoint(zonegroup)

    assert check_all_buckets_dont_exist(zcA, [bucketA.name])
    assert check_all_buckets_dont_exist(zcB, [bucketA.name])

    remove_sync_policy_group(c1, "sync-group")
    return

@attr('sync_policy')
@attr('fails_with_rgw')
def test_bucket_delete_with_bucket_sync_policy_directional():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    zonegroup_meta_checkpoint(zonegroup)

    (zoneA, zoneB) = zonegroup.zones[0:2]
    (zcA, zcB) = zonegroup_conns.zones[0:2]

    c1 = zoneA.cluster

    zones = zoneA.name + ',' + zoneB.name
    c1.admin(['sync', 'policy', 'get'])
    create_sync_policy_group(c1, "sync-group")
    create_sync_group_flow_symmetrical(c1, "sync-group", "sync-flow", zones)
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zoneA.name, zoneB.name)
    set_sync_policy_group_status(c1, "sync-group", "allowed")

    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    bucketA = create_zone_bucket(zcA)
    create_sync_policy_group(c1, "sync-bucket", "allowed", bucketA.name)
    create_sync_group_flow_directional(c1, "sync-bucket", "sync-flow-bucket", zoneA.name, zoneB.name, bucketA.name)
    create_sync_group_pipe(c1, "sync-bucket", "sync-pipe", zoneA.name, zoneB.name, bucketA.name)
    set_sync_policy_group_status(c1, "sync-bucket", "enabled", bucketA.name)

    get_sync_policy(c1, bucketA.name)
    time.sleep(config.checkpoint_delay)

    zonegroup_meta_checkpoint(zonegroup)

    objnameA = 'a'
    objnameB = 'b'

    zcA.s3_client.put_object(Bucket=bucketA.name, Key=objnameA, Body='foo')
    zcB.s3_client.put_object(Bucket=bucketA.name, Key=objnameB, Body='foo')

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneB, zoneA)

    check_object_exists(zcB, bucketA.name, objnameA, 'foo')
    check_object_not_exists(zcA, bucketA.name, objnameB)

    log.debug('deleting object on zone A')
    zcA.s3_client.delete_object(Bucket=bucketA.name, Key=objnameA)
    zone_bucket_checkpoint(zoneB, zoneA, bucketA.name)

    log.debug('deleting bucket')
    try:
        zcA.s3_client.delete_bucket(Bucket=bucketA.name)
        assert False, "Expected BucketNotEmpty error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'BucketNotEmpty'

    assert check_all_buckets_exist(zcA, [bucketA.name])
    assert check_all_buckets_exist(zcB, [bucketA.name])

    log.debug('deleting object on zone B')
    zcB.s3_client.delete_object(Bucket=bucketA.name, Key=objnameB)
    time.sleep(config.checkpoint_delay)

    log.debug('retry deleting bucket')
    zcA.s3_client.delete_bucket(Bucket=bucketA.name)

    zonegroup_meta_checkpoint(zonegroup)

    assert check_all_buckets_dont_exist(zcA, [bucketA.name])
    assert check_all_buckets_dont_exist(zcB, [bucketA.name])
    
    remove_sync_policy_group(c1, "sync-group")
    return

@attr('sync_policy')
@attr('fails_with_rgw')
def test_bucket_delete_with_bucket_sync_policy_symmetric():

    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    zonegroup_meta_checkpoint(zonegroup)

    (zoneA, zoneB) = zonegroup.zones[0:2]
    (zcA, zcB) = zonegroup_conns.zones[0:2]

    c1 = zoneA.cluster

    # configure sync policy
    zones = zoneA.name + ',' + zoneB.name
    c1.admin(['sync', 'policy', 'get'])
    create_sync_policy_group(c1, "sync-group")
    create_sync_group_flow_symmetrical(c1, "sync-group", "sync-flow", zones)
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zones, zones)
    set_sync_policy_group_status(c1, "sync-group", "allowed")

    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    """
        configure symmetrical policy at bucketA level with src and dest
        zones specified to zoneA and zoneB resp.
    """

    # configure sync policy for only bucketA and enable it
    bucketA = create_zone_bucket(zcA)
    buckets = []
    buckets.append(bucketA)
    create_sync_policy_group(c1, "sync-bucket", "allowed", bucketA.name)
    create_sync_group_flow_symmetrical(c1, "sync-bucket", "sync-flow-bucket", zones, bucketA.name)
    create_sync_group_pipe(c1, "sync-bucket", "sync-pipe", zones, zones, bucketA.name)
    set_sync_policy_group_status(c1, "sync-bucket", "enabled", bucketA.name)

    get_sync_policy(c1, bucketA.name)

    zonegroup_meta_checkpoint(zonegroup)

    # create bucketA and objects in zoneA and zoneB
    objnameA = 'a'
    objnameB = 'b'

    # upload object in each zone and wait for sync.
    zcA.s3_client.put_object(Bucket=bucketA.name, Key=objnameA, Body='foo')
    zcB.s3_client.put_object(Bucket=bucketA.name, Key=objnameB, Body='foo')

    zone_bucket_checkpoint(zoneA, zoneB, bucketA.name)
    zone_data_checkpoint(zoneB, zoneA)

    log.debug('deleting object A')
    zcA.s3_client.delete_object(Bucket=bucketA.name, Key=objnameA)

    log.debug('deleting object B')
    zcA.s3_client.delete_object(Bucket=bucketA.name, Key=objnameB)

    zone_bucket_checkpoint(zoneA, zoneB, bucketA.name)
    zone_data_checkpoint(zoneB, zoneA)

    # delete bucket on zoneA.
    log.debug('deleting bucket')
    zcA.s3_client.delete_bucket(Bucket=bucketA.name)
    zonegroup_meta_checkpoint(zonegroup)

    assert check_all_buckets_dont_exist(zcA, [bucketA.name])
    assert check_all_buckets_dont_exist(zcB, [bucketA.name])
    remove_sync_policy_group(c1, "sync-group")
    return

@attr('sync_policy')
@attr('fails_with_rgw')
def test_bucket_delete_with_zonegroup_sync_policy_symmetric():

    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    zonegroup_meta_checkpoint(zonegroup)

    (zoneA, zoneB) = zonegroup.zones[0:2]
    (zcA, zcB) = zonegroup_conns.zones[0:2]

    c1 = zoneA.cluster

    # configure symmetric sync policy
    zones = zoneA.name + ',' + zoneB.name
    c1.admin(['sync', 'policy', 'get'])
    create_sync_policy_group(c1, "sync-group")
    create_sync_group_flow_symmetrical(c1, "sync-group", "sync-flow", zones)
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zones, zones)
    set_sync_policy_group_status(c1, "sync-group", "enabled")

    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    # configure sync policy for only bucketA and enable it
    bucketA = create_zone_bucket(zcA)
    buckets = []
    buckets.append(bucketA)

    time.sleep(config.checkpoint_delay)
    zonegroup_meta_checkpoint(zonegroup)

    # create bucketA and objects in zoneA and zoneB
    objnameA = 'a'
    objnameB = 'b'

    # upload object in each zone and wait for sync.
    zcA.s3_client.put_object(Bucket=bucketA.name, Key=objnameA, Body='foo')
    zcB.s3_client.put_object(Bucket=bucketA.name, Key=objnameB, Body='foo')

    zone_data_checkpoint(zoneB, zoneA)
    zone_bucket_checkpoint(zoneA, zoneB, bucketA.name)

    log.debug('deleting object A')
    zcA.s3_client.delete_object(Bucket=bucketA.name, Key=objnameA)

    log.debug('deleting object B')
    zcA.s3_client.delete_object(Bucket=bucketA.name, Key=objnameB)

    zone_bucket_checkpoint(zoneA, zoneB, bucketA.name)
    zone_data_checkpoint(zoneB, zoneA)

    # delete bucket on zoneA.
    log.debug('deleting bucket')
    zcA.s3_client.delete_bucket(Bucket=bucketA.name)
    zonegroup_meta_checkpoint(zonegroup)

    assert check_all_buckets_dont_exist(zcA, [bucketA.name])
    assert check_all_buckets_dont_exist(zcB, [bucketA.name])

    remove_sync_flow(c1, "sync-group", "sync-flow", "symmetrical")
    remove_sync_policy_group(c1, "sync-group")
    return

@attr('sync_policy')
@attr('fails_with_rgw')
def test_delete_bucket_with_zone_opt_out():
    """
    test_delete_bucket_with_zone_opt_out:
        allow sync between zoneA & zoneB
        verify zoneC doesnt sync the data
        test delete bucket
    """

    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    if len(zonegroup.zones) < 3:
        raise SkipTest("test_sync_flow_symmetrical_zonegroup_select skipped. Requires 3 or more zones in master zonegroup.")

    zonegroup_meta_checkpoint(zonegroup)

    (zoneA, zoneB, zoneC) = zonegroup.zones[0:3]
    (zcA, zcB, zcC) = zonegroup_conns.zones[0:3]

    c1 = zoneA.cluster

    # configure sync policy
    zones = zoneA.name + ',' + zoneB.name
    c1.admin(['sync', 'policy', 'get'])
    create_sync_policy_group(c1, "sync-group")
    create_sync_group_flow_symmetrical(c1, "sync-group", "sync-flow", zones)
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zones, zones)
    set_sync_policy_group_status(c1, "sync-group", "enabled")

    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    bucketA = create_zone_bucket(zcA)
    buckets = []
    buckets.append(bucketA)

    time.sleep(config.checkpoint_delay)
    zonegroup_meta_checkpoint(zonegroup)

    # create bucketA and objects in zoneA and zoneB
    objnameA = 'a'
    objnameB = 'b'

    # upload object in zone A and zone C
    zcA.s3_client.put_object(Bucket=bucketA.name, Key=objnameA, Body='foo')
    zcC.s3_client.put_object(Bucket=bucketA.name, Key=objnameB, Body='foo')

    zonegroup_meta_checkpoint(zonegroup)
    zone_data_checkpoint(zoneB, zoneA)

    # verify that objnameA is synced to zoneB but not zoneC
    check_object_exists(zcB, bucketA.name, objnameA, 'foo')
    check_object_not_exists(zcC, bucketA.name, objnameA)
    
    # verify that objnameB is not synced to either zoneA or zoneB
    check_object_not_exists(zcA, bucketA.name, objnameB)
    check_object_not_exists(zcB, bucketA.name, objnameB)

    log.debug('deleting object on zone A')
    zcA.s3_client.delete_object(Bucket=bucketA.name, Key=objnameA)

    zone_bucket_checkpoint(zoneA, zoneB, bucketA.name)

    # delete bucket on zoneA. it should fail to delete because zoneC still has objnameB
    log.debug('deleting bucket')
    try:
        zcA.s3_client.delete_bucket(Bucket=bucketA.name)
        assert False, "Expected BucketNotEmpty error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'BucketNotEmpty'

    assert check_all_buckets_exist(zcA, buckets)
    assert check_all_buckets_exist(zcC, buckets)

    # retry deleting bucket after removing the object from zone C. should succeed
    log.debug('deleting object on zone C')
    zcC.s3_client.delete_object(Bucket=bucketA.name, Key=objnameB)
    time.sleep(config.checkpoint_delay)

    log.debug('retry deleting bucket')
    zcA.s3_client.delete_bucket(Bucket=bucketA.name)

    zonegroup_meta_checkpoint(zonegroup)

    assert check_all_buckets_dont_exist(zcA, buckets)
    assert check_all_buckets_dont_exist(zcC, buckets)

    remove_sync_policy_group(c1, "sync-group")

    return

@attr('sync_policy')
@attr('fails_with_rgw')
def test_bucket_delete_with_sync_policy_object_prefix():

    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    zonegroup_meta_checkpoint(zonegroup)

    (zoneA, zoneB) = zonegroup.zones[0:2]
    (zcA, zcB) = zonegroup_conns.zones[0:2]

    c1 = zoneA.cluster

    # configure sync policy
    zones = zoneA.name + ',' + zoneB.name
    c1.admin(['sync', 'policy', 'get'])
    create_sync_policy_group(c1, "sync-group")
    create_sync_group_flow_symmetrical(c1, "sync-group", "sync-flow", zones)
    create_sync_group_pipe(c1, "sync-group", "sync-pipe", zones, zones)
    set_sync_policy_group_status(c1, "sync-group", "allowed")

    zonegroup.period.update(zoneA, commit=True)
    get_sync_policy(c1)

    """
        configure symmetrical policy at bucketA level with src and dest
        and apply object prefix filtering
    """

    # configure sync policy for only bucketA with an object prefix filter
    bucketA = create_zone_bucket(zcA)
    buckets = []
    buckets.append(bucketA)
    create_sync_policy_group(c1, "sync-bucket", "allowed", bucketA.name)
    create_sync_group_flow_symmetrical(c1, "sync-bucket", "sync-flow-bucket", zones, bucketA.name)
    args = ['--prefix=test-']
    create_sync_group_pipe(c1, "sync-bucket", "sync-pipe", zones, zones, bucketA.name, args)
    set_sync_policy_group_status(c1, "sync-bucket", "enabled", bucketA.name)

    get_sync_policy(c1, bucketA.name)

    zonegroup_meta_checkpoint(zonegroup)

    # create bucketA and objects in zoneA and zoneB
    objnameA = 'test-a'
    objnameB = 'b'

    # upload object in each zone and wait for sync.
    zcA.s3_client.put_object(Bucket=bucketA.name, Key=objnameA, Body='foo')
    zcB.s3_client.put_object(Bucket=bucketA.name, Key=objnameB, Body='foo')

    zone_bucket_checkpoint(zoneA, zoneB, bucketA.name)
    zone_data_checkpoint(zoneB, zoneA)
    
    # verify that objnameA is synced to zoneB
    check_object_exists(zcB, bucketA.name, objnameA, 'foo')

    # verify that objnameB is not synced to zoneA
    check_object_not_exists(zcA, bucketA.name, objnameB)

    log.debug('deleting object A')
    zcA.s3_client.delete_object(Bucket=bucketA.name, Key=objnameA)

    zone_bucket_checkpoint(zoneA, zoneB, bucketA.name)
    zone_data_checkpoint(zoneB, zoneA)

    # delete bucket on zoneA. it should fail to delete because zoneB still has objnameB
    log.debug('deleting bucket')
    try:
        zcA.s3_client.delete_bucket(Bucket=bucketA.name)
        assert False, "Expected BucketNotEmpty error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'BucketNotEmpty'

    assert check_all_buckets_exist(zcA, buckets)
    assert check_all_buckets_exist(zcB, buckets)

    remove_sync_policy_group(c1, "sync-group")

    return

@run_per_zonegroup
def test_copy_obj_between_zonegroups(zonegroup):
    if len(realm.current_period.zonegroups) < 2:
        raise SkipTest('need at least 2 zonegroups to run this test')

    source_zone = ZonegroupConns(zonegroup).rw_zones[0]
    source_bucket = source_zone.create_bucket(gen_bucket_name())

    objname = 'dummy'

    for zg in realm.current_period.zonegroups:
        if zg.name == zonegroup.name:
            continue

        dest_zone = ZonegroupConns(zg).rw_zones[0]
        dest_bucket = dest_zone.create_bucket(gen_bucket_name())
        realm_meta_checkpoint(realm)

        obj_sizes = [4096, 8 * 1024 * 1024]
        for size in obj_sizes:
            source_zone.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='x' * size)

            # copy object
            dest_zone.s3_client.copy_object(
                Bucket=dest_bucket.name,
                CopySource=f'{source_bucket.name}/{objname}',
                Key=objname
            )

            # verify
            response = dest_zone.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
            assert_equal(response['Body'].read().decode('utf-8'), 'x' * size)

@allow_bucket_replication
def test_bucket_replication_alt_user_delete_forbidden():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_alt_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    response = source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                    'AccessControlTranslation': {
                        'Owner': non_account_alt_user.id,
                    },
                }
            }]
        }
    )
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    # give access to user to write to alt user's bucket
    dest.s3_client.put_bucket_policy(
        Bucket=dest_bucket.name,
        Policy=json.dumps({
            'Version': '2012-10-17',
            'Statement': [{
                'Effect': 'Allow',
                'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                'Action': 's3:ReplicateObject',
                'Resource': f'arn:aws:s3:::{dest_bucket.name}/*',
            }]
        })
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object exists in destination bucket
    response = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(response['Body'].read().decode('utf-8'), 'foo')

    # delete object on source
    source.s3_client.delete_object(Bucket=source_bucket.name, Key=objname)
    time.sleep(config.checkpoint_delay)
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object does exist in destination bucket
    response = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(response['Body'].read().decode('utf-8'), 'foo')

@allow_bucket_replication
def test_bucket_replication_alt_user_delete():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_alt_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    response = source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                    'AccessControlTranslation': {
                        'Owner': non_account_alt_user.id,
                    },
                }
            }]
        }
    )
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    # give access to user to write to alt user's bucket
    dest.s3_client.put_bucket_policy(
        Bucket=dest_bucket.name,
        Policy=json.dumps({
            'Version': '2012-10-17',
            'Statement': [{
                'Effect': 'Allow',
                'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                'Action': ['s3:ReplicateObject', 's3:ReplicateDelete'],
                'Resource': f'arn:aws:s3:::{dest_bucket.name}/*',
            }]
        })
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object exists in destination bucket
    response = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(response['Body'].read().decode('utf-8'), 'foo')

    # delete object on source
    source.s3_client.delete_object(Bucket=source_bucket.name, Key=objname)
    time.sleep(config.checkpoint_delay)
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object does not exist in destination bucket
    try:
        dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
        assert False, "Expected NoSuchKey error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'NoSuchKey'

@allow_bucket_replication
def test_bucket_replication_alt_user_deletemarker_forbidden():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_alt_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    # enable versioning
    source.s3_client.put_bucket_versioning(
        Bucket=source_bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    dest_bucket = dest.create_bucket(gen_bucket_name())
    # enable versioning
    dest.s3_client.put_bucket_versioning(
        Bucket=dest_bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    response = source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                    'AccessControlTranslation': {
                        'Owner': non_account_alt_user.id,
                    },
                }
            }]
        }
    )
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    # give access to user to write to alt user's bucket
    dest.s3_client.put_bucket_policy(
        Bucket=dest_bucket.name,
        Policy=json.dumps({
            'Version': '2012-10-17',
            'Statement': [{
                'Effect': 'Allow',
                'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                'Action': 's3:ReplicateObject',
                'Resource': f'arn:aws:s3:::{dest_bucket.name}/*',
            }]
        })
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object exists in destination bucket
    response = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(response['Body'].read().decode('utf-8'), 'foo')

    # delete object on source
    source.s3_client.delete_object(Bucket=source_bucket.name, Key=objname)
    time.sleep(config.checkpoint_delay)
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object does exist in destination bucket
    response = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(response['Body'].read().decode('utf-8'), 'foo')

@allow_bucket_replication
def test_bucket_replication_alt_user_deletemarker():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_alt_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    # enable versioning
    source.s3_client.put_bucket_versioning(
        Bucket=source_bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    dest_bucket = dest.create_bucket(gen_bucket_name())
    # enable versioning
    dest.s3_client.put_bucket_versioning(
        Bucket=dest_bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    response = source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                    'AccessControlTranslation': {
                        'Owner': non_account_alt_user.id,
                    },
                }
            }]
        }
    )
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    # give access to user to write to alt user's bucket
    dest.s3_client.put_bucket_policy(
        Bucket=dest_bucket.name,
        Policy=json.dumps({
            'Version': '2012-10-17',
            'Statement': [{
                'Effect': 'Allow',
                'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                'Action': ['s3:ReplicateObject', 's3:ReplicateDelete'],
                'Resource': f'arn:aws:s3:::{dest_bucket.name}/*',
            }]
        })
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object exists in destination bucket
    response = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(response['Body'].read().decode('utf-8'), 'foo')

    # delete object on source
    source.s3_client.delete_object(Bucket=source_bucket.name, Key=objname)
    time.sleep(config.checkpoint_delay)
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object does not exist in destination bucket
    try:
        dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
        assert False, "Expected NoSuchKey error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'NoSuchKey'

@allow_bucket_replication
def test_bucket_replication_alt_user_deny_tagreplication():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.non_account_rw_zones[0]
    dest = zonegroup_conns.non_account_alt_rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    response = source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                    'AccessControlTranslation': {
                        'Owner': non_account_alt_user.id,
                    },
                }
            }]
        }
    )
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    # give access to user to write to alt user's bucket
    dest.s3_client.put_bucket_policy(
        Bucket=dest_bucket.name,
        Policy=json.dumps({
            'Version': '2012-10-17',
            'Statement': [
                {
                    'Effect': 'Allow',
                    'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                    'Action': 's3:ReplicateObject',
                    'Resource': f'arn:aws:s3:::{dest_bucket.name}/*',
                },
                {
                    'Effect': 'Deny',
                    'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                    'Action': 's3:ReplicateTags',
                    'Resource': f'arn:aws:s3:::{dest_bucket.name}/*',
                }
            ]
        })
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo', Tagging='key1=value1')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object exists in destination bucket without tags
    res = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(res['Body'].read().decode('utf-8'), 'foo')
    assert 'TagCount' not in res

@allow_bucket_replication
def test_bucket_replication_source_forbidden():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.rw_zones[0]
    dest = zonegroup_conns.rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                }
            }]
        }
    )

    # Deny myself from fetching the source object for replication
    source.s3_client.put_bucket_policy(
        Bucket=source_bucket.name,
        Policy=json.dumps({
            'Version': '2012-10-17',
            'Statement': [{
                'Effect': 'Deny',
                'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                'Action': ['s3:GetObjectVersionForReplication', 's3:GetObject'],
                'Resource': f'arn:aws:s3:::{source_bucket.name}/*',
            }]
        })
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object does not exist in destination bucket
    try:
        dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
        assert False, "Expected NoSuchKey error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'NoSuchKey'

    # remove bucket policy so I can check for replication status
    source.s3_client.delete_bucket_policy(Bucket=source_bucket.name)

    # check the source object has replication status set to FAILED
    # uncomment me in https://github.com/ceph/ceph/pull/62147
    # res = source.s3_client.head_object(Bucket=source_bucket.name, Key=objname)
    # assert_equal(res['ReplicationStatus'], 'FAILED')

@allow_bucket_replication
def test_bucket_replication_source_forbidden_versioned():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.rw_zones[0]
    dest = zonegroup_conns.rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    # enable versioning
    source.s3_client.put_bucket_versioning(
        Bucket=source_bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                }
            }]
        }
    )

    # Deny myself from fetching the source object for replication
    source.s3_client.put_bucket_policy(
        Bucket=source_bucket.name,
        Policy=json.dumps({
            'Version': '2012-10-17',
            'Statement': [{
                'Effect': 'Deny',
                'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                'Action': ['s3:GetObjectVersionForReplication', 's3:GetObjectVersion'],
                'Resource': f'arn:aws:s3:::{source_bucket.name}/*',
            }]
        })
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object does not exist in destination bucket
    try:
        dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
        assert False, "Expected NoSuchKey error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'NoSuchKey'

    # remove bucket policy so I can check for replication status
    source.s3_client.delete_bucket_policy(Bucket=source_bucket.name)

    # check the source object has replication status set to FAILED
    # uncomment me in https://github.com/ceph/ceph/pull/62147
    # res = source.s3_client.head_object(Bucket=source_bucket.name, Key=objname)
    # assert_equal(res['ReplicationStatus'], 'FAILED')

@allow_bucket_replication
def test_bucket_replication_source_allow_either_getobject_or_getobjectversionforreplication():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.rw_zones[0]
    dest = zonegroup_conns.rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                }
            }]
        }
    )

    # Deny myself from fetching the source object for replication
    source.s3_client.put_bucket_policy(
        Bucket=source_bucket.name,
        Policy=json.dumps({
            'Version': '2012-10-17',
            'Statement': [{
                'Effect': 'Deny',
                'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                'Action': 's3:GetObject',
                'Resource': f'arn:aws:s3:::{source_bucket.name}/*',
            }]
        })
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object exists in destination bucket
    res = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(res['Body'].read().decode('utf-8'), 'foo')

@allow_bucket_replication
def test_bucket_replication_source_allow_either_getobjectversion_or_getobjectversionforreplication():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.rw_zones[0]
    dest = zonegroup_conns.rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    # enable versioning
    source.s3_client.put_bucket_versioning(
        Bucket=source_bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                }
            }]
        }
    )

    # Deny myself from fetching the source object for replication
    source.s3_client.put_bucket_policy(
        Bucket=source_bucket.name,
        Policy=json.dumps({
            'Version': '2012-10-17',
            'Statement': [{
                'Effect': 'Deny',
                'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                'Action': 's3:GetObjectVersionForReplication',
                'Resource': f'arn:aws:s3:::{source_bucket.name}/*',
            }]
        })
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object exists in destination bucket
    res = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(res['Body'].read().decode('utf-8'), 'foo')

@allow_bucket_replication
def test_bucket_replication_source_forbidden_objretention():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    source = zonegroup_conns.rw_zones[0]
    dest = zonegroup_conns.rw_zones[1]
    source_bucket_name = gen_bucket_name()
    source.s3_client.create_bucket(Bucket=source_bucket_name, ObjectLockEnabledForBucket=True)
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)
    # create replication configuration
    source.s3_client.put_bucket_replication(
        Bucket=source_bucket_name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                }
            }]
        }
    )
    # Deny myself from fetching the source object's retention for replication
    source.s3_client.put_bucket_policy(
        Bucket=source_bucket_name,
        Policy=json.dumps({
            'Version': '2012-10-17',
            'Statement': [{
                'Effect': 'Deny',
                'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                'Action': 's3:GetObjectRetention',
                'Resource': f'arn:aws:s3:::{source_bucket_name}/*',
            }]
        })
    )
    zonegroup_meta_checkpoint(zonegroup)
    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object does not exist in destination bucket
    try:
        dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
        assert False, "Expected NoSuchKey error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'NoSuchKey'

    # check the source object has replication status set to FAILED
    # uncomment me in https://github.com/ceph/ceph/pull/62147
    # res = source.s3_client.head_object(Bucket=source_bucket_name, Key=objname)
    # assert_equal(res['ReplicationStatus'], 'FAILED')

@allow_bucket_replication
def test_bucket_replication_source_forbidden_legalhold():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    source = zonegroup_conns.rw_zones[0]
    dest = zonegroup_conns.rw_zones[1]
    source_bucket_name = gen_bucket_name()
    source.s3_client.create_bucket(Bucket=source_bucket_name, ObjectLockEnabledForBucket=True)
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)
    # create replication configuration
    source.s3_client.put_bucket_replication(
        Bucket=source_bucket_name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                }
            }]
        }
    )
    # Deny myself from fetching the source object's retention for replication
    source.s3_client.put_bucket_policy(
        Bucket=source_bucket_name,
        Policy=json.dumps({
            'Version': '2012-10-17',
            'Statement': [{
                'Effect': 'Deny',
                'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                'Action': 's3:GetObjectLegalHold',
                'Resource': f'arn:aws:s3:::{source_bucket_name}/*',
            }]
        })
    )
    zonegroup_meta_checkpoint(zonegroup)
    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object does not exist in destination bucket
    try:
        dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
        assert False, "Expected NoSuchKey error"
    except ClientError as e:
        assert e.response['Error']['Code'] == 'NoSuchKey'

    # check the source object has replication status set to FAILED

@allow_bucket_replication
def test_bucket_replication_source_forbidden_getobjecttagging():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.rw_zones[0]
    dest = zonegroup_conns.rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                }
            }]
        }
    )

    # Deny myself from fetching the source object for replication
    source.s3_client.put_bucket_policy(
        Bucket=source_bucket.name,
        Policy=json.dumps({
            'Version': '2012-10-17',
            'Statement': [{
                'Effect': 'Deny',
                'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                'Action': 's3:GetObjectTagging',
                'Resource': f'arn:aws:s3:::{source_bucket.name}/*',
            }]
        })
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo', Tagging='key1=value1')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object exists in destination bucket without tags
    res = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(res['Body'].read().decode('utf-8'), 'foo')
    assert 'TagCount' not in res

@allow_bucket_replication
def test_bucket_replication_source_forbidden_getobjectversiontagging():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)

    source = zonegroup_conns.rw_zones[0]
    dest = zonegroup_conns.rw_zones[1]

    source_bucket = source.create_bucket(gen_bucket_name())
    # enable versioning
    source.s3_client.put_bucket_versioning(
        Bucket=source_bucket.name,
        VersioningConfiguration={'Status': 'Enabled'}
    )
    dest_bucket = dest.create_bucket(gen_bucket_name())
    zonegroup_meta_checkpoint(zonegroup)

    # create replication configuration
    source.s3_client.put_bucket_replication(
        Bucket=source_bucket.name,
        ReplicationConfiguration={
            'Role': '',
            'Rules': [{
                'ID': 'rule1',
                'Status': 'Enabled',
                'Destination': {
                    'Bucket': f'arn:aws:s3:::{dest_bucket.name}',
                }
            }]
        }
    )

    # Deny myself from fetching the source object for replication
    source.s3_client.put_bucket_policy(
        Bucket=source_bucket.name,
        Policy=json.dumps({
            'Version': '2012-10-17',
            'Statement': [{
                'Effect': 'Deny',
                'Principal': {'AWS': [f"arn:aws:iam:::user/{non_account_user.id}"]},
                'Action': 's3:GetObjectVersionTagging',
                'Resource': f'arn:aws:s3:::{source_bucket.name}/*',
            }]
        })
    )
    zonegroup_meta_checkpoint(zonegroup)

    # upload an object and wait for sync.
    objname = 'dummy'
    source.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo', Tagging='key1=value1')
    zone_data_checkpoint(dest.zone, source.zone)

    # check that object exists in destination bucket without tags
    res = dest.s3_client.get_object(Bucket=dest_bucket.name, Key=objname)
    assert_equal(res['Body'].read().decode('utf-8'), 'foo')
    assert 'TagCount' not in res

@run_per_zonegroup
def test_copy_obj_perm_check_between_zonegroups(zonegroup):
    if len(realm.current_period.zonegroups) < 2:
        raise SkipTest('need at least 2 zonegroups to run this test')

    source_zone = ZonegroupConns(zonegroup).rw_zones[0]
    source_bucket = source_zone.create_bucket(gen_bucket_name())

    objname = 'dummy'
    source_zone.s3_client.put_object(Bucket=source_bucket.name, Key=objname, Body='foo')

    for zg in realm.current_period.zonegroups:
        if zg.name == zonegroup.name:
            continue

        dest_zone = ZonegroupConns(zg).non_account_alt_rw_zones[0]
        dest_bucket = dest_zone.create_bucket(gen_bucket_name())
        realm_meta_checkpoint(realm)

        # copy object returns 403
        try:
            dest_zone.s3_client.copy_object(
                Bucket=dest_bucket.name,
                CopySource={'Bucket': source_bucket.name, 'Key': objname},
                Key=objname)
            assert False, "Expected AccessDenied error"
        except ClientError as e:
            assert e.response['Error']['Code'] == 'AccessDenied'


def test_object_lock_null_version_metadata_sync():
    """Metadata sync must fetch the null version, even with a newer sibling."""
    from datetime import timedelta, timezone

    def retain_until(seconds):
        return datetime.now(timezone.utc) + timedelta(seconds=seconds)

    def delete_denied(zone, bucket, bypass=False):
        try:
            zone.s3_client.delete_object(
                Bucket=bucket, Key="legacy", VersionId="null",
                BypassGovernanceRetention=bypass)
        except ClientError as error:
            eq(error.response["Error"]["Code"], "AccessDenied")
        else:
            raise AssertionError("protected null version was deleted")

    zonegroup = realm.master_zonegroup()
    conns = ZonegroupConns(zonegroup)
    zones = [z for z in conns.rw_zones if z.zone.has_buckets()]
    if len(zones) < 2:
        raise SkipTest('requires two writable zones')

    def read_version(zone, bucket, version):
        response = zone.s3_client.get_object(
            Bucket=bucket, Key='legacy', VersionId=version)
        try:
            data = response['Body'].read()
        finally:
            response['Body'].close()
        return data, response['LastModified'], response['ETag']

    def metadata(zone, bucket, version):
        args = dict(Bucket=bucket, Key='legacy', VersionId=version)
        head = zone.s3_client.head_object(**args)
        return (head.get('ObjectLockMode'), head.get('ObjectLockRetainUntilDate'),
                head.get('ObjectLockLegalHoldStatus'),
                zone.s3_client.get_object_tagging(**args)['TagSet'],
                zone.s3_client.get_object_acl(**args)['Grants'])

    def listing(zone, bucket):
        response = zone.s3_client.list_object_versions(Bucket=bucket)
        return [(v['VersionId'], v['IsLatest']) for v in response.get('Versions', [])]

    for origin in zones:
        peer = next(z for z in zones if z != origin)
        for noncurrent in (False, True):
            bucket = gen_bucket_name()
            conns.master_zone.s3_client.create_bucket(Bucket=bucket)
            zonegroup_meta_checkpoint(zonegroup)
            origin.s3_client.put_object(Bucket=bucket, Key='legacy', Body=b'older null data')
            for zone in zones:
                if zone != origin:
                    zone_bucket_checkpoint(zone.zone, origin.zone, bucket)

            conns.master_zone.s3_client.put_bucket_versioning(
                Bucket=bucket, VersioningConfiguration={'Status': 'Enabled'})
            conns.master_zone.s3_client.put_object_lock_configuration(
                Bucket=bucket, ObjectLockConfiguration={'ObjectLockEnabled': 'Enabled'})
            zonegroup_meta_checkpoint(zonegroup)

            sibling = None
            if noncurrent:
                sibling = origin.s3_client.put_object(
                    Bucket=bucket, Key='legacy', Body=b'newer named data')['VersionId']
                for zone in zones:
                    if zone != origin:
                        zone_bucket_checkpoint(zone.zone, origin.zone, bucket)

            expected_data = read_version(origin, bucket, 'null')
            expected_listing = listing(origin, bucket)
            expected_sibling = read_version(origin, bucket, sibling) if sibling else None
            sibling_metadata = metadata(origin, bucket, sibling) if sibling else None
            args = dict(Bucket=bucket, Key='legacy', VersionId='null')

            def verify(writer):
                expected_meta = metadata(writer, bucket, 'null')
                for zone in zones:
                    if zone != writer:
                        zone_bucket_checkpoint(zone.zone, writer.zone, bucket)
                    eq(read_version(zone, bucket, 'null'), expected_data)
                    eq(metadata(zone, bucket, 'null'), expected_meta)
                    eq(listing(zone, bucket), expected_listing)
                    if sibling:
                        eq(read_version(zone, bucket, sibling), expected_sibling)
                        eq(metadata(zone, bucket, sibling), sibling_metadata)

            verify(origin)
            for writer, seconds in ((origin, 600), (peer, 1200)):
                writer.s3_client.put_object_retention(
                    **args, Retention={'Mode': 'GOVERNANCE',
                                       'RetainUntilDate': retain_until(seconds)})
                verify(writer)
                for zone in zones:
                    delete_denied(zone, bucket)

            for writer, status in ((peer, 'ON'), (origin, 'OFF')):
                writer.s3_client.put_object_legal_hold(**args, LegalHold={'Status': status})
                verify(writer)
                if status == 'ON':
                    for zone in zones:
                        delete_denied(zone, bucket, bypass=True)

            # Check the peer's outgoing ADD even in a two-zone test. Ignore
            # earlier writes, including the original unversioned PUT.
            def peer_writes():
                entries = bilog_list(peer.zone, bucket, peer.zone.zone_args())
                return {e['op_id']: e for e in entries
                        if e['object'] == 'legacy' and e['op'] == 'write'
                        and e['state'] == 'complete' and not e['instance']}

            before = peer_writes()
            origin.s3_client.put_object_tagging(
                **args, Tagging={'TagSet': [{'Key': 'version', 'Value': 'null'}]})
            verify(origin)
            after = peer_writes()
            new_ids = after.keys() - before.keys()
            assert new_ids, 'missing replicated null-version ADD on ' + peer.name
            for op_id in new_ids:
                assert after[op_id]['versioned']
                assert after[op_id]['bilog_flags'] & 0x2  # RGW_BILOG_NULL_VERSION

            peer.s3_client.delete_object_tagging(**args)
            verify(peer)
            peer.s3_client.put_object_acl(**args, ACL='public-read')
            verify(peer)
            origin.s3_client.put_object_acl(**args, ACL='private')
            verify(origin)


@attr('sync_policy')
def test_null_version_metadata_sync_via_relay():
    """A third zone must fetch the older null version from the relay."""
    zonegroup = realm.master_zonegroup()
    conns = ZonegroupConns(zonegroup)
    zones = [z for z in conns.rw_zones if z.zone.has_buckets()]
    if len(zones) < 3:
        raise SkipTest('requires three writable zones')

    source, relay, dest = zones[:3]
    bucket = gen_bucket_name()
    conns.master_zone.s3_client.create_bucket(Bucket=bucket)
    cluster = conns.master_zone.zone.cluster
    group = 'no-direct-sync'

    def checkpoint():
        zone_bucket_checkpoint(relay.zone, source.zone, bucket)
        zone_bucket_checkpoint(dest.zone, relay.zone, bucket)

    # Restrict only this bucket. The destination must sync through the relay.
    blocked = ','.join(z.name for z in zones if z not in (relay, dest))
    create_sync_policy_group(cluster, group, 'forbidden', bucket)
    try:
        create_sync_group_pipe(cluster, group, 'bypass', blocked, dest.name, bucket)
        zonegroup_meta_checkpoint(zonegroup)
        client = source.s3_client
        obj = dict(Bucket=bucket, Key='legacy')
        client.put_object(**obj, Body=b'old')
        checkpoint()
        conns.master_zone.s3_client.put_bucket_versioning(
            Bucket=bucket, VersioningConfiguration={'Status': 'Enabled'})
        zonegroup_meta_checkpoint(zonegroup)
        sibling = client.put_object(**obj, Body=b'new')['VersionId']
        checkpoint()
        eq(dest.s3_client.head_object(**obj)['VersionId'], sibling)

        tags = [{'Key': 'version', 'Value': 'old'}]
        client.put_object_tagging(**obj, VersionId='null', Tagging={'TagSet': tags})
        checkpoint()
        for zone in (relay, dest):
            get_tags = zone.s3_client.get_object_tagging
            eq(get_tags(**obj, VersionId='null')['TagSet'], tags)
            eq(get_tags(**obj, VersionId=sibling)['TagSet'], [])
            eq(zone.s3_client.head_object(**obj)['VersionId'], sibling)

        head = dest.s3_client.head_object(**obj, VersionId='null')
        trace = head['ResponseMetadata']['HTTPHeaders']['x-rgw-replicated-from']
        assert relay.zone.id + ':' in trace, trace
    finally:
        remove_sync_policy_group(cluster, group, bucket)
        zonegroup_meta_checkpoint(zonegroup)


def test_noncurrent_null_version_cloud_transition_sync():
    """A transition must replicate the null version's cloud stub, not the current data."""
    zonegroup = realm.master_zonegroup()
    conns = ZonegroupConns(zonegroup)
    source = conns.master_zone
    peers = [z for z in conns.rw_zones if z != source and z.zone.has_buckets()
             and z.zone.syncs_from(source.name)]
    if not peers:
        raise SkipTest('requires a writable peer syncing from the master zone')

    data, _ = source.zone.cluster.admin(
        ['zonegroup', 'get'] + source.zone.zone_args(), read_only=True)
    group = json.loads(data)
    tiers = [t['key'] for p in group['placement_targets']
             if p['name'] == group['default_placement']
             for t in p.get('tier_targets', [])
             if t['val'].get('tier_type') == 'cloud-s3' and t['val'].get('retain_head_object')]
    if not tiers:
        raise SkipTest('requires a cloud-s3 tier that retains the object head')

    peer = peers[0]
    bucket = gen_bucket_name()
    obj = dict(Bucket=bucket, Key='legacy')
    client = source.s3_client
    client.create_bucket(Bucket=bucket)
    zonegroup_meta_checkpoint(zonegroup)
    client.put_object(**obj, Body=b'old')
    zone_bucket_checkpoint(peer.zone, source.zone, bucket)
    client.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={'Status': 'Enabled'})
    zonegroup_meta_checkpoint(zonegroup)
    current = client.put_object(**obj, Body=b'new')['VersionId']
    zone_bucket_checkpoint(peer.zone, source.zone, bucket)
    with contextlib.closing(peer.s3_client.get_object(**obj, VersionId='null')['Body']) as body:
        eq(body.read(), b'old')

    rule = {'ID': 'transition-old', 'Status': 'Enabled', 'Filter': {'Prefix': 'legacy'},
            'NoncurrentVersionTransitions': [{'NoncurrentDays': 1, 'StorageClass': tiers[0]}]}
    client.put_bucket_lifecycle_configuration(Bucket=bucket, LifecycleConfiguration={'Rules': [rule]})
    try:
        time.sleep(2)  # one simulated lifecycle day is one second
        args = ['--rgw-lc-debug-interval=1']
        if config.tenant:
            args += ['--tenant', config.tenant]
        bucket_lc_process(source.zone, bucket, args)
        eq(client.head_object(**obj, VersionId='null').get('StorageClass'), tiers[0])
    finally:
        client.delete_bucket_lifecycle(Bucket=bucket)

    zone_bucket_checkpoint(peer.zone, source.zone, bucket)
    for zone in (source, peer):
        s3 = zone.s3_client
        eq(s3.head_object(**obj, VersionId='null').get('StorageClass'), tiers[0])
        try:
            response = s3.get_object(**obj, VersionId='null')
        except ClientError as error:
            eq(error.response['Error']['Code'], 'InvalidObjectState')
        else:
            response['Body'].close()
            raise AssertionError('transitioned null version is readable before restore')
        response = s3.get_object(**obj)
        with contextlib.closing(response['Body']) as body:
            eq(response['VersionId'], current)
            eq(body.read(), b'new')


def test_object_lock_sync():
    lock_config = {
        'ObjectLockEnabled': 'Enabled',
        'Rule': {
            'DefaultRetention': {
                'Mode': 'COMPLIANCE',
                'Days': 1
            }
        }
    }

    buckets, zone_bucket = create_bucket_per_zone_in_realm()
    for zone, bucket in zone_bucket:
        # enable versioning
        zone.s3_client.put_bucket_versioning(
            Bucket=bucket.name,
            VersioningConfiguration={'Status': 'Enabled'}
        )
        zone.s3_client.put_object_lock_configuration(
            Bucket=bucket.name,
            ObjectLockConfiguration=lock_config
        )

    realm_meta_checkpoint(realm)

    for zone, bucket in zone_bucket:
        # cross-zonegroup redirects don't work, so we only test zones in the bucket's zonegroup
        for z in zone.zone.zonegroup.zones:
            conn = z.get_conn(user.credentials)
            response = conn.s3_client.get_object_lock_configuration(Bucket=bucket.name)
            assert response['ObjectLockConfiguration'] == lock_config

def object_lock_retain_until(seconds):
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).replace(microsecond=0)

def create_object_lock_bucket(zone_conn, lock_config=None):
    bucket_name = gen_bucket_name()
    zone_conn.s3_client.create_bucket(Bucket=bucket_name, ObjectLockEnabledForBucket=True)
    if lock_config:
        zone_conn.s3_client.put_object_lock_configuration(
            Bucket=bucket_name, ObjectLockConfiguration=lock_config)
    return bucket_name

def object_lock_peer_zones(zonegroup_conns, primary):
    return [z for z in zonegroup_conns.rw_zones if z != primary and z.zone.has_buckets()]

def check_version_delete_denied(zone_conn, bucket_name, key, version_id, bypass=False):
    try:
        zone_conn.s3_client.delete_object(Bucket=bucket_name, Key=key, VersionId=version_id,
                                          BypassGovernanceRetention=bypass)
        assert False, 'Expected AccessDenied deleting locked version in zone %s' % zone_conn.name
    except ClientError as e:
        assert e.response['Error']['Code'] == 'AccessDenied'

def test_object_lock_retention_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.master_zone

    bucket_name = create_object_lock_bucket(primary)
    zonegroup_meta_checkpoint(zonegroup)

    retentions = {'gov': {'Mode': 'GOVERNANCE', 'RetainUntilDate': object_lock_retain_until(3600)},
                  'comp': {'Mode': 'COMPLIANCE', 'RetainUntilDate': object_lock_retain_until(300)}}
    versions = {}
    for key, retention in retentions.items():
        versions[key] = primary.s3_client.put_object(
            Bucket=bucket_name, Key=key, Body=key, ObjectLockMode=retention['Mode'],
            ObjectLockRetainUntilDate=retention['RetainUntilDate'])['VersionId']

    for zone in object_lock_peer_zones(zonegroup_conns, primary):
        zone_bucket_checkpoint(zone.zone, primary.zone, bucket_name)
        for key, retention in retentions.items():
            response = zone.s3_client.get_object_retention(
                Bucket=bucket_name, Key=key, VersionId=versions[key])
            eq(response['Retention'], retention)
            # the replica must be protected in its own right
            check_version_delete_denied(zone, bucket_name, key, versions[key])
        check_version_delete_denied(zone, bucket_name, 'comp', versions['comp'], bypass=True)

def test_object_lock_legal_hold_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.master_zone

    bucket_name = create_object_lock_bucket(primary)
    zonegroup_meta_checkpoint(zonegroup)

    key = 'held'
    version_id = primary.s3_client.put_object(
        Bucket=bucket_name, Key=key, Body=key, ObjectLockLegalHoldStatus='ON')['VersionId']

    for zone in object_lock_peer_zones(zonegroup_conns, primary):
        zone_bucket_checkpoint(zone.zone, primary.zone, bucket_name)
        response = zone.s3_client.get_object_legal_hold(
            Bucket=bucket_name, Key=key, VersionId=version_id)
        eq(response['LegalHold']['Status'], 'ON')
        check_version_delete_denied(zone, bucket_name, key, version_id, bypass=True)

    # flip the hold quickly; every zone must converge on the final state
    for status in ['OFF', 'ON', 'OFF']:
        primary.s3_client.put_object_legal_hold(
            Bucket=bucket_name, Key=key, VersionId=version_id, LegalHold={'Status': status})

    for zone in object_lock_peer_zones(zonegroup_conns, primary):
        zone_bucket_checkpoint(zone.zone, primary.zone, bucket_name)
        response = zone.s3_client.get_object_legal_hold(
            Bucket=bucket_name, Key=key, VersionId=version_id)
        eq(response['LegalHold']['Status'], 'OFF')

def test_object_lock_retention_extend_sync():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.master_zone

    bucket_name = create_object_lock_bucket(primary)
    zonegroup_meta_checkpoint(zonegroup)

    key = 'obj'
    retain_until = object_lock_retain_until(300)
    version_id = primary.s3_client.put_object(
        Bucket=bucket_name, Key=key, Body=key,
        ObjectLockMode='COMPLIANCE', ObjectLockRetainUntilDate=retain_until)['VersionId']

    extended = {'Mode': 'COMPLIANCE', 'RetainUntilDate': retain_until + timedelta(seconds=60)}
    primary.s3_client.put_object_retention(
        Bucket=bucket_name, Key=key, VersionId=version_id, Retention=extended)

    for zone in object_lock_peer_zones(zonegroup_conns, primary):
        zone_bucket_checkpoint(zone.zone, primary.zone, bucket_name)
        response = zone.s3_client.get_object_retention(
            Bucket=bucket_name, Key=key, VersionId=version_id)
        eq(response['Retention'], extended)

def test_object_lock_multi_delete_on_secondary():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.master_zone

    bucket_name = create_object_lock_bucket(primary)
    zonegroup_meta_checkpoint(zonegroup)

    comp_version = primary.s3_client.put_object(
        Bucket=bucket_name, Key='comp', Body='comp', ObjectLockMode='COMPLIANCE',
        ObjectLockRetainUntilDate=object_lock_retain_until(300))['VersionId']
    held_version = primary.s3_client.put_object(
        Bucket=bucket_name, Key='held', Body='held',
        ObjectLockLegalHoldStatus='ON')['VersionId']

    for zone in object_lock_peer_zones(zonegroup_conns, primary):
        zone_bucket_checkpoint(zone.zone, primary.zone, bucket_name)
        response = zone.s3_client.delete_objects(
            Bucket=bucket_name,
            Delete={'Objects': [{'Key': 'comp', 'VersionId': comp_version},
                                {'Key': 'held', 'VersionId': held_version}]},
            BypassGovernanceRetention=True)
        eq(response.get('Deleted', []), [])
        eq([err['Code'] for err in response['Errors']], ['AccessDenied', 'AccessDenied'])

def test_object_lock_default_retention_secondary_write():
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary = zonegroup_conns.master_zone

    lock_config = {'ObjectLockEnabled': 'Enabled',
                   'Rule': {'DefaultRetention': {'Mode': 'GOVERNANCE', 'Days': 1}}}
    bucket_name = create_object_lock_bucket(primary, lock_config)
    zonegroup_meta_checkpoint(zonegroup)

    for zone in object_lock_peer_zones(zonegroup_conns, primary):
        # an object written directly to a secondary zone gets the bucket default
        key = 'written-in-' + zone.name
        version_id = zone.s3_client.put_object(Bucket=bucket_name, Key=key, Body=key)['VersionId']
        response = zone.s3_client.head_object(Bucket=bucket_name, Key=key, VersionId=version_id)
        eq(response['ObjectLockMode'], 'GOVERNANCE')
        delta = response['ObjectLockRetainUntilDate'] - response['LastModified']
        assert abs(delta - timedelta(days=1)) <= timedelta(minutes=1)

        # and the replica on the primary carries the same retention
        zone_bucket_checkpoint(primary.zone, zone.zone, bucket_name)
        primary_response = primary.s3_client.get_object_retention(
            Bucket=bucket_name, Key=key, VersionId=version_id)
        eq(primary_response['Retention']['RetainUntilDate'], response['ObjectLockRetainUntilDate'])


def test_period_update_commit():
    wkld_concurrency = 10
    num_objects_to_upload = 1000
    number_of_period_updates = 3
    test_passed = False

    # get client connection to generate s3 wkld
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    primary_zone_client_conn = zonegroup_conns.master_zone

    # get cluster connection to another zone in the group
    # to issue period update commits and verify replication
    secondary_zone_cluster_conn = None
    for zg in realm.current_period.zonegroups:
        if zonegroup != zg:
            continue
        for zone in zg.zones:
            if zone != zonegroup.master_zone:
                secondary_zone_cluster_conn = zone
                break
        if secondary_zone_cluster_conn is not None:
            break
    else:
        raise SkipTest("test_period_update_commit is skipped.")

    bucket = primary_zone_client_conn.create_bucket(gen_bucket_name())
    log.info(f"created bucket={bucket.name}")

    def run_client_wkld(stop_event: threading.Event, key_range):
        log.info(f"upload objects within range {key_range} to bucket={bucket.name}")
        num_uploads = 0
        while not stop_event.is_set():
            start, end = key_range
            for i in range(start, end + 1):
                try:
                    primary_zone_client_conn.s3_client.put_object(
                        Bucket=bucket.name, Key=f"obj-{i:04d}", Body="..."
                    )
                    num_uploads += 1
                    if stop_event.is_set():
                        break
                    time.sleep(0.01)
                except Exception as e:
                    log.debug(f"failed to upload object to bucket={bucket.name}: {e}")
        log.info(
            f"uploaded {num_uploads} times for the range {key_range} to bucket={bucket.name}"
        )

    try:
        log.info("verify cluster is healthy before moving on")
        try:
            zonegroup_data_checkpoint(zonegroup_conns)
        except:
            log.info("restart gateways for a clean start")
            for z in zonegroup_conns.rw_zones:
                z.zone.start()

        log.info("start client write-only workload to generate replication traffic")
        client_write_only_wkld_thread_stop = threading.Event()
        step = num_objects_to_upload // wkld_concurrency
        key_ranges = [(i * step, (i + 1) * step - 1) for i in range(wkld_concurrency)]
        client_write_only_wkld_threads = []
        for key_range in key_ranges:
            thread = threading.Thread(
                target=run_client_wkld,
                args=(client_write_only_wkld_thread_stop, key_range),
                daemon=False,
            )
            thread.start()
            client_write_only_wkld_threads.append(thread)

        log.info("run period-update-commits and verify rgw instances reload properly")
        for _ in range(number_of_period_updates):
            log.info("issue period update commit")
            zonegroup.period.update(secondary_zone_cluster_conn, commit=True)
            log.info("verify data sync is making progress")
            with override_config(checkpoint_retries=10, checkpoint_delay=60):
                if not data_sync_making_progress(secondary_zone_cluster_conn):
                    break  # the issue of realm reload freezing reproduced
        client_write_only_wkld_thread_stop.set()  # stop client wkld
        with override_config(checkpoint_retries=10, checkpoint_delay=60):
            zonegroup_data_checkpoint(zonegroup_conns)
        test_passed = True
    except Exception as e:
        log.error(f"test_period_update_commit failed: {e}")
        raise
    finally:
        client_write_only_wkld_thread_stop.set()
        for t in client_write_only_wkld_threads:
            t.join()

        # without a fix, an rgw instance may crash or freeze
        # so restart all instances before further cleaning up
        if not test_passed:
            for z in zonegroup_conns.rw_zones:
                z.zone.start()

        log.info(f"delete {num_objects_to_upload} objects from bucket={bucket.name}")
        for i in range(num_objects_to_upload):
            primary_zone_client_conn.s3_client.delete_object(
                Bucket=bucket.name,
                Key=f"obj-{i:04d}",
            )
        log.info(f"delete bucket={bucket.name}")
        primary_zone_client_conn.s3_client.delete_bucket(Bucket=bucket.name)

def test_bucket_full_sync_when_the_bucket_is_deleted_in_the_meantime():
    num_objects_to_upload = (
        3000  # must be more than 1000 to have pagination at full sync
    )
    bucket_full_sync_listing_inject_delay_sec = 100
    bucket_full_sync_listing_inject_delay_pattern = "delay_bucket_full_sync_loop"

    # get client connection
    master_zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(master_zonegroup)
    primary_zone_client_conn = zonegroup_conns.master_zone

    # get cluster connections
    primary_zone_cluster_conn = master_zonegroup.master_zone
    secondary_zone_cluster_conn = None
    for zg in realm.current_period.zonegroups:
        for zone in zg.zones:
            if zone.cluster != primary_zone_cluster_conn.cluster and zone != zg.master_zone:
                secondary_zone_cluster_conn = zone
                break
        if secondary_zone_cluster_conn is not None:
            break
    else:
        raise SkipTest("test_bucket_full_sync_when_the_bucket_is_deleted_in_the_meantime is skipped. "
                       "Requires a secondary zone in a different cluster.")

    bucket = primary_zone_client_conn.create_bucket(gen_bucket_name())
    log.info(f"created bucket={bucket.name}")

    log.info(f"disable sync for bucket={bucket.name}")
    disable_bucket_sync(realm.meta_master_zone(), bucket.name)

    try:
        log.info(f"upload {num_objects_to_upload} objects to bucket={bucket.name}")
        num_objects_to_uploaded = 0
        for i in range(num_objects_to_upload):
            if i % 100 == 0:
                log.debug(f"uploaded {i} objects to bucket={bucket.name}...")
            try:
                primary_zone_client_conn.s3_client.put_object(
                    Bucket=bucket.name, Key=f"obj-{i:04d}", Body="..."
                )
                num_objects_to_uploaded += 1
            except Exception as e:
                log.debug(f"failed to upload object to bucket={bucket.name}: {e}")
        log.info(
            f"successfully uploaded {num_objects_to_uploaded} objects to bucket={bucket.name}"
        )

        log.info("trim bucket bilog to avoid any incremental sync happening")
        primary_zone_cluster_conn.cluster.admin(["bilog", "trim", "--bucket", bucket.name, "--yes-i-really-mean-it"])
        log.info("set rgw_inject_delay_sec and rgw_inject_delay_pattern to slow down bucket full sync")
        secondary_zone_cluster_conn.cluster.ceph_admin(
            ["config", "set", "client", "rgw_inject_delay_sec", str(bucket_full_sync_listing_inject_delay_sec)]
        )
        secondary_zone_cluster_conn.cluster.ceph_admin(
            ["config", "set", "client", "rgw_inject_delay_pattern", bucket_full_sync_listing_inject_delay_pattern]
        )
        log.info("enable bucket sync to initiate full sync")
        enable_bucket_sync(realm.meta_master_zone(), bucket.name)

        # Since incremenetal sync is not possible and full sync is stalled,
        # we should see that the bucket's sync is stalled.
        log.info("verify that bucket sync is stalled")
        deadline = time.time() + bucket_full_sync_listing_inject_delay_sec
        oldest_inc_change = None
        while True:
            if time.time() > deadline:
                raise Exception("failed to verify the stall of bucket sync")
            new_reading = get_oldest_incremental_change_not_applied_epoch(
                secondary_zone_cluster_conn
            )
            if new_reading is not None:
                if oldest_inc_change is None or oldest_inc_change != new_reading:
                    oldest_inc_change = new_reading
                elif (
                    oldest_inc_change == new_reading
                ):  # 2 back-to-back readings are the same
                    break
            time.sleep(10)
        log.info(
            f"verified that bucket sync is stalled, oldest incremental change not applied epoch: {oldest_inc_change}"
        )

        # while bucket sync is stalled, delete all objects and the bucket.
        log.info(f"delete {num_objects_to_upload} objects from bucket={bucket.name}")
        for i in range(num_objects_to_upload):
            primary_zone_client_conn.s3_client.delete_object(
                Bucket=bucket.name,
                Key=f"obj-{i:04d}",
            )
        log.info(f"delete bucket={bucket.name}")
        primary_zone_client_conn.s3_client.delete_bucket(Bucket=bucket.name)

        log.info(f"verify that bucket={bucket.name} is deleted on secondary zone")
        for zg in realm.current_period.zonegroups:
            zonegroup_meta_checkpoint(zg)

        log.info(
            "removing rgw_inject_delay_sec and rgw_inject_delay_pattern to allow bucket full sync to run normally to the completion"
        )
        secondary_zone_cluster_conn.cluster.ceph_admin(
            ["config", "rm", "client", "rgw_inject_delay_sec"]
        )
        secondary_zone_cluster_conn.cluster.ceph_admin(
            ["config", "rm", "client", "rgw_inject_delay_pattern"]
        )
        time.sleep(
            bucket_full_sync_listing_inject_delay_sec
        )  # wait to make sure bucket sync loop resumes to normal pace

        log.info("wait for data sync to complete")
        zonegroup_data_checkpoint(zonegroup_conns)
    except Exception as e:
        log.error(f"test_bucket_full_sync_when_the_bucket_is_deleted_in_the_meantime failed: {e}")
        log.info(f"delete {num_objects_to_upload} objects from bucket={bucket.name}")
        for i in range(num_objects_to_upload):
            try:
                primary_zone_client_conn.s3_client.delete_object(
                    Bucket=bucket.name,
                    Key=f"obj-{i:04d}",
                )
            except:
                pass
        log.info(f"delete bucket={bucket.name}")
        try:
            primary_zone_client_conn.s3_client.delete_bucket(Bucket=bucket.name)
        except:
            pass
        log.info(
            "reset rgw_inject_delay settings"
        )
        try:
            secondary_zone_cluster_conn.cluster.ceph_admin(
                ["config", "rm", "client", "rgw_inject_delay_sec"]
            )
            secondary_zone_cluster_conn.cluster.ceph_admin(
                ["config", "rm", "client", "rgw_inject_delay_pattern"]
            )
        except:
            pass
        raise

def test_bucket_sync_retries_transient_object_sync_errors():
    master_zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(master_zonegroup)

    if len(zonegroup_conns.rw_zones) < 2:
        raise SkipTest("test_bucket_sync_retries_transient_object_sync_errors requires at least 2 read-write zones")

    primary_zone_client_conn = zonegroup_conns.master_zone
    secondary_zone_client_conn = next(
        z for z in zonegroup_conns.rw_zones if z != primary_zone_client_conn
    )

    secondary_zone_cluster_conn = secondary_zone_client_conn.zone

    injected_objects = {
        "retry-ebusy": ("retry-ebusy-body", errno.EBUSY),
        "retry-eagain": ("retry-eagain-body", errno.EAGAIN),
        "retry-eio": ("retry-eio-body", errno.EIO),
    }
    control_key = "not-injected"
    control_body = "not-injected-body"
    seed_key = "sync-ready"
    seed_body = "sync-ready-body"
    buckets = {}
    retry_timeout = config.checkpoint_retries * config.checkpoint_delay

    def wait_for_objects(expected_objects):
        deadline = time.monotonic() + retry_timeout
        pending_objects = dict(expected_objects)
        while pending_objects:
            for (bucket_name, object_key), object_body in list(pending_objects.items()):
                try:
                    result = secondary_zone_client_conn.s3_client.get_object(
                        Bucket=bucket_name,
                        Key=object_key,
                    )
                    assert_equal(result["Body"].read().decode("utf-8"), object_body)
                    del pending_objects[(bucket_name, object_key)]
                except ClientError as error:
                    err_code = error.response.get("Error", {}).get("Code", "")
                    assert err_code in ("404", "NoSuchKey", "NotFound"), \
                        f"unexpected get_object error for {bucket_name}/{object_key}: {error}"
            if pending_objects:
                if time.monotonic() >= deadline:
                    raise AssertionError(
                        f"objects did not replicate within {retry_timeout}s: "
                        f"{list(pending_objects)}"
                    )
                time.sleep(config.checkpoint_delay)

    try:
        for object_key in injected_objects:
            bucket = primary_zone_client_conn.create_bucket(gen_bucket_name())
            buckets[object_key] = bucket
            log.info(f"created bucket={bucket.name} for object key={object_key}")
        zonegroup_meta_checkpoint(master_zonegroup)

        # upload and sync seed objects to ensure the buckets will go into incremental sync
        # mode before we upload control and injected objects
        for bucket in buckets.values():
            primary_zone_client_conn.s3_client.put_object(
                Bucket=bucket.name, Key=seed_key, Body=seed_body)
            zone_bucket_checkpoint(
                secondary_zone_client_conn.zone,
                primary_zone_client_conn.zone,
                bucket.name,
            )

        injected_errors = ",".join(
            f"{object_key}={error_code}"
            for object_key, (_, error_code) in injected_objects.items()
        )
        log.info(f"inject deterministic data sync errors: {injected_errors}")
        secondary_zone_cluster_conn.cluster.ceph_admin(
            ["config", "set", "client", "rgw_sync_data_inject_err_probability", "1.0"]
        )
        secondary_zone_cluster_conn.cluster.ceph_admin(
            ["config", "set", "client", "rgw_sync_data_inject_err_list", injected_errors]
        )
        log.info(f"wait {config.config_propagation_wait}s for injection settings to propagate")
        time.sleep(config.config_propagation_wait)

        log.info("upload the control and injected object to each bucket")
        for object_key, (object_body, _) in injected_objects.items():
            bucket = buckets[object_key]
            log.info(f"upload object key={object_key} to bucket={bucket.name}")
            primary_zone_client_conn.s3_client.put_object(
                Bucket=bucket.name, Key=object_key, Body=object_body)
            primary_zone_client_conn.s3_client.put_object(
                Bucket=bucket.name, Key=control_key, Body=control_body)

        log.info(f"wait up to {retry_timeout}s for the control objects to replicate")
        wait_for_objects({
            (bucket.name, control_key): control_body
            for bucket in buckets.values()
        })

        for object_key in injected_objects:
            bucket = buckets[object_key]
            try:
                secondary_zone_client_conn.s3_client.head_object(Bucket=bucket.name, Key=object_key)
                assert False, f"object {object_key} unexpectedly replicated while injection is active"
            except ClientError as e:
                err_code = e.response.get("Error", {}).get("Code", "")
                assert err_code in ("404", "NoSuchKey", "NotFound"), \
                    f"unexpected head_object error while injection is active: {e}"

        log.info("remove deterministic injection settings")
        secondary_zone_cluster_conn.cluster.ceph_admin(
            ["config", "rm", "client", "rgw_sync_data_inject_err_probability"]
        )
        secondary_zone_cluster_conn.cluster.ceph_admin(
            ["config", "rm", "client", "rgw_sync_data_inject_err_list"]
        )

        log.info(f"wait up to {retry_timeout}s for the failed objects sync to retry")
        wait_for_objects({
            (buckets[object_key].name, object_key): object_body
            for object_key, (object_body, _) in injected_objects.items()
        })
    finally:
        try:
            secondary_zone_cluster_conn.cluster.ceph_admin(
                ["config", "rm", "client", "rgw_sync_data_inject_err_probability"]
            )
            secondary_zone_cluster_conn.cluster.ceph_admin(
                ["config", "rm", "client", "rgw_sync_data_inject_err_list"]
            )
        except:
            pass

        for object_key, bucket in buckets.items():
            for key in (object_key, control_key, seed_key):
                try:
                    primary_zone_client_conn.s3_client.delete_object(
                        Bucket=bucket.name, Key=key)
                except:
                    pass
            try:
                primary_zone_client_conn.s3_client.delete_bucket(Bucket=bucket.name)
            except:
                pass

def test_stale_bucket_owner_after_concurrent_chown():
    """ Integration test for https://tracker.ceph.com/issues/77731 """
    zonegroup = realm.master_zonegroup()
    zonegroup_conns = ZonegroupConns(zonegroup)
    if len(zonegroup_conns.rw_zones) < 2:
        raise SkipTest('test_stale_bucket_owner_after_concurrent_chown requires at least 2 read-write zones')

    master = zonegroup_conns.master_zone
    secondary = next(z for z in zonegroup_conns.rw_zones if z != master)

    uid_a = run_prefix + '-chown-a'
    uid_b1 = run_prefix + '-chown-b1'
    uid_b2 = run_prefix + '-chown-b2'
    ak_a, sk_a = uid_a + 'AK', uid_a + 'SK'
    ak_b1, sk_b1 = uid_b1 + 'AK', uid_b1 + 'SK'
    ak_b2, sk_b2 = uid_b2 + 'AK', uid_b2 + 'SK'

    for uid, ak, sk in ((uid_a, ak_a, sk_a), (uid_b1, ak_b1, sk_b1), (uid_b2, ak_b2, sk_b2)):
        master.zone.cluster.admin(['user', 'create',
                                   '--uid', uid, '--display-name', uid,
                                   '--access-key', ak, '--secret-key', sk])

    zonegroup_meta_checkpoint(zonegroup)
    bucket_name = gen_bucket_name()

    try:
        region = zonegroup.name
        owner_a_conn = get_gateway_connection(master.zone.gateways[0], Credentials(ak_a, sk_a), region)
        owner_a_conn.create_bucket(Bucket=bucket_name)
        owner_a_conn.head_bucket(Bucket=bucket_name)

        zonegroup_meta_checkpoint(zonegroup)

        instance_list_json, _ = master.zone.cluster.admin(
            ['metadata', 'list', 'bucket.instance'] + master.zone.zone_args(),
            read_only=True)
        instance_key = next(k for k in json.loads(instance_list_json)
                            if k.startswith(bucket_name + ':'))

        errors = []

        def link_b2():
            try:
                master.zone.cluster.admin(['bucket', 'link',
                                           '--bucket', bucket_name, '--uid', uid_b2,
                                           '--rgw-inject-delay-sec=1',
                                           '--rgw-inject-delay-pattern=delay_distribute_cache'])
            except Exception as e:
                errors.append(e)

        def link_b1():
            try:
                time.sleep(0.2)
                master.zone.cluster.admin(['bucket', 'link',
                                           '--bucket', bucket_name, '--uid', uid_b1])
            except Exception as e:
                errors.append(e)

        t1 = threading.Thread(target=link_b1)
        t2 = threading.Thread(target=link_b2)
        t2.start()
        t1.start()
        t1.join()
        t2.join()

        assert not errors, 'bucket link failed: %s' % errors

        zonegroup_meta_checkpoint(zonegroup)

        def get_owner(zone_conn, key):
            meta_json, _ = zone_conn.zone.cluster.admin(
                ['metadata', 'get', 'bucket.instance:' + key] + zone_conn.zone.zone_args(),
                read_only=True)
            return json.loads(meta_json)['data']['bucket_info']['owner']

        master_owner = get_owner(master, instance_key)
        second_owner = get_owner(secondary, instance_key)

        log.info('master owner=%s secondary owner=%s', master_owner, second_owner)
        assert master_owner == uid_b1, \
            'master has stale owner %r, expected %r' % (master_owner, uid_b1)
        assert second_owner == uid_b1, \
            'secondary has stale owner %r, expected %r' % (second_owner, uid_b1)
    finally:
        for uid in (uid_a, uid_b1, uid_b2):
            master.zone.cluster.admin(['user', 'rm', '--uid', uid, '--purge-data'],
                                      check_retcode=False)
