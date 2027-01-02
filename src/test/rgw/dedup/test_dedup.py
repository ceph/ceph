import threading
import logging
import random
import math
import time
import subprocess
import hashlib
from multiprocessing import Process
import filecmp
import os
import string
import shutil
import pytest
import json
import boto3
from botocore.exceptions import ClientError
from boto3.s3.transfer import TransferConfig
from dataclasses import dataclass
import urllib.parse
import urllib.request
import urllib.error
from botocore.auth import HmacV1Auth
from botocore.credentials import Credentials
from botocore.awsrequest import AWSRequest

from . import(
    configfile,
    setup as _load_config,
    get_config_zonegroup,
    get_config_zone,
    get_config_cluster,
    get_config_host,
    get_config_port,
    get_config_data_pool,
    get_access_key,
    get_secret_key
)

@dataclass
class Dedup_Stats:
    skip_too_small: int = 0
    skip_too_small_bytes: int = 0
    skip_shared_manifest: int = 0
    skip_singleton: int = 0
    skip_singleton_bytes: int = 0
    skip_src_record: int = 0
    skip_changed_object: int = 0
    corrupted_etag: int = 0
    hash_mismatch: int = 0
    valid_hash: int = 0
    invalid_hash: int = 0
    set_hash: int = 0
    total_processed_objects: int = 0
    size_before_dedup: int = 0
    #loaded_objects: int = 0
    set_shared_manifest_src : int = 0
    deduped_obj: int = 0
    singleton_obj : int = 0
    unique_obj : int = 0
    dedup_bytes_estimate : int = 0
    duplicate_obj : int = 0
    deduped_obj_bytes : int = 0
    non_default_storage_class_objs_bytes : int = 0
    compressed_objs : int = 0
    compressed_bytes : int = 0
    skip_compressed_objs : int = 0
    skip_compressed_bytes : int = 0
    deduped_compressed_objects : int = 0
    set_compression_on_tgt : int = 0
    clear_compression_on_tgt : int = 0

@dataclass
class Dedup_Ratio:
    s3_bytes_before: int = 0
    s3_bytes_after: int = 0
    ratio: float = 0.0

# configure logging for the tests module
log = logging.getLogger(__name__)
num_buckets = 0
num_files   = 0
num_users   = 0
num_conns   = 0
run_prefix=''.join(random.choice(string.ascii_lowercase) for _ in range(16))
test_path = os.path.normpath(os.path.dirname(os.path.realpath(__file__))) + '/../'

#-----------------------------------------------
def bash(cmd, **kwargs):
    cmd_timeout = 300
    kwargs['stdout'] = subprocess.PIPE
    process = subprocess.Popen(cmd, **kwargs)
    try:
        out, _ = process.communicate(timeout=cmd_timeout)
    except subprocess.TimeoutExpired:
        process.kill()
        out, _ = process.communicate()
        raise AssertionError(
            "command timed out after %ds: %s" % (cmd_timeout, ' '.join(cmd)))

    return (out.decode('utf-8'), process.returncode)

#-----------------------------------------------
def admin(args, **kwargs):
    """ radosgw-admin command """
    cluster=get_config_cluster()
    cmd = [test_path + 'test-rgw-call.sh', 'call_rgw_admin', cluster] + args
    return bash(cmd, **kwargs)

#-----------------------------------------------
def rados(args, **kwargs):
    """ rados command """
    cluster=get_config_cluster()
    cmd = [test_path + 'test-rgw-call.sh', 'call_rgw_rados', cluster] + args
    return bash(cmd, **kwargs)

#------------------------------------------------------------------
# Rest API helper functions
#------------------------------------------------------------------

_dedup_caps_granted = False
#------------------------------------------------------------------------
def _ensure_dedup_caps():
    """Grant 'dedup=*' caps to the test user (once) so REST calls pass
       the RGWUserCaps check."""
    global _dedup_caps_granted
    if _dedup_caps_granted:
        return
    access_key = get_access_key()
    result = admin(['user', 'info', '--access-key', access_key])
    assert result[1] == 0, "failed to look up test user"
    info = json.loads(result[0])
    uid = info['user_id']
    tenant = info.get('tenant', '')
    if tenant:
        uid = tenant + '$' + uid
    result = admin(['caps', 'add', '--uid', uid, '--caps', 'dedup=*'])
    assert result[1] == 0, "failed to add dedup caps"
    log.debug("granted dedup=* caps to uid=%s", uid)
    _dedup_caps_granted = True

#-------------------------------------------------------------------------
def _admin_rest_url():
    hostname = get_config_host()
    port_no = get_config_port()
    scheme = 'https' if port_no in (443, 8443) else 'http'
    return f'{scheme}://{hostname}:{port_no}/admin/dedup'

#--------------------------------------------------------------------------
def admin_rest(method, params):
    """Send a signed GET/POST to /admin/dedup and return
       (body, returncode) matching the tuple that ``admin()`` returns."""
    _ensure_dedup_caps()
    url = f'{_admin_rest_url()}?{urllib.parse.urlencode(params, doseq=True)}'

    creds = Credentials(get_access_key(), get_secret_key())
    aws_req = AWSRequest(method=method, url=url)
    HmacV1Auth(creds).add_auth(aws_req)

    req = urllib.request.Request(url, method=method,
                                headers=dict(aws_req.headers))
    try:
        resp = urllib.request.urlopen(req, timeout=120)
        body = resp.read().decode('utf-8')
        return (body, 0)
    except urllib.error.HTTPError as e:
        body = e.read().decode('utf-8', errors='replace')
        log.error("admin_rest %s [params=%s] HTTP %d: %s",
                  method, params, e.code, body)
        return (body, 1)

#--------------------------------------------------------------
def dedup_admin(subcmd, **kwargs):
    """Invoke a dedup admin operation via REST API."""
    is_read = subcmd in ('stats',) or (subcmd == 'throttle' and kwargs.pop('stat', False))
    method = 'GET' if is_read else 'POST'
    params = {'op': subcmd}
    if subcmd == 'exec':
        params['yes-i-really-mean-it'] = ''
    for k, v in kwargs.items():
        params[k.replace('_', '-')] = str(v)
    log.debug("dedup_admin [REST %s]: params=%s", method, params)
    return admin_rest(method, params)

#--------------------------------------------------------------
def dedup_admin_cli(subcmd, *args):
    """Invoke a dedup admin operation via radosgw-admin CLI."""
    cli_args = ['dedup', subcmd]
    if subcmd == 'exec':
        cli_args.append('--yes-i-really-mean-it')
    cli_args += list(args)
    log.debug("dedup_admin_cli: args=%s", cli_args)
    return admin(cli_args)

#-----------------------------------------------
def gen_bucket_name():
    global num_buckets

    num_buckets += 1
    bucket_name = run_prefix + '-' + str(num_buckets)
    log.debug("bucket_name=%s", bucket_name);
    return bucket_name

#-----------------------------------------------
def get_buckets(num_buckets):
    bucket_names=[]
    for i in range(num_buckets):
        bucket_name=gen_bucket_name()
        bucket_names.append(bucket_name)

    return bucket_names


#==============================================
#-------------------------------------------------------------------------------
def verify_no_forgotten_buckets(conn):
    """returns False if any bucket existed at check time;
    deletes them for subsequent tests"""

    bucket_count = 0
    response = conn.list_buckets()

    # The 'Buckets' key always exists in a successful response
    for bucket in response['Buckets']:
        bucket_name = bucket['Name']
        log.warning("Forgotten bucket name = %s", bucket_name)
        delete_bucket_with_all_objects(bucket_name, conn)
        #conn.delete_bucket(Bucket=bucket_name)

        bucket_count += 1

    return bucket_count == 0


g_tenant_connections=[]
g_tenants=[]
g_tenant_user_ids=[]
g_simple_connection=[]

#-----------------------------------------------
def _make_s3_client(access_key, secret_key):
    """Create a boto3 S3 client for the configured RGW endpoint."""
    zonegroup = get_config_zonegroup()
    hostname = get_config_host()
    port_no = get_config_port()
    if port_no == 443 or port_no == 8443:
        scheme = 'https://'
    else:
        scheme = 'http://'
    return boto3.client('s3',
                        endpoint_url=scheme + hostname + ':' + str(port_no),
                        region_name=zonegroup,
                        aws_access_key_id=access_key,
                        aws_secret_access_key=secret_key)

#-----------------------------------------------
def close_all_connections():
    global g_simple_connection, g_tenant_connections, g_tenants, g_tenant_user_ids
    log.info("Teardown: Closing all connections")
    for conn in g_simple_connection:
        log.debug("close simple connection")
        verify_no_forgotten_buckets(conn)
        conn.close()

    for conn in g_tenant_connections:
        log.debug("close tenant connection")
        verify_no_forgotten_buckets(conn)
        conn.close()

    for uid, tenant in g_tenant_user_ids:
        log.debug("remove tenant user uid=%s tenant=%s", uid, tenant)
        result = admin(['user', 'rm', '--tenant', tenant, '--uid', uid, '--purge-data'])
        assert result[1] == 0

    g_simple_connection = []
    g_tenant_connections = []
    g_tenants = []
    g_tenant_user_ids = []

#-----------------------------------------------
def get_connections(req_count):
    global g_simple_connection
    conns=[]

    for i in range(min(req_count, len(g_simple_connection))):
        log.debug("recycle existing connection")
        conns.append(g_simple_connection[i])

    if len(conns) < req_count:
        access_key = get_access_key()
        secret_key = get_secret_key()

        for i in range(req_count - len(conns)):
            log.info("generate new connection")
            client = _make_s3_client(access_key, secret_key)
            g_simple_connection.append(client)
            conns.append(client)

    return conns

#-----------------------------------------------
def get_single_connection():
    conns=get_connections(1)
    return conns[0]


#-----------------------------------------------
def another_user(uid, tenant, display_name):
    global num_users
    num_users += 1

    timestamp = str(time.time())
    access_key = run_prefix + "_" + str(num_users) + "_ak_" + timestamp
    secret_key = run_prefix + "_" + str(num_users) + "_sk_" + timestamp

    cmd = ['user', 'create', '--uid', uid, '--tenant', tenant,
           '--access-key', access_key, '--secret-key', secret_key,
           '--display-name', display_name]
    result = admin(cmd)
    assert result[1] == 0

    return _make_s3_client(access_key, secret_key)

#-------------------------------------------------------------------------------
def gen_connections_multi(req_count):
    global g_tenant_connections, g_tenants, g_tenant_user_ids, num_conns

    assert len(g_tenants) == len(g_tenant_connections) == len(g_tenant_user_ids), \
        "tenant connection pool out of sync"

    log.debug("gen_connections_multi: Create connection and buckets ...")
    suffix = run_prefix

    tenants = []
    bucket_names = []
    conns = []

    recycle_count = min(req_count, len(g_tenant_connections))
    for i in range(recycle_count):
        log.debug("recycle existing tenants connection")
        conn = g_tenant_connections[i]
        conns.append(conn)
        tenants.append(g_tenants[i])
        # we need to create a new bucket as we remove existing buckets at cleanup
        bucket_name = gen_bucket_name()
        bucket_names.append(bucket_name)
        conn.create_bucket(Bucket=bucket_name)

    if len(conns) < req_count:
        for i in range(req_count - len(conns)):
            num_conns += 1
            user = gen_object_name("user", num_conns) + suffix
            display_name = gen_object_name("display", num_conns) + suffix
            tenant = gen_object_name("tenant", num_conns) + suffix
            g_tenants.append(tenant)
            g_tenant_user_ids.append((user, tenant))
            tenants.append(tenant)
            bucket_name = gen_bucket_name()
            bucket_names.append(bucket_name)
            log.debug("U=%s, T=%s, B=%s", user, tenant, bucket_name)

            conn = another_user(user, tenant, display_name)
            conn.create_bucket(Bucket=bucket_name)
            g_tenant_connections.append(conn)
            conns.append(conn)

    log.debug("gen_connections_multi: All connection and buckets are set")
    return (tenants, bucket_names, conns)

#-------------------------------------------------------------------------------
def create_buckets(conn, max_copies_count):
    bucket_names=[]
    for i in range(0, max_copies_count):
        bucket_name=gen_bucket_name()
        bucket_names.append(bucket_name)
        log.debug("conn.create_bucket(Bucket=%s)", bucket_name)
        conn.create_bucket(Bucket=bucket_name)

    return bucket_names


#####################
# dedup tests
#####################
OUT_DIR="/tmp/dedup/"
KB=(1024)
MB=(1024*KB)
SPLIT_HEAD=True
RADOS_OBJ_SIZE=(4*MB)
# The default multipart threshold size for S3cmd is 15 MB.
MULTIPART_SIZE=(15*MB)
default_config = TransferConfig(multipart_threshold=MULTIPART_SIZE, multipart_chunksize=MULTIPART_SIZE)
ETAG_ATTR="user.rgw.etag"

MAX_COPIES_PER_OBJ=128


DEDUP_MIN_OBJ_SIZE=(4*KB)
#-------------------------------------------------------------------------------
def _parse_yaml_size(val):
    """Parse a Ceph YAML size value like '4_K' or '64_M' into bytes."""
    val = val.strip().replace('_', '')
    if val.endswith('K'):
        return int(val[:-1]) * 1024
    elif val.endswith('M'):
        return int(val[:-1]) * 1024 * 1024
    elif val.endswith('G'):
        return int(val[:-1]) * 1024 * 1024 * 1024
    return int(val)

#-------------------------------------------------------------------------------
def setup_module(module):
    global DEDUP_MIN_OBJ_SIZE
    yaml_path = os.path.join(os.path.dirname(os.path.realpath(__file__)),
                             '../../../common/options/rgw.yaml.in')
    try:
        with open(yaml_path) as f:
            for line in f:
                if 'rgw_dedup_min_obj_size_for_dedup' in line:
                    for line in f:
                        if line.strip().startswith('default:'):
                            val = line.split(':', 1)[1].strip()
                            DEDUP_MIN_OBJ_SIZE = _parse_yaml_size(val)
                            log.info("DEDUP_MIN_OBJ_SIZE set from rgw.yaml.in: %d",
                                     DEDUP_MIN_OBJ_SIZE)
                            break
                    break
    except Exception as e:
        log.warning("Failed to read rgw.yaml.in (%s), using default: %d",
                    e, DEDUP_MIN_OBJ_SIZE)

#-------------------------------------------------------------------------------
def skip_small_objs_tests():
    if DEDUP_MIN_OBJ_SIZE > 4*KB:
        return True;

    # DEDUP_MIN_OBJ_SIZE used on-disk size and since block_size >= 4KB
    #   we won't skip any object
    log.info("DEDUP_MIN_OBJ_SIZE(%d) is too small to validate",
             DEDUP_MIN_OBJ_SIZE)
    return False

#-------------------------------------------------------------------------------
def write_file(filename, size):
    full_filename = OUT_DIR + filename

    fout = open(full_filename, "xb")
    fout.write(os.urandom(size))
    fout.close()


#-------------------------------------------------------------------------------
def print_size(caller, size):
    if (size < MB):
        log.debug("%s::size=%.2f KiB (%d Bytes)", caller, size/KB, size)
    else:
        log.debug("%s::size=%.2f MiB", caller, size/MB)


#-------------------------------------------------------------------------------
def write_random(files, size, min_copies_count=1, max_copies_count=4):
    global num_files
    assert(max_copies_count <= 4)
    num_files += 1
    filename = "OBJ_" + str(num_files) + str(size)
    copies_count=random.randint(min_copies_count, max_copies_count)
    files.append((filename, size, copies_count))
    write_file(filename, size)


#-------------------------------------------------------------------------------
def gen_files_fixed_copies(files, count, size, copies_count):
    global num_files

    for i in range(0, count):
        num_files += 1
        filename = "OBJ_" + str(num_files)

        files.append((filename, size, copies_count))
        log.debug("gen_files_fixed_size:%s, %d, %d", filename, size, copies_count)
        write_file(filename, size)


#-------------------------------------------------------------------------------
def gen_files_fixed_size(files, count, size, max_copies_count=4):
    global num_files

    for i in range(0, count):
        copies_count=random.randint(1, max_copies_count)
        num_files += 1
        filename = "OBJ_" + str(num_files)

        files.append((filename, size, copies_count))
        log.debug("gen_files_fixed_size:%s, %d, %d", filename, size, copies_count)
        write_file(filename, size)


#-------------------------------------------------------------------------------
def gen_files_in_range(files, count, min_size, max_size, alignment=RADOS_OBJ_SIZE):
    assert(min_size <= max_size)
    if min_size == 0:
        assert max_size > 1024

    size_range = max_size - min_size
    size=0
    for i in range(0, count):
        size = min_size + random.randint(1, size_range-1)
        if size == 0:
            size = 1024 * random.randint(1, 1024)

        log.debug("gen_files_in_range::size=%.2f MiB", size/MB)
        size_aligned = size - (size % alignment)
        if size_aligned == 0:
            size_aligned += alignment
            if size_aligned == 0:
                size_aligned = 4*MB

        assert(size)
        assert(size_aligned)
        # force dedup by setting min_copies_count to 2
        write_random(files, size_aligned, 2, 3)
        write_random(files, size, 1, 3)


#-------------------------------------------------------------------------------
def gen_files(files, start_size, factor, max_copies_count=4):
    size = start_size
    for i in range(1, factor+1):
        size2 = size + random.randint(1, size-1)
        write_random(files, size, 1, max_copies_count)
        write_random(files, size2, 1, max_copies_count)
        size  = size * 2;

#-------------------------------------------------------------------------------
def count_objects_in_bucket(bucket_name, conn):
    max_keys=1000
    continuation_token = None
    obj_count=0
    while True:
        log.debug("bucket_name=%s", bucket_name)
        list_args = {
            'Bucket': bucket_name,
            'MaxKeys': max_keys
        }
        if continuation_token:
            list_args['ContinuationToken'] = continuation_token

        listing=conn.list_objects_v2(**list_args)
        if 'Contents' not in listing or len(listing['Contents'])== 0:
            return obj_count

        obj_count += len(listing['Contents'])

        if 'NextContinuationToken' in listing:
            continuation_token = listing['NextContinuationToken']
            log.debug("count_objects_in_bucket: Token=%s, count=%d",
                      continuation_token, obj_count)
        else:
            return obj_count


#-------------------------------------------------------------------------------
def count_object_parts_in_all_buckets(verbose=False, expected_size=0):
    poolname = get_config_data_pool()
    result = rados(['lspools'])
    assert result[1] == 0
    pools = result[0].split()
    if poolname not in pools:
        if expected_size == 0 and not verbose:
            return 0
        raise AssertionError( "RADOS data pool '%s' not found (available pools: %s)"
                              % (poolname, ', '.join(pools) if pools else '(none)'))

    log.debug("Pool %s was found", poolname)

    result = rados(['ls', '-p ', poolname])
    assert result[1] == 0
    names=result[0].split()
    rados_count = len(names)
    if (rados_count > 1000):
        ### we can only do about 10 stat call per-second!!
        ### TBD: add obj_size to ls output to allow more efficient size check
        log.info(">>> rados obj_count(%d) is too high -> skip stat check",
                 len(names))
        expected_size = 0

    byte_size_total = 0
    ondisk_size_total = 0
    start_time = time.perf_counter()
    for rados_name in names:
        if verbose:
            log.debug(rados_name)
        if expected_size:
            result = rados(['-p ', poolname, 'stat', rados_name])
            assert result[1] == 0
            stat = result[0].split()
            byte_size=int(stat[-1])
            byte_size_total += byte_size
            ondisk_size_total += calc_on_disk_byte_size(byte_size)

    if expected_size:
        end_time = time.perf_counter()
        time_elapsed = end_time - start_time
        log.info("rados_count=%d, ondisk_size_total=%d, expected_size=%d, time=%d(sec)",
                 rados_count, ondisk_size_total, expected_size, time_elapsed)
        assert ondisk_size_total == expected_size

    if verbose:
        log.debug("Pool has %d rados objects", rados_count)

    return rados_count


#-------------------------------------------------------------------------------
def cleanup_local():
    if os.path.isdir(OUT_DIR):
        log.debug("Removing old directory " + OUT_DIR)
        shutil.rmtree(OUT_DIR)
        return True
    else:
        return False


#-------------------------------------------------------------------------------
def check_delete_objects_response(response):
    # Check for delete failures
    if 'Errors' in response and response['Errors']:
        log.error("Delete failures detected:")
        for error in response['Errors']:
            log.error("delete_objects::ERROR::Key=%s, Code=%s, Message=%s",
                      error['Key'], error['Code'], error['Message'])
        assert(0)
    else:
        log.debug("All objects deleted successfully.")


#-------------------------------------------------------------------------------
def delete_objects(conn, bucket_name, object_keys):
    response=conn.delete_objects(Bucket=bucket_name,
                                 Delete={"Objects": [{"Key": key} for key in object_keys]})

    # Check for delete failures
    check_delete_objects_response(response)


#-------------------------------------------------------------------------------
def delete_bucket_with_all_objects(bucket_name, conn):
    max_keys=1000
    continuation_token = None
    obj_count=0
    try:
        while True:
            list_args = {
                'Bucket': bucket_name,
                'MaxKeys': max_keys
            }
            if continuation_token:
                list_args['ContinuationToken'] = continuation_token

            listing=conn.list_objects_v2(**list_args)
            if 'Contents' not in listing or len(listing['Contents'])== 0:
                log.debug("Bucket '%s' is empty, skipping...", bucket_name)
                break

            objects=[]
            for obj in listing['Contents']:
                log.debug("delete_bucket_with_all_objects: add obj: %s", obj['Key'])
                objects.append({'Key': obj['Key']})

            obj_count += len(objects)
            log.debug("delete_bucket_with_all_objects: delete %d objs", obj_count)
            response=conn.delete_objects(Bucket=bucket_name, Delete={'Objects':objects})
            check_delete_objects_response(response)

            if 'NextContinuationToken' in listing:
                continuation_token = listing['NextContinuationToken']
                log.debug("delete_bucket_with_all_objects: Token=%s, count=%d",
                          continuation_token, obj_count)
            else:
                break

        log.debug("Removing Bucket '%s', obj_count=%d", bucket_name, obj_count)
        conn.delete_bucket(Bucket=bucket_name)
    except ClientError as e:
        error_code = e.response.get('Error', {}).get('Code', '')
        if error_code == 'NoSuchBucket':
            log.info("Bucket '%s' does not exist, skipping cleanup", bucket_name)
            return
        raise

#-------------------------------------------------------------------------------
def verify_pool_is_empty(conn, skip_bucket_check=False):
    result = admin(['gc', 'process', '--include-all'])
    assert result[1] == 0

    obj_count = count_object_parts_in_all_buckets(False, 0)
    if (obj_count):
        log.warning("verify_pool_is_empty: %d objects were found", obj_count)
        assert obj_count == 0

    if not skip_bucket_check:
        assert verify_no_forgotten_buckets(conn)

#-------------------------------------------------------------------------------
def cleanup(bucket_name, conn):
    cleanup_local()
    log.debug("delete_all_objects for bucket <%s>",bucket_name)
    delete_bucket_with_all_objects(bucket_name, conn)
    verify_pool_is_empty(conn)


#-------------------------------------------------------------------------------
def cleanup_all_buckets(bucket_names, conns):
    cleanup_local()
    for (bucket_name, conn) in zip(bucket_names, conns):
        log.debug("delete_all_objects for bucket <%s>",bucket_name)
        delete_bucket_with_all_objects(bucket_name, conn)

    verify_pool_is_empty(conns[0], True)
    for conn in conns:
        assert verify_no_forgotten_buckets(conn)


#-------------------------------------------------------------------------------
def gen_object_name(filename, index):
    return filename + "_" + str(index)


#-------------------------------------------------------------------------------
def calc_rados_obj_count(num_copies, obj_size, config):
    rados_obj_count = 0
    threshold = config.multipart_threshold
    if threshold < RADOS_OBJ_SIZE:
        if obj_size < 1*MB:
            rados_obj_count = 2
        else:
            rados_obj_count = math.ceil(obj_size/threshold)
            if obj_size >= threshold:
                rados_obj_count += 1

        log.debug(">>>obj_size=%.2f MiB, rados_obj_count=%d, num_copies=%d",
                  float(obj_size)/MB, rados_obj_count, num_copies)
        return rados_obj_count

    # split the object into parts
    full_parts_count = (obj_size // threshold)
    if full_parts_count :
        # each part is written separately so the last part can be incomplete
        rados_objs_per_full_part = math.ceil(threshold/RADOS_OBJ_SIZE)
        rados_obj_count = (full_parts_count * rados_objs_per_full_part)
        # add one part for an empty head-object
        rados_obj_count += 1

    partial_part = (obj_size % threshold)
    if partial_part:
        count = math.ceil(partial_part/RADOS_OBJ_SIZE)
        rados_obj_count += count

    log.debug("obj_size=%d/%.2f MiB, rados_obj_count=%d, num_copies=%d",
              obj_size, float(obj_size)/MB, rados_obj_count, num_copies)
    return rados_obj_count


BLOCK_SIZE=4096
#-------------------------------------------------------------------------------
def calc_on_disk_byte_size(byte_size):
    return (((byte_size+BLOCK_SIZE-1)//BLOCK_SIZE)*BLOCK_SIZE)


#-------------------------------------------------------------------------------
def calc_head_size(obj_size, config):
    on_disk_byte_size = calc_on_disk_byte_size(obj_size)
    threshold = config.multipart_threshold
    # Objects with size bigger than MULTIPART_SIZE are uploaded as multi-part
    # multi-part objects got a zero size Head objects
    if obj_size >= threshold:
        head_size = 0
    else:
        head_size = min(RADOS_OBJ_SIZE, on_disk_byte_size)

    return head_size


#-------------------------------------------------------------------------------
def calc_dedupable_space(obj_size, config):
    on_disk_byte_size = calc_on_disk_byte_size(obj_size)

    # Objects with size bigger than MULTIPART_SIZE are uploaded as multi-part
    # multi-part objects got a zero size Head objects
    if obj_size >= config.multipart_threshold:
        dedupable_space = on_disk_byte_size
    elif obj_size < DEDUP_MIN_OBJ_SIZE:
        dedupable_space = 0
    elif SPLIT_HEAD:
        dedupable_space = on_disk_byte_size
    else:
        dedupable_space = (on_disk_byte_size - min(on_disk_byte_size, RADOS_OBJ_SIZE))

    log.debug("obj_size=%.2f MiB, dedupable_space=%.2f MiB",
              float(obj_size)/MB, float(dedupable_space)/MB)
    return dedupable_space

#-------------------------------------------------------------------------------
def calc_split_objs_count(obj_size, num_copies, config):
    threshold = config.multipart_threshold
    on_disk_byte_size = calc_on_disk_byte_size(obj_size)

    if num_copies < 2 or not SPLIT_HEAD or obj_size >= threshold:
        return 0

    if on_disk_byte_size < DEDUP_MIN_OBJ_SIZE:
        return 0

    return 1


#-------------------------------------------------------------------------------
def calc_expected_stats(dedup_stats, obj_size, num_copies, config):
    dups_count = (num_copies - 1)
    dups_count = min(dups_count, MAX_COPIES_PER_OBJ)
    on_disk_byte_size = calc_on_disk_byte_size(obj_size)
    log.debug("obj_size=%d, on_disk_byte_size=%d", obj_size, on_disk_byte_size)
    threshold = config.multipart_threshold
    #dedup_stats.skip_shared_manifest = 0
    dedup_stats.size_before_dedup += (on_disk_byte_size * num_copies)
    if on_disk_byte_size < DEDUP_MIN_OBJ_SIZE and threshold > DEDUP_MIN_OBJ_SIZE:
        dedup_stats.skip_too_small += num_copies
        dedup_stats.skip_too_small_bytes += (on_disk_byte_size * num_copies)
        return

    dedup_stats.total_processed_objects += num_copies
    if num_copies == 1:
        dedup_stats.singleton_obj += 1
        dedup_stats.skip_singleton += 1
        dedup_stats.skip_singleton_bytes += on_disk_byte_size
    else:
        dedup_stats.skip_src_record += 1
        dedup_stats.set_shared_manifest_src += 1
        dedup_stats.set_hash += (dups_count + 1)
        dedup_stats.invalid_hash += (dups_count + 1)
        dedup_stats.unique_obj += 1
        dedup_stats.duplicate_obj += dups_count
        dedup_stats.deduped_obj += dups_count
        deduped_obj_bytes=calc_dedupable_space(on_disk_byte_size, config)
        dedup_stats.deduped_obj_bytes += (deduped_obj_bytes * dups_count)
        deduped_block_bytes=((deduped_obj_bytes+BLOCK_SIZE-1)//BLOCK_SIZE)*BLOCK_SIZE
        dedup_stats.dedup_bytes_estimate += (deduped_block_bytes * dups_count)


#-------------------------------------------------------------------------------
def calc_expected_results(files, config):
    duplicated_tail_objs=0
    rados_objects_total=0

    for f in files:
        filename=f[0]
        obj_size=f[1]
        num_copies=f[2]
        assert(obj_size)

        if num_copies > 0:
            log.debug("calc_expected_results::%s::size=%d, num_copies=%d", filename, obj_size, num_copies);
            rados_obj_count=calc_rados_obj_count(num_copies, obj_size, config)
            rados_objects_total += (rados_obj_count * num_copies)
            duplicated_tail_objs += ((num_copies-1) * (rados_obj_count-1))

    expected_rados_obj_count_post_dedup=(rados_objects_total-duplicated_tail_objs)
    log.debug("Post dedup expcted rados obj count = %d", expected_rados_obj_count_post_dedup)

    return expected_rados_obj_count_post_dedup


#-------------------------------------------------------------------------------
def print_files(files, config):
    for idx, f in enumerate(files):
        filename=f[0]
        obj_size=f[1]
        num_copies=f[2]
        assert(obj_size)
        split_head = calc_split_objs_count(obj_size, num_copies, config)
        log.info("[%d]%s::size=%d, num_copies=%d, split_head=%d",
                 idx, filename, obj_size, num_copies, split_head);


#-------------------------------------------------------------------------------
def upload_objects(bucket_name, files, indices, conn, config, check_obj_count):
    dedup_stats = Dedup_Stats()
    total_space=0
    duplicated_space=0
    duplicated_tail_objs=0
    rados_objects_total=0
    s3_objects_total=0
    split_head_objs=0

    for (f, idx) in zip(files, indices):
        filename=f[0]
        obj_size=f[1]
        num_copies=f[2]
        assert(obj_size)
        split_head_objs += calc_split_objs_count(obj_size, num_copies, config)
        calc_expected_stats(dedup_stats, obj_size, num_copies, config)
        total_space += (calc_on_disk_byte_size(obj_size) * num_copies)
        dedupable_space=calc_dedupable_space(obj_size, config)
        duplicated_space += ((num_copies-1) * dedupable_space)
        rados_obj_count=calc_rados_obj_count(num_copies, obj_size, config)
        rados_objects_total += (rados_obj_count * num_copies)
        duplicated_tail_objs += ((num_copies-1) * (rados_obj_count-1))
        log.debug("upload_objects::%s::size=%d, num_copies=%d", filename, obj_size, num_copies);
        s3_objects_total += num_copies
        if s3_objects_total and (s3_objects_total % 1000 == 0):
            log.debug("%d S3 objects were uploaded (%d rados objects), total size = %.2f MiB",
                      s3_objects_total, rados_objects_total, total_space/MB)
        for i in range(idx, num_copies):
            key = gen_object_name(filename, i)
            conn.upload_file(OUT_DIR + filename, bucket_name, key, Config=config)

    log.debug("==========================================")
    log.debug("Summary: %d S3 objects were uploaded (%d rados objects), total size = %.2f MiB",
             s3_objects_total, rados_objects_total, total_space/MB)
    log.debug("Based on calculation we should have %d rados objects", rados_objects_total)
    log.debug("Based on calculation we should have %d duplicated tail objs", duplicated_tail_objs)
    log.debug("Based on calculation we should have %.2f MiB total in pool", total_space/MB)
    log.debug("Based on calculation we should have %.2f MiB duplicated space in pool", duplicated_space/MB)
    log.debug("split_head_objs=%d, rados_objects_total=%d, duplicated_tail_objs=%d",
             split_head_objs, rados_objects_total, duplicated_tail_objs)
    expected_rados_obj_count_post_dedup=(split_head_objs+rados_objects_total-duplicated_tail_objs)
    log.debug("Post dedup expcted rados obj count = %d", expected_rados_obj_count_post_dedup)
    expcted_space_post_dedup=(total_space-duplicated_space)
    log.debug("Post dedup expcted data in pool = %.2f MiB", expcted_space_post_dedup/MB)
    if check_obj_count:
        log.debug("upload_objects: verify current Rados state - total_space=%d", total_space)
        # assert rados_objects_total == count_object_parts_in_all_buckets(True, dedup_stats.size_before_dedup)
        # skip size check as it is time consuming
        assert rados_objects_total == count_object_parts_in_all_buckets(False, 0)

    return (expected_rados_obj_count_post_dedup, dedup_stats, s3_objects_total)


#-------------------------------------------------------------------------------
def upload_objects_with_copy(files, conn, bucket_names, indices, config):
    dedup_stats = Dedup_Stats()
    total_space=0
    rados_objects_total=0
    s3_objects_total=0

    for (f, idx) in zip(files, indices):
        filename=f[0]
        obj_size=f[1]
        num_copies=f[2]
        assert(obj_size)
        head_size = calc_head_size(obj_size, config)
        obj_size_on_disk=calc_on_disk_byte_size(obj_size)
        log.debug("upload_objects_with_copy:obj_size=%d, on_disk_size=%d, head_size=%d",
                  obj_size, obj_size_on_disk, head_size);
        total_space += (obj_size_on_disk + (num_copies-1)*head_size)
        rados_obj_count=calc_rados_obj_count(num_copies, obj_size, config)
        tail_objs_count =rados_obj_count-1
        rados_objects_total += (tail_objs_count + num_copies)
        log.debug("upload_objects::%s::size=%d, num_copies=%d", filename, obj_size, num_copies);
        s3_objects_total += num_copies
        if s3_objects_total and (s3_objects_total % 1000 == 0):
            log.debug("%d S3 objects were uploaded (%d rados objects), total size = %.2f MiB",
                      s3_objects_total, rados_objects_total, total_space/MB)

        base_obj=dict()
        for i in range(idx, num_copies):
            key = gen_object_name(filename, i)
            bucket_name=bucket_names[i]
            if i == 0:
                base_obj = {'Bucket': bucket_name, 'Key': key}
                #log.info("upload_file: %s -> %s/%s", filename, bucket_name, key)
                conn.upload_file(OUT_DIR + filename, bucket_name, key, Config=config)
            else:
                log.debug("copy_obj: %s/%s -> %s/%s",
                          base_obj['Bucket'], base_obj['Key'], bucket_name, key)
                conn.copy_object(CopySource=base_obj, Bucket=bucket_name, Key=key)


    dedup_stats.deduped_obj = 0
    dedup_stats.size_before_dedup = total_space
    # No change should happen since tail-objects are already de-duplicated
    dedup_stats.dedup_bytes_estimate = 0
    expected_rados_obj_count_post_dedup=rados_objects_total

    log.info("upload_objects: verify current Rados state - total_space=%d", total_space)
    assert rados_objects_total == count_object_parts_in_all_buckets(False, total_space)

    return (expected_rados_obj_count_post_dedup, dedup_stats, s3_objects_total)


#-------------------------------------------------------------------------------
def upload_objects_multi(files, conns, bucket_names, indices, config, check_obj_count=True):
    max_tenants=len(conns)
    dedup_stats = Dedup_Stats()
    total_space=0
    duplicated_space=0
    duplicated_tail_objs=0
    rados_objects_total=0
    s3_objects_total=0
    split_head_objs=0

    for (f, idx) in zip(files, indices):
        filename=f[0]
        obj_size=f[1]
        num_copies=f[2]
        assert(obj_size)
        split_head_objs += calc_split_objs_count(obj_size, num_copies, config)
        calc_expected_stats(dedup_stats, obj_size, num_copies, config)
        total_space += (calc_on_disk_byte_size(obj_size) * num_copies)
        dedupable_space=calc_dedupable_space(obj_size, config)
        duplicated_space += ((num_copies-1) * dedupable_space)
        rados_obj_count=calc_rados_obj_count(num_copies, obj_size, config)
        rados_objects_total += (rados_obj_count * num_copies)
        duplicated_tail_objs += ((num_copies-1) * (rados_obj_count-1))
        log.debug("upload_objects::%s::size=%d, num_copies=%d", filename, obj_size, num_copies);
        s3_objects_total += num_copies
        if s3_objects_total and (s3_objects_total % 1000 == 0):
            log.debug("%d S3 objects were uploaded (%d rados objects), total size = %.2f MiB",
                      s3_objects_total, rados_objects_total, total_space/MB)
        for i in range(idx, num_copies):
            ten_id = i % max_tenants
            key = gen_object_name(filename, i)
            conns[ten_id].upload_file(OUT_DIR + filename, bucket_names[ten_id], key, Config=config)
            log.debug("upload_objects::<%s/%s>", bucket_names[ten_id], key)

    log.debug("==========================================")
    log.debug("Summary:%d S3 objects were uploaded (%d rados objects), total size = %.2f MiB",
              s3_objects_total, rados_objects_total, total_space/MB)
    log.debug("Based on calculation we should have %d rados objects", rados_objects_total)
    log.debug("Based on calculation we should have %d duplicated tail objs", duplicated_tail_objs)
    log.debug("Based on calculation we should have %.2f MiB total in pool", total_space/MB)
    log.debug("Based on calculation we should have %.2f MiB duplicated space in pool", duplicated_space/MB)

    s3_object_count=0
    for (bucket_name, conn) in zip(bucket_names, conns):
        s3_object_count += count_objects_in_bucket(bucket_name, conn)

    log.debug("bucket listings reported a total of %d s3 objects", s3_object_count)
    expected_rados_obj_count_post_dedup=(split_head_objs+rados_objects_total-duplicated_tail_objs)
    log.debug("Post dedup expcted rados obj count = %d", expected_rados_obj_count_post_dedup)
    expcted_space_post_dedup=(total_space-duplicated_space)
    log.debug("Post dedup expcted data in pool = %.2f MiB", expcted_space_post_dedup/MB)
    if check_obj_count:
        log.debug("upload_objects_multi: verify current Rados state (obj/size)")
        #assert rados_objects_total == count_object_parts_in_all_buckets(True, dedup_stats.size_before_dedup)
        assert rados_objects_total == count_object_parts_in_all_buckets(False, 0)
        assert (s3_object_count == s3_objects_total)

    return (expected_rados_obj_count_post_dedup, dedup_stats, s3_objects_total)


#---------------------------------------------------------------------------
def _s3_credentials(conn):
    """Extract AK/SK from a boto3 client for fork-safe worker processes."""
    creds = conn._request_signer._credentials
    return creds.access_key, creds.secret_key


def _transfer_config_kwargs(config):
    """TransferConfig doesn't survive pickling into spawned workers."""
    # Add any other TransferConfig field the tests start setting here.
    return {'multipart_threshold': config.multipart_threshold,
            'multipart_chunksize': config.multipart_chunksize}


#---------------------------------------------------------------------------
def proc_upload(proc_id, num_procs, files, access_key, secret_key,
                bucket_name, indices, config_kwargs):
    # Reload config: spawned workers (py3.14 default) don't inherit it.
    _load_config()
    config = TransferConfig(**config_kwargs)
    conn = _make_s3_client(access_key, secret_key)
    count=0
    for (f, idx) in zip(files, indices):
        filename=f[0]
        obj_size=f[1]
        num_copies=f[2]
        assert(obj_size)
        log.debug("upload_objects::%s::size=%d, num_copies=%d", filename, obj_size, num_copies);
        for i in range(idx, num_copies):
            target_proc = (count % num_procs)
            count += 1
            if (proc_id == target_proc):
                key = gen_object_name(filename, i)
                conn.upload_file(OUT_DIR+filename, bucket_name, key, Config=config)
                log.debug("[%d]upload_objects::<%s/%s>", proc_id, bucket_name, key)


#---------------------------------------------------------------------------
def procs_upload_objects(files, conns, bucket_names, indices, config, check_obj_count=True):
    num_procs=len(conns)
    proc_list=list()
    for idx in range(num_procs):
        # Seems the processes are much faster than threads (probably due to python gil)
        access_key, secret_key = _s3_credentials(conns[idx])
        p=Process(target=proc_upload,
                  args=(idx, num_procs, files, access_key, secret_key,
                        bucket_names[idx], indices,
                        _transfer_config_kwargs(config)))
        proc_list.append(p)
        proc_list[idx].start()

    dedup_stats = Dedup_Stats()
    total_space=0
    duplicated_space=0
    duplicated_tail_objs=0
    rados_objects_total=0
    s3_objects_total=0
    split_head_objs=0

    for (f, idx) in zip(files, indices):
        filename=f[0]
        obj_size=f[1]
        num_copies=f[2]
        assert(obj_size)
        split_head_objs += calc_split_objs_count(obj_size, num_copies, config)
        calc_expected_stats(dedup_stats, obj_size, num_copies, config)
        total_space += (calc_on_disk_byte_size(obj_size) * num_copies)
        dedupable_space=calc_dedupable_space(obj_size, config)
        duplicated_space += ((num_copies-1) * dedupable_space)
        rados_obj_count=calc_rados_obj_count(num_copies, obj_size, config)
        rados_objects_total += (rados_obj_count * num_copies)
        duplicated_tail_objs += ((num_copies-1) * (rados_obj_count-1))
        log.debug("upload_objects::%s::size=%d, num_copies=%d", filename, obj_size, num_copies);
        s3_objects_total += num_copies

    # wait for all worker proc to join
    for idx in range(num_procs):
        proc_list[idx].join()

    log.debug("==========================================")
    log.debug("Summary:%d S3 objects were uploaded (%d rados objects), total size = %.2f MiB",
              s3_objects_total, rados_objects_total, total_space/MB)
    log.debug("Based on calculation we should have %d rados objects", rados_objects_total)
    log.debug("Based on calculation we should have %d duplicated tail objs", duplicated_tail_objs)
    log.debug("Based on calculation we should have %.2f MiB total in pool", total_space/MB)
    log.debug("Based on calculation we should have %.2f MiB duplicated space in pool", duplicated_space/MB)

    s3_object_count=0
    for (bucket_name, conn) in zip(bucket_names, conns):
        s3_object_count += count_objects_in_bucket(bucket_name, conn)

    log.debug("bucket listings reported a total of %d s3 objects", s3_object_count)
    expected_rados_obj_count_post_dedup=(split_head_objs+rados_objects_total-duplicated_tail_objs)
    log.debug("Post dedup expcted rados obj count = %d", expected_rados_obj_count_post_dedup)
    expcted_space_post_dedup=(total_space-duplicated_space)
    log.debug("Post dedup expcted data in pool = %.2f MiB", expcted_space_post_dedup/MB)
    if check_obj_count:
        log.debug("procs_upload_objects:: count_object_parts_in_all_buckets()")
        #assert rados_objects_total == count_object_parts_in_all_buckets(True, dedup_stats.size_before_dedup)
        assert rados_objects_total == count_object_parts_in_all_buckets(False, 0)
        assert (s3_object_count == s3_objects_total)

    return (expected_rados_obj_count_post_dedup, dedup_stats, s3_objects_total)

#-------------------------------------------------------------------------------
def check_if_any_obj_exists(bucket_name, delete_list, conn):
    delete_set = set(delete_list)
    max_keys=1000
    continuation_token = None

    while True:
        list_args = {
            'Bucket': bucket_name,
            'MaxKeys': max_keys
        }
        if continuation_token:
            list_args['ContinuationToken'] = continuation_token

        listing=conn.list_objects_v2(**list_args)
        if 'Contents' in listing:
            for obj in listing['Contents']:
                key=obj['Key']
                log.debug("check_if_any_obj_exists: key=%s", key)
                if obj['Key'] in delete_set:
                    log.warning("Deleted key <%s> was found in bucket", key)
                    return True

        if 'NextContinuationToken' in listing:
            continuation_token = listing['NextContinuationToken']
            log.debug("check_if_any_obj_exists: Token=%s", continuation_token)
        else:
            break

    return False

#-------------------------------------------------------------------------------
def delete_objects_multi(conns, bucket_names, ten_id, object_keys):
    conn = conns[ten_id]
    bucket_name = bucket_names[ten_id]
    delete_objects(conn, bucket_name, object_keys)

#-------------------------------------------------------------------------------
def delete_dup_objects_multi(files, conns, bucket_names):
    max_tenants=len(conns)
    tenants_obj_lists = [[] for _ in range(max_tenants)]

    for f in files:
        filename=f[0]
        num_copies=f[2]
        if num_copies > 1:
            start_idx=1
            for i in range(start_idx, num_copies):
                key = gen_object_name(filename, i)
                log.debug("delete_dup_objects_multi: delete key::%s::", key);
                ten_id = i % max_tenants
                object_keys = tenants_obj_lists[ten_id]
                object_keys.append(key)
                # flush delete request after every 500 objects
                if len(object_keys) >= 500:
                    delete_objects_multi(conns, bucket_names, ten_id, object_keys)
                    object_keys.clear()

    # remove leftover objects
    for ten_id in range(max_tenants):
        object_keys = tenants_obj_lists[ten_id]
        if len(object_keys):
            delete_objects_multi(conns, bucket_names, ten_id, object_keys)

    # must call garbage collection for predictable count
    result = admin(['gc', 'process', '--include-all'])
    assert result[1] == 0


#-------------------------------------------------------------------------------
def delete_dup_objects(bucket_name, files, conn):
    delete_list_total=[]
    object_keys=[]

    for f in files:
        filename=f[0]
        num_copies=f[2]
        if num_copies > 1:
            start_idx=1
            for i in range(start_idx, num_copies):
                key = gen_object_name(filename, i)
                log.debug("delete key::%s::", key);
                delete_list_total.append(key)
                object_keys.append(key)

            # flush delete request after every 500 files
            if len(object_keys) >= 500:
                delete_objects(conn, bucket_name, object_keys)
                object_keys.clear()


    # remove leftover objects
    if len(object_keys):
        delete_objects(conn, bucket_name, object_keys)

    verify=True
    if verify:
        log.debug("delete_dup_objects: verify delete_list_total")
        assert(check_if_any_obj_exists(bucket_name, delete_list_total, conn)==False)

    # must call garbage collection for predictable count
    result = admin(['gc', 'process', '--include-all'])
    assert result[1] == 0


#-------------------------------------------------------------------------------
def verify_objects(bucket_name, files, conn, expected_results, config, delete_dups):
    if expected_results:
        assert expected_results == count_object_parts_in_all_buckets(True)

    tmpfile = OUT_DIR + "temp"
    for f in files:
        filename=f[0]
        obj_size=f[1]
        num_copies=f[2]
        log.debug("comparing file=%s, size=%d, copies=%d", filename, obj_size, num_copies)

        ### first verify duplicates at index 1 and higher
        for i in range(1, num_copies):
            filecmp.clear_cache()
            key = gen_object_name(filename, i)
            conn.download_file(bucket_name, key, tmpfile, Config=config)
            equal = filecmp.cmp(tmpfile, OUT_DIR + filename, shallow=False)
            assert equal ,"Files %s and %s differ!!" % (key, tmpfile)
            os.remove(tmpfile)

    ### Then delete all duplicates
    if delete_dups:
        delete_dup_objects(bucket_name, files, conn)

    ### Last, verify the object at index zero making sure refcount works
    filecmp.clear_cache()
    i = 0
    for f in files:
        filename=f[0]
        key = gen_object_name(filename, i)
        conn.download_file(bucket_name, key, tmpfile, Config=config)
        equal = filecmp.cmp(tmpfile, OUT_DIR + filename, shallow=False)
        assert equal ,"Files %s and %s differ!!" % (key, tmpfile)
        os.remove(tmpfile)

    log.debug("verify_objects::completed successfully!!")

#-------------------------------------------------------------------------------
def verify_objects_copy(bucket_name, files, conn, expected_results, config):
    if expected_results:
        assert expected_results == count_object_parts_in_all_buckets(True)

    tmpfile = OUT_DIR + "temp"
    for f in files:
        filename=f[0]
        obj_size=f[1]
        num_copies=f[2]
        log.debug("comparing copy =%s, size=%d, copies=%d", filename, obj_size, num_copies)

        for i in range(0, num_copies):
            filecmp.clear_cache()
            key = gen_object_name(filename, i) + "_cp"
            conn.download_file(bucket_name, key, tmpfile, Config=config)
            equal = filecmp.cmp(tmpfile, OUT_DIR + filename, shallow=False)
            assert equal ,"Files %s and %s differ!!" % (key, tmpfile)
            os.remove(tmpfile)

    log.debug("verify_objects_copy::completed successfully!!")

#-------------------------------------------------------------------------------
def verify_objects_multi(files, conns, bucket_names, expected_results, config, delete_dups):
    if expected_results:
        assert expected_results == count_object_parts_in_all_buckets(True)

    max_tenants=len(conns)
    tmpfile = OUT_DIR + "temp"
    for f in files:
        filename=f[0]
        obj_size=f[1]
        num_copies=f[2]
        log.debug("comparing file=%s, size=%d, copies=%d", filename, obj_size, num_copies)
        ### first verify duplicates at index 1 and higher
        for i in range(1, num_copies):
            filecmp.clear_cache()
            key = gen_object_name(filename, i)
            ten_id = i % max_tenants
            log.debug("comparing object %s/%s with file %s", bucket_names[ten_id], key, filename)
            conns[ten_id].download_file(bucket_names[ten_id], key, tmpfile,
                                        Config=config)
            equal = filecmp.cmp(tmpfile, OUT_DIR + filename, shallow=False)
            assert equal ,"Files %s and %s differ!!" % (key, tmpfile)
            os.remove(tmpfile)

    ### Then delete all duplicates
    if delete_dups:
        delete_dup_objects_multi(files, conns, bucket_names)

    ### Last, verify the object at index zero making sure refcount works
    filecmp.clear_cache()
    i = 0
    for f in files:
        filename=f[0]
        key = gen_object_name(filename, i)
        ten_id = i % max_tenants
        log.debug("comparing object %s/%s with file %s", bucket_names[ten_id], key, filename)
        conns[ten_id].download_file(bucket_names[ten_id], key, tmpfile,
                                    Config=config)
        equal = filecmp.cmp(tmpfile, OUT_DIR + filename, shallow=False)
        assert equal ,"Files %s and %s differ!!" % (key, tmpfile)
        os.remove(tmpfile)

    log.debug("verify_objects_multi::completed successfully!!")


#-------------------------------------------------------------------------------
def thread_verify(thread_id, num_threads, files, conn, bucket, config):
    tmpfile = OUT_DIR + "temp" + str(thread_id)
    count = 0
    for f in files:
        filename=f[0]
        obj_size=f[1]
        num_copies=f[2]
        log.debug("comparing file=%s, size=%d, copies=%d", filename, obj_size, num_copies)
        for i in range(0, num_copies):
            target_thread = count % num_threads
            count += 1
            if thread_id == target_thread:
                key = gen_object_name(filename, i)
                log.debug("comparing object %s with file %s", key, filename)
                conn.download_file(bucket, key, tmpfile, Config=config)
                equal = filecmp.cmp(tmpfile, OUT_DIR + filename, shallow=False)
                assert equal ,"Files %s and %s differ!!" % (key, tmpfile)
                os.remove(tmpfile)


#-------------------------------------------------------------------------------
def threads_verify_objects(files, conns, bucket_names, expected_results, config):
    num_threads=len(conns)
    thread_list=list()

    for idx in range(num_threads):
        t=threading.Thread(target=thread_verify,
                           args=(idx, num_threads, files, conns[idx], bucket_names[idx], config))
        thread_list.append(t)
        thread_list[idx].start()

    # wait for all worker thread to join
    for idx in range(num_threads):
        thread_list[idx].join()

    assert expected_results == count_object_parts_in_all_buckets(True)
    log.debug("threads_verify_objects::completed successfully!!")


#-------------------------------------------------------------------------------
def print_dedup_stats(dedup_stats):
    log.info("===============================================")

    for key in dedup_stats.__dict__:
        log.info("dedup_stats[%s] = %d", key, dedup_stats.__dict__[key])

    log.info("===============================================")

#-------------------------------------------------------------------------------
def print_dedup_stats_diff(actual, expected):
    for (key1, key2) in zip(actual.__dict__, expected.__dict__):
        if (actual.__dict__[key1] != expected.__dict__[key2]):
            log.error("actual[%s] = %d != expected[%s] = %d",
                      key1, actual.__dict__[key1], key2, expected.__dict__[key2])


#-------------------------------------------------------------------------------
def reset_full_dedup_stats(dedup_stats):
    dedup_stats.total_processed_objects = 0
    dedup_stats.set_shared_manifest_src = 0
    dedup_stats.deduped_obj = 0
    dedup_stats.deduped_obj_bytes = 0
    dedup_stats.skip_shared_manifest = 0
    dedup_stats.skip_src_record = 0
    dedup_stats.skip_singleton = 0
    dedup_stats.skip_singleton_bytes = 0
    dedup_stats.skip_changed_object = 0
    dedup_stats.corrupted_etag = 0
    dedup_stats.hash_mismatch = 0
    dedup_stats.valid_hash = 0
    dedup_stats.invalid_hash = 0
    dedup_stats.set_hash = 0


#-------------------------------------------------------------------------------
def read_full_dedup_stats(dedup_stats, md5_stats):
    main = md5_stats['main']
    dedup_stats.total_processed_objects = main['Total processed objects']
    dedup_stats.set_shared_manifest_src = main['Set Shared-Manifest SRC']
    dedup_stats.deduped_obj = main['Deduped Obj (this cycle)']
    dedup_stats.deduped_obj_bytes = main['Deduped Bytes(this cycle)']

    skipped = md5_stats['skipped']
    dedup_stats.skip_shared_manifest = skipped['Skipped shared_manifest']
    dedup_stats.skip_src_record = skipped['Skipped source record']
    dedup_stats.skip_singleton = skipped['Skipped singleton objs']
    if dedup_stats.skip_singleton:
        dedup_stats.skip_singleton_bytes = skipped['Skipped singleton Bytes']
    key='Skipped Changed Object'
    if key in skipped:
        dedup_stats.skip_changed_object = skipped[key]
    key='Skipped Compressed objs'
    if key in skipped:
        dedup_stats.skip_compressed_objs = skipped[key]
        dedup_stats.skip_compressed_bytes = skipped['Skipped Compressed Bytes']

    notify=md5_stats['notify']

    key='Compressed objs'
    if key in notify:
        dedup_stats.compressed_objs = notify[key]
        dedup_stats.compressed_bytes = notify['Compressed Bytes']
    key='Deduped Compressed objs'
    if key in notify:
        dedup_stats.deduped_compressed_objects = notify[key]
    key='Set Compression on TGT'
    if key in notify:
        dedup_stats.set_compression_on_tgt = notify[key]
    key='Clear Compression on TGT'
    if key in notify:
        dedup_stats.clear_compression_on_tgt = notify[key]
    dedup_stats.valid_hash = notify['Valid HASH attrs']
    dedup_stats.invalid_hash = notify['Invalid HASH attrs']
    key='Set HASH'
    if key in notify:
        dedup_stats.set_hash = notify[key]

    sys_failures = md5_stats['system failures']
    key='Corrupted ETAG'
    if key in sys_failures:
        dedup_stats.corrupted_etag = sys_failures[key]

    log_failures = md5_stats['logical failures']
    key='HASH mismatch'
    if key in log_failures:
        dedup_stats.hash_mismatch = log_failures[key]


#-------------------------------------------------------------------------------
def read_dedup_ratio(jstats, field):
    dedup_ratio=Dedup_Ratio()
    json=jstats[field]
    dedup_ratio.s3_bytes_before=json['s3_bytes_before']
    dedup_ratio.s3_bytes_after=json['s3_bytes_after']
    dedup_ratio.ratio=json['dedup_ratio']

    log.debug("%s::before=%d, after=%d, ratio=%f", field,
             dedup_ratio.s3_bytes_before, dedup_ratio.s3_bytes_after,
             dedup_ratio.ratio)
    return dedup_ratio

#-------------------------------------------------------------------------------
def verify_dedup_ratio(expected_dedup_stats, dedup_ratio):
    s3_bytes_before = expected_dedup_stats.size_before_dedup
    s3_dedup_bytes  = expected_dedup_stats.dedup_bytes_estimate
    s3_bytes_after  = s3_bytes_before - s3_dedup_bytes
    skipped_bytes   = (expected_dedup_stats.skip_too_small_bytes +
                       expected_dedup_stats.non_default_storage_class_objs_bytes)
    #s3_bytes_after -= skipped_bytes
    if (s3_bytes_before > s3_bytes_after) and s3_bytes_after:
        ratio = s3_bytes_before/s3_bytes_after
    else:
        ratio = 0


    log.debug("skip_too_small_bytes = %d", expected_dedup_stats.skip_too_small_bytes)
    if expected_dedup_stats.non_default_storage_class_objs_bytes:
        log.debug("non_default_storage_class_objs_bytes= %d",
                 expected_dedup_stats.non_default_storage_class_objs_bytes)

    log.debug("s3_bytes_before = %d/%d", s3_bytes_before, dedup_ratio.s3_bytes_before)
    log.debug("s3_dedup_bytes = %d", s3_dedup_bytes);
    log.debug("s3_bytes_after = %d/%d", s3_bytes_after, dedup_ratio.s3_bytes_after)
    log.debug("ratio = %f/%f", ratio, dedup_ratio.ratio)

    assert s3_bytes_before == dedup_ratio.s3_bytes_before
    assert s3_bytes_after == dedup_ratio.s3_bytes_after
    assert ratio == dedup_ratio.ratio

#-------------------------------------------------------------------------------
def read_dedup_stats(dry_run):
    log.debug("read_dedup_stats: dry_run=%s", dry_run)
    dedup_work_was_completed = False
    dedup_stats=Dedup_Stats()
    dedup_ratio_estimate=Dedup_Ratio()
    dedup_ratio_actual=Dedup_Ratio()

    result = dedup_admin('stats')
    assert result[1] == 0

    jstats=json.loads(result[0])
    worker_stats=jstats['worker_stats']
    main=worker_stats['main']
    skipped=worker_stats['skipped']
    notify=worker_stats['notify']
    dedup_stats.size_before_dedup = main['Accum byte size Ingress Objs']
    key='Ingress skip: too small objs'
    if key in skipped:
        dedup_stats.skip_too_small = skipped[key]
        dedup_stats.skip_too_small_bytes = skipped['Ingress skip: too small bytes']

    key='non default storage class objs bytes'
    if key in notify:
        dedup_stats.non_default_storage_class_objs_bytes = notify[key]

    key='md5_stats'
    if key in jstats:
        md5_stats=jstats[key]
        main=md5_stats['main']
        #dedup_stats.loaded_objects = main['Loaded objects']
        if dry_run == False:
            read_full_dedup_stats(dedup_stats, md5_stats)

        dedup_stats.singleton_obj = main['Singleton Obj']
        dedup_stats.unique_obj = main['Unique Obj']
        dedup_stats.duplicate_obj = main['Duplicate Obj']
        dedup_stats.dedup_bytes_estimate = main['Dedup Bytes Estimate']

    dedup_work_was_completed=jstats['completed']
    if dedup_work_was_completed:
        dedup_ratio_estimate=read_dedup_ratio(jstats, 'dedup_ratio_estimate')
        dedup_ratio_actual=read_dedup_ratio(jstats, 'dedup_ratio_actual')
    else:
        log.debug("Uncompleted!")

    return (dedup_work_was_completed, dedup_stats, dedup_ratio_estimate, dedup_ratio_actual)


#-------------------------------------------------------------------------------
def set_bucket_index_throttling(limit):
    log.debug("set_bucket_index_throttling(%d)", limit);
    result = dedup_admin('throttle', max_bucket_index_ops=limit)

    assert result[1] == 0
    log.debug(result[0])

#-------------------------------------------------------------------------------
def exec_dedup_internal(expected_dedup_stats, dry_run, max_dedup_time):
    ### set throttling to a rand val between 50-200 IOPS (i.e. 50K-200K objs)
    limit=random.randint(50, 200)
    set_bucket_index_throttling(limit)

    log.info("sending exec_dedup request: dry_run=%s", dry_run)
    if dry_run:
        result = dedup_admin('estimate')
        reset_full_dedup_stats(expected_dedup_stats)
    else:
        result = dedup_admin('exec')

    assert result[1] == 0
    log.debug("wait for dedup to complete")

    dedup_time = 0
    dedup_timeout = 3
    dedup_stats = Dedup_Stats()
    dedup_ratio=Dedup_Ratio()
    wait_for_completion = True
    while wait_for_completion:
        assert dedup_time < max_dedup_time
        time.sleep(dedup_timeout)
        dedup_time += dedup_timeout
        ret = read_dedup_stats(dry_run)
        if ret[0]:
            wait_for_completion = False
            log.info("dedup completed in %d seconds", dedup_time)
            return (dedup_time, ret[1], ret[2], ret[3])
        else:
            ### set throttling to a rand val between 50-200 IOPS (i.e. 50K-200K objs)
            limit=random.randint(50, 200)
            set_bucket_index_throttling(limit)

#-------------------------------------------------------------------------------
def exec_dedup(expected_dedup_stats, dry_run, verify_stats=True, post_dedup_size=0):
    # dedup should complete in less than 5 minutes
    max_dedup_time = 5*60
    if expected_dedup_stats.deduped_obj > 10000:
        max_dedup_time = 20 * 60
    elif expected_dedup_stats.deduped_obj > 5000:
        max_dedup_time = 10 * 60
    elif expected_dedup_stats.deduped_obj > 1000:
        max_dedup_time = 5 * 60

    ret=exec_dedup_internal(expected_dedup_stats, dry_run, max_dedup_time)
    dedup_time = ret[0]
    dedup_stats = ret[1]
    dedup_ratio_estimate = ret[2]
    dedup_ratio_actual = ret[3]
    log.debug("exec_dedup: verify_dedup_ratio")
    verify_dedup_ratio(expected_dedup_stats, dedup_ratio_estimate)
    if post_dedup_size == 0:
        post_dedup_size = dedup_ratio_estimate.s3_bytes_after
        log.info("exec_dedup: post_dedup_size == 0 -> %d", post_dedup_size)

    # no need to check after dry-run which doesn't change anything
    if dry_run:
        post_dedup_size = 0

    count_object_parts_in_all_buckets(True, post_dedup_size)
    if verify_stats == False:
        return ret

    #dedup_stats.set_hash = dedup_stats.invalid_hash
    if dedup_stats != expected_dedup_stats:
        log.debug("==================================================")
        print_dedup_stats_diff(dedup_stats, expected_dedup_stats)
        #print_dedup_stats(dedup_stats)
        log.debug("==================================================\n")
        assert dedup_stats == expected_dedup_stats

    log.debug("expcted_dedup::stats check completed successfully!!")
    return ret

#-------------------------------------------------------------------------------
def prepare_test():
    cleanup_local()

    # run garbage collection before counting
    result = admin(['gc', 'process', '--include-all'])
    assert result[1] == 0

    #make sure we are starting with all buckets empty
    if count_object_parts_in_all_buckets(False, 0) != 0:
        log.warning("The system was left dirty from previous run");
        log.warning("Make sure to remove all objects before starting");
        assert(0)

    os.mkdir(OUT_DIR)

#-------------------------------------------------------------------------------
def small_single_part_objs_dedup(conn, bucket_name, dry_run):
    # 1) generate small random files and store them on disk
    # 2) upload a random number of copies from each file to bucket
    # 3) execute DEDUP!!
    #    Read dedup stat-counters:
    #    5.a verify that objects smaller than RADOS_OBJ_SIZE were skipped
    if skip_small_objs_tests():
        return

    prepare_test()
    try:
        files=[]
        num_files=5 # [64B-2048B]
        base_size = 64
        log.debug("generate files: base size=%d Bytes, max_size=%d Bytes",
                  base_size, (pow(2, num_files) * base_size))

        gen_files(files, base_size, num_files)
        bucket = conn.create_bucket(Bucket=bucket_name)
        log.debug("upload objects to bucket <%s> ...", bucket_name)
        indices = [0] * len(files)
        check_obj_count=True
        ret = upload_objects(bucket_name, files, indices, conn, default_config, check_obj_count)
        expected_results = ret[0]
        dedup_stats = ret[1]
        s3_objects_total = ret[2]

        # expected stats for small objects - all zeros except for skip_too_small
        small_objs_dedup_stats = Dedup_Stats()
        small_objs_dedup_stats.size_before_dedup = dedup_stats.size_before_dedup
        small_objs_dedup_stats.skip_too_small_bytes=dedup_stats.size_before_dedup
        small_objs_dedup_stats.skip_too_small = s3_objects_total

        exec_dedup(dedup_stats, dry_run)
        if dry_run == False:
            log.debug("Verify all objects")
            verify_objects(bucket_name, files, conn, expected_results, default_config, True)
    finally:
        # cleanup must be executed even after a failure
        cleanup(bucket_name, conn)


#-------------------------------------------------------------------------------
def simple_dedup(conn, files, bucket_name, run_cleanup_after, config, dry_run):
    # 1) generate random files and store them on disk
    # 2) upload a random number of copies of each file to bucket
    # 3) calculate current count of rados objects and pool size
    # 4) calculate expected count of rados objects and pool size *post dedup*

    # 5) execute DEDUP!!
    #    Read dedup stat-counters:
    #    5.a verify that objects smaller than RADOS_OBJ_SIZE were skipped
    #    5.b verify that all objects larger than RADOS_OBJ_SIZE were processed/loaded
    #    5.c verify that objects with single occurrence were skipped
    #    5.d verify that we calculate the correct number of unique and dedup objects
    #
    # 6) Read all objects from bucket and compare them to their stored copy *before dedup*
    #         This step is used to make sure objects were not corrupted by dedup
    # 7) count number and size of in-pool rados objects and compare with expected
    #         This step is used to make sure dedup removed *all* duplications
    # 8) delete all objects from bucket using s3 API
    # 9) call GC to make sure everything was removed
    #10) verify that there is nothing left on pool (i.e. ref-count is working)
    try:
        log.debug("conn.create_bucket(%s)", bucket_name)
        bucket = conn.create_bucket(Bucket=bucket_name)
        indices = [0] * len(files)
        log.debug("upload objects to bucket <%s> ...", bucket_name)
        check_obj_count=True
        ret = upload_objects(bucket_name, files, indices, conn, config, check_obj_count)
        expected_results = ret[0]
        dedup_stats = ret[1]
        log.info("%d S3 objects were uploaded", ret[2])
        exec_dedup(dedup_stats, dry_run)
        if dry_run == False:
            log.debug("Verify all objects")
            verify_objects(bucket_name, files, conn, expected_results, config, run_cleanup_after)

        return ret
    finally:
        if run_cleanup_after:
            # cleanup must be executed even after a failure
            cleanup(bucket_name, conn)

#-------------------------------------------------------------------------------
def simple_dedup_with_tenants(files, conns, bucket_names, config, dry_run=False):
    indices=[0] * len(files)
    ret=upload_objects_multi(files, conns, bucket_names, indices, config)
    expected_results = ret[0]
    dedup_stats = ret[1]
    exec_dedup(dedup_stats, dry_run)
    if dry_run == False:
        log.debug("Verify all objects")
        verify_objects_multi(files, conns, bucket_names, expected_results, config,
                             False)

    return ret


#-------------------------------------------------------------------------------
def dedup_basic_with_tenants_common(files, max_copies_count, config, dry_run):
    bucket_names = []
    conns = []
    try:
        ret=gen_connections_multi(max_copies_count)
        tenants=ret[0]
        bucket_names=ret[1]
        conns=ret[2]
        simple_dedup_with_tenants(files, conns, bucket_names, config, dry_run)
    finally:
        # cleanup must be executed even after a failure
        if bucket_names:
            cleanup_all_buckets(bucket_names, conns)


#-------------------------------------------------------------------------------
def threads_simple_dedup_with_tenants(files, conns, bucket_names, config, dry_run=False):
    indices=[0] * len(files)
    start = time.time_ns()
    check_obj_count=True
    upload_ret=procs_upload_objects(files, conns, bucket_names, indices, config, check_obj_count)
    upload_time_sec = (time.time_ns() - start) / (1000*1000*1000)
    expected_results = upload_ret[0]
    dedup_stats = upload_ret[1]
    s3_objects_total = upload_ret[2]
    exec_ret=exec_dedup(dedup_stats, dry_run)
    exec_time_sec=exec_ret[0]
    verify_time_sec=0
    if dry_run == False:
        log.debug("threads_simple_dedup_with_tenants::Verify all objects")
        start = time.time_ns()
        threads_verify_objects(files, conns, bucket_names,
                               expected_results, config)
        verify_time_sec = (time.time_ns() - start)  / (1000*1000*1000)

    log.info("[%d] obj_count=%d, upload=%d(sec), exec=%d(sec), verify=%d(sec)",
             len(conns), s3_objects_total, upload_time_sec, exec_time_sec, verify_time_sec);
    return upload_ret


#-------------------------------------------------------------------------------
def threads_dedup_basic_with_tenants_common(files, num_conns, config, dry_run):
    bucket_names = []
    conns = []
    try:
        ret=gen_connections_multi(num_conns)
        tenants=ret[0]
        bucket_names=ret[1]
        conns=ret[2]
        threads_simple_dedup_with_tenants(files, conns, bucket_names, config, dry_run)
    finally:
        # cleanup must be executed even after a failure
        if bucket_names:
            cleanup_all_buckets(bucket_names, conns)

#==============================================================================
#                            RGW Versioning Tests:
#==============================================================================
#-------------------------------------------------------------------------------
def delete_all_versions(conn, bucket_name, dry_run=False):
    log.info("delete_all_versions")
    p_conf = {
        'PageSize': 1000  # Request 1000 items per page
        # MaxItems is omitted to allow unlimited total items
    }
    paginator = conn.get_paginator('list_object_versions')
    to_delete = []

    for page in paginator.paginate(Bucket=bucket_name, PaginationConfig=p_conf):
        # Collect versions
        for v in page.get('Versions', []):
            to_delete.append({'Key': v['Key'], 'VersionId': v['VersionId']})

        # Collect delete markers
        for dm in page.get('DeleteMarkers', []):
            to_delete.append({'Key': dm['Key'], 'VersionId': dm['VersionId']})

        # Delete in chunks
        if dry_run:
            log.info("DRY RUN would delete %d objects", len(to_delete))
        else:
            conn.delete_objects(Bucket=bucket_name, Delete={'Objects': to_delete})
            to_delete.clear()


#-------------------------------------------------------------------------------
def list_all_versions(conn, bucket_name, verbose=False):
    p_conf = {
        'PageSize': 1000  # Request 1000 items per page
        # MaxItems is omitted to allow unlimited total items
    }
    paginator = conn.get_paginator("list_object_versions")
    total_s3_versioned_objs=0
    for page in paginator.paginate(Bucket=bucket_name, PaginationConfig=p_conf):
        # normal object versions
        for v in page.get("Versions", []):
            total_s3_versioned_objs += 1
            key = v["Key"]
            vid = v["VersionId"]
            size = v.get("Size", 0)
            is_latest = v.get("IsLatest", False)
            #etag = v.get("ETag")
            if verbose:
                log.info("%s::ver=%s, size=%d, IsLatest=%d",
                         key, vid, size, is_latest)

        # delete markers (no Size)
        for dm in page.get("DeleteMarkers", []):
            key = dm["Key"]
            vid = dm["VersionId"]
            is_latest = dm.get("IsLatest", False)
            if verbose:
                log.info("DeleteMarker::%s::ver=%s, IsLatest=%d",
                         key, vid, is_latest)

    return total_s3_versioned_objs

#-------------------------------------------------------------------------------
def gen_files_in_range_single_copy(files, count, min_size, max_size):
    assert(min_size <= max_size)
    assert(min_size > 0)

    idx=0
    size_range = max_size - min_size
    for i in range(0, count):
        size = min_size + random.randint(0, size_range-1)
        idx += 1
        filename = "OBJ_" + str(idx)
        files.append((filename, size, 1))
        write_file(filename, size)

    assert len(files) == count

#-------------------------------------------------------------------------------
def simple_upload(bucket_name, files, conn, config, op_log, first_time):
    for f in files:
        src_filename=f[0]
        size=f[1]
        if first_time:
            key = src_filename
        else:
            idx=random.randint(0, len(files)-1)
            key=files[idx][0]

        log.debug("upload_file %s -> %s/%s (%d)", src_filename, bucket_name, key, size)
        conn.upload_file(OUT_DIR + src_filename, bucket_name, key, Config=config)
        resp = conn.head_object(Bucket=bucket_name, Key=key)
        version_id = resp.get("VersionId")
        op_log.append((src_filename, size, key, version_id))

#-------------------------------------------------------------------------------
def ver_calc_rados_obj_count(config, files, op_log):
    size_dict  = {}
    num_copies_dict = {}
    unique_s3_objs = set()

    for f in files:
        src_filename=f[0]
        size=f[1]
        size_dict[src_filename] = size
        num_copies_dict[src_filename] = 0

    for o in op_log:
        src_filename=o[0]
        key=o[2]
        num_copies_dict[src_filename] += 1
        unique_s3_objs.add(key)

    rados_obj_total  = 0
    duplicated_tail_objs = 0
    split_head_objs = 0
    for key, value in size_dict.items():
        size = value
        num_copies = num_copies_dict[key]
        assert num_copies > 0
        rados_obj_count  = calc_rados_obj_count(num_copies, size, config)
        rados_obj_total += (rados_obj_count * num_copies)
        split_head_objs += calc_split_objs_count(size, num_copies, config)
        duplicated_tail_objs += ((num_copies-1) * (rados_obj_count-1))

    # versioned buckets hold an extra rados-obj per versioned S3-Obj
    unique_s3_objs_count = len(unique_s3_objs)
    rados_obj_total += unique_s3_objs_count
    rados_obj_count_post_dedup=(split_head_objs+rados_obj_total-duplicated_tail_objs)
    log.debug("calc::rados_obj_total=%d, rados_obj_count_post_dedup=%d",
              rados_obj_total, rados_obj_count_post_dedup)
    return(rados_obj_total, rados_obj_count_post_dedup, unique_s3_objs_count)

#-------------------------------------------------------------------------------
def verify_objects_with_version(bucket_name, op_log, conn, config):
    tmpfile = OUT_DIR + "temp"
    pend_delete_set = set()
    for o in op_log:
        src_filename=o[0]
        size=o[1]
        key=o[2]
        version_id=o[3]
        log.debug("verify: %s/%s:: ver=%s", bucket_name, src_filename, version_id)

        # call garbage collect for tail objects before reading the same src_filename
        # this will help detect bad deletions
        if src_filename in pend_delete_set:
            result = admin(['gc', 'process', '--include-all'])
            assert result[1] == 0

        # only objects larger than RADOS_OBJ_SIZE got tail-objects
        if size > RADOS_OBJ_SIZE:
            pend_delete_set.add(src_filename)

        conn.download_file(Bucket=bucket_name, Key=key, Filename=tmpfile,
                           Config=config, ExtraArgs={'VersionId': version_id})

        equal = filecmp.cmp(tmpfile, OUT_DIR + src_filename, shallow=False)
        assert equal ,"Files %s and %s differ!!" % (key, tmpfile)
        os.remove(tmpfile)
        conn.delete_object(Bucket=bucket_name, Key=key, VersionId=version_id)


#-------------------------------------------------------------------------------
def print_bucket_versioning(conn, bucket_name):
    resp = conn.get_bucket_versioning(Bucket=bucket_name)
    status = resp.get('Status')
    mfadelete = resp.get('MFADelete')

    if status is None:
        log.info("%s: versioning not configured", bucket_name)
    else:
        log.info("%s: Status=%s, MFADelete=%s", bucket_name, status, mfadelete)

@pytest.mark.basic_test
@pytest.mark.parametrize('newer_versions', [0, 999])
def test_dedup_null_version_resume(tmp_path, newer_versions):
    """An estimate must count each version once across a null-version boundary."""
    conn = get_single_connection()
    bucket_name = gen_bucket_name()
    conn.create_bucket(Bucket=bucket_name)
    versions = []
    started = False
    try:
        for status, count in [('Enabled', 1), ('Suspended', 1),
                              ('Enabled', newer_versions)]:
            conn.put_bucket_versioning(
                Bucket=bucket_name, VersioningConfiguration={'Status': status})
            for _ in range(count):
                response = conn.put_object(
                    Bucket=bucket_name, Key='key', Body=b'data')
                version = ('null' if status == 'Suspended'
                           else response['VersionId'])
                versions.append({'Key': 'key', 'VersionId': version})
        result = admin(['bucket', 'reshard', '--bucket', bucket_name,
                        '--num-shards', '1', '--yes-i-really-mean-it'])
        assert result[1] == 0, result

        # With 999 newer versions, a full CLS page ends on the null version.
        allowlist = tmp_path / 'buckets'
        allowlist.write_text(bucket_name + '\n')
        result = dedup_admin_cli('estimate', '--allow-bucket-list', str(allowlist))
        assert result[1] == 0, result
        started = True
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            result = dedup_admin_cli('stats')
            assert result[1] == 0, result
            stats = json.loads(result[0])
            worker_stats = stats['worker_stats']['main']
            # The empty startup epoch reports completed before workers exist.
            if stats['completed'] and 'Num Work-Shards' in worker_stats:
                count = worker_stats['Ingress Objs count']
                assert count == len(versions), (
                    f'estimate counted {count} versions, expected {len(versions)}')
                break
            time.sleep(3)
        else:
            pytest.fail('dedup estimate did not complete within 60 seconds')
    finally:
        if started:
            result = dedup_admin_cli('abort')
            assert result[1] == 0, result
        for offset in range(0, len(versions), 1000):
            response = conn.delete_objects(
                Bucket=bucket_name,
                Delete={'Objects': versions[offset:offset + 1000]})
            check_delete_objects_response(response)
        conn.delete_bucket(Bucket=bucket_name)


#-------------------------------------------------------------------------------
# generate @num_files objects with @ver_count versions each of @obj_size
# verify that we got the correct number of rados-objects
# then dedup and verify that duplicate tail objects been removed
# read-verify *all* objects in all versions deleting one version after another
# while making sure the remaining versions are still good
# finally make sure no rados-object was left behind after the last ver was removed
@pytest.mark.basic_test
def test_dedup_with_versions():
    disable_default_compression_via_period()
    prepare_test()
    bucket_name = "bucketwithversions"
    files=[]
    op_log=[]
    num_files=43
    min_size=1*KB
    max_size=MULTIPART_SIZE*2
    success=False
    conn = None
    try:
        conn=get_single_connection()
        conn.create_bucket(Bucket=bucket_name)
        gen_files_in_range_single_copy(files, num_files, min_size, max_size)
        # enable versioning
        conn.put_bucket_versioning(Bucket=bucket_name,
                                   VersioningConfiguration={"Status": "Enabled"})
        print_bucket_versioning(conn, bucket_name)
        ver_count=7
        first_time=True
        for i in range(0, ver_count):
            simple_upload(bucket_name, files, conn, default_config, op_log, first_time)
            first_time=False

        ret=ver_calc_rados_obj_count(default_config, files, op_log)
        rados_objects_total=ret[0]
        rados_objects_post_dedup=ret[1]
        unique_s3_objs_count=ret[2]
        assert unique_s3_objs_count == num_files
        log.info("rados_objects_total=%d, rados_objects_post_dedup=%d",
                 rados_objects_total, rados_objects_post_dedup)
        log.info("unique_s3_objs_count=%d, total_s3_versioned_objs=%d",
                 unique_s3_objs_count, len(op_log))
        total_s3_versioned_objs=list_all_versions(conn, bucket_name)
        assert total_s3_versioned_objs == (num_files * ver_count)
        assert total_s3_versioned_objs == len(op_log)
        assert rados_objects_total == count_object_parts_in_all_buckets()
        exec_dedup_internal(Dedup_Stats(), dry_run=False, max_dedup_time=500)
        assert rados_objects_post_dedup == count_object_parts_in_all_buckets()
        verify_objects_with_version(bucket_name, op_log, conn, default_config)
        success=True
    finally:
        # cleanup must be executed even after a failure
        if conn:
            if success == False:
                # otherwise, objects been removed by verify_objects_with_version()
                delete_all_versions(conn, bucket_name, dry_run=False)

            conn.put_bucket_versioning(Bucket=bucket_name,
                                       VersioningConfiguration={"Status": "Suspended"})
            print_bucket_versioning(conn, bucket_name)
            cleanup(bucket_name, conn)

#==============================================================================
#                            ETag Corruption Tests:
#==============================================================================
CORRUPTIONS = ("no corruption", "change_etag", "illegal_hex_value",
               "change_num_parts", "illegal_separator",
               "illegal_dec_val_num_parts", "illegal_num_parts_overflow")


#------------------------------------------------------------------------------
def change_object_etag(rados_name, new_etag):
    poolname = get_config_data_pool()
    result = rados(['-p ', poolname, 'setxattr', rados_name, ETAG_ATTR, new_etag])
    assert result[1] == 0

#------------------------------------------------------------------------------
def gen_new_etag(etag, corruption, expected_dedup_stats):
    expected_dedup_stats.skip_changed_object = 0
    expected_dedup_stats.corrupted_etag = 0

    if corruption == "change_etag":
        # replace one character in the ETAG (will report changed ETAG)
        expected_dedup_stats.skip_changed_object = 1
        ch="a"
        if etag[0] == ch:
            ch="b"

        return etag.replace(etag[0], ch, 1)

    elif corruption == "illegal_hex_value":
        # set an illegal hex value (will report corrupted ETAG)
        expected_dedup_stats.corrupted_etag = 1
        ch="Z"
        return etag.replace(etag[0], ch, 1)

    elif corruption == "change_num_parts":
        # change num_parts (will report changed ETAG)
        expected_dedup_stats.skip_changed_object = 1
        return etag + "1"

    elif corruption == "illegal_separator":
        # change the num_parts separtor (will report corrupted ETAG)
        expected_dedup_stats.corrupted_etag = 1
        idx=len(etag) - 2
        ch="a"
        return etag.replace(etag[idx], ch, 1)

    elif corruption == "illegal_dec_val_num_parts":
        # set an illegal decimal val in num_parts (will report corrupted ETAG)
        expected_dedup_stats.corrupted_etag = 1
        return etag + "a"

    elif corruption == "illegal_num_parts_overflow":
        # expand num_part beyond the legal 10,000 (will report corrupted ETAG)
        expected_dedup_stats.corrupted_etag = 1
        return etag + "1111"

#------------------------------------------------------------------------------
def corrupt_etag(key, corruption, expected_dedup_stats):
    log.debug("key=%s, corruption=%s", key, corruption);
    poolname = get_config_data_pool()
    result = rados(['ls', '-p ', poolname])
    assert result[1] == 0

    rados_name = None
    names=result[0].split()
    for name in names:
        log.debug("name=%s", name)
        if name.endswith(key):
            log.debug("key=%s is a suffix of name=%s", key, name);
            rados_name = name
            break;

    # rados_name should hold the head-object for @key
    assert rados_name, ("key <%s> was not found in rados" % (key))

    result = rados(['-p ', poolname, 'getxattr', rados_name, ETAG_ATTR])
    assert result[1] == 0
    old_etag = result[0]

    new_etag=gen_new_etag(old_etag, corruption, expected_dedup_stats)

    log.debug("Corruption:: %s\nold_etag=%s\nnew_etag=%s",
              corruption, old_etag, new_etag)
    change_object_etag(rados_name, new_etag)
    return (rados_name, old_etag)

#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_etag_corruption():
    disable_default_compression_via_period()
    bucket_name = gen_bucket_name()
    log.info("test_dedup_etag_corruption: connect to AWS ...")
    conn=get_single_connection()

    prepare_test()
    try:
        files=[]
        num_files = 1
        # generate a single object of MULTIPART_SIZE with 2 identical copies
        gen_files_fixed_copies(files, num_files, MULTIPART_SIZE, 2)

        bucket = conn.create_bucket(Bucket=bucket_name)
        indices = [0] * len(files)
        check_obj_count=True
        ret = upload_objects(bucket_name, files, indices, conn, default_config, check_obj_count)
        expected_results = ret[0]
        expected_dedup_stats = ret[1]
        s3_objects_total = ret[2]
        f=files[0]
        filename=f[0]
        key=gen_object_name(filename, 0)

        for corruption in CORRUPTIONS:
            if corruption != "no corruption":
                corrupted=corrupt_etag(key, corruption, expected_dedup_stats)
                # no dedup will happen because of the inserted corruption
                expected_dedup_stats.deduped_obj=0
                expected_dedup_stats.deduped_obj_bytes=0
                expected_dedup_stats.set_shared_manifest_src=0

            dry_run=False
            ret=exec_dedup(expected_dedup_stats, dry_run)
            #dedup_stats=ret[1]
            dedup_ratio_estimate=ret[2]
            dedup_ratio_actual=ret[3]

            if corruption == "no corruption":
                expected_dedup_stats.valid_hash=1
                expected_dedup_stats.invalid_hash=0
                expected_dedup_stats.set_hash=0

            s3_bytes_before=expected_dedup_stats.size_before_dedup
            expected_ratio_actual=Dedup_Ratio()
            expected_ratio_actual.s3_bytes_before=s3_bytes_before
            expected_ratio_actual.s3_bytes_after=s3_bytes_before
            expected_ratio_actual.ratio=0
            if corruption != "no corruption":
                assert expected_ratio_actual == dedup_ratio_actual
                change_object_etag(corrupted[0], corrupted[1])

    finally:
        # cleanup must be executed even after a failure
        cleanup(bucket_name, conn)

#-------------------------------------------------------------------------------
def write_bin_file(files, bin_arr, filename):
    full_filename = OUT_DIR + filename
    fout = open(full_filename, "wb")
    fout.write(bin_arr)
    fout.close()
    files.append((filename, len(bin_arr), 1))

#-------------------------------------------------------------------------------
# MD5 collision base blocks (128 bytes each, identical MD5, different data).
# Appending identical padding preserves the collision (MD5 length-extension).
MD5_COLLISION_S1 = bytes.fromhex(
    "d131dd02c5e6eec4693d9a0698aff95c"
    "2fcab58712467eab4004583eb8fb7f89"
    "55ad340609f4b30283e488832571415a"
    "085125e8f7cdc99fd91dbdf280373c5b"
    "d8823e3156348f5bae6dacd436c919c6"
    "dd53e2b487da03fd02396306d248cda0"
    "e99f33420f577ee8ce54b67080a80d1e"
    "c69821bcb6a8839396f9652b6ff72a70")

MD5_COLLISION_S2 = bytes.fromhex(
    "d131dd02c5e6eec4693d9a0698aff95c"
    "2fcab50712467eab4004583eb8fb7f89"
    "55ad340609f4b30283e4888325f1415a"
    "085125e8f7cdc99fd91dbd7280373c5b"
    "d8823e3156348f5bae6dacd436c919c6"
    "dd53e23487da03fd02396306d248cda0"
    "e99f33420f577ee8ce54b67080280d1e"
    "c69821bcb6a8839396f965ab6ff72a70")

MIXED_CHUNK = 256 * KB
COMPRESSIBLE_PATTERN = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ012345"
COMPRESS_NEVER     = 0
COMPRESS_ALWAYS    = 1
COMPRESS_ALTERNATE = 2

#-------------------------------------------------------------------------------
def _write_mixed_compressibility_chunk(fa, fb, chunk_len, compressible):
    """Write one chunk (identical) to both files.  Returns estimated compressed size."""
    if compressible:
        blocks = (chunk_len + len(COMPRESSIBLE_PATTERN) - 1) // len(COMPRESSIBLE_PATTERN)
        chunk = (COMPRESSIBLE_PATTERN * blocks)[:chunk_len]
        est = chunk_len // 20
    else:
        chunk = os.urandom(chunk_len)
        est = chunk_len
    fa.write(chunk)
    fb.write(chunk)
    return est


#-------------------------------------------------------------------------------
def write_collision_pair_mixed_to_disk(files, target_size, compressibility):
    """Write an MD5 collision pair to disk with configurable compressibility.

    compressibility controls the padding content:
      COMPRESS_NEVER     -- all random (incompressible) padding
      COMPRESS_ALWAYS    -- all compressible (repeating pattern) padding
      COMPRESS_ALTERNATE -- alternating compressible/random 256KB chunks

    Both files share identical padding (preserving the MD5 collision).
    Peak memory usage is ~256KB.
    """
    prefix_len = len(MD5_COLLISION_S1)
    pad_len = target_size - prefix_len
    name_a = "col_a"
    name_b = "col_b"

    compressed_est = 0
    with open(OUT_DIR + name_a, 'wb') as fa, open(OUT_DIR + name_b, 'wb') as fb:
        fa.write(MD5_COLLISION_S1)
        fb.write(MD5_COLLISION_S2)

        written = 0
        compressible = True
        while written < pad_len:
            chunk_len = min(MIXED_CHUNK, pad_len - written)
            if compressibility == COMPRESS_NEVER:
                chunk_compressible = False
            elif compressibility == COMPRESS_ALWAYS:
                chunk_compressible = True
            else:
                chunk_compressible = compressible
                compressible = not compressible

            compressed_est += _write_mixed_compressibility_chunk(fa, fb, chunk_len,
                                                                 chunk_compressible)
            written += chunk_len

    files.append((name_a, target_size, 1))
    files.append((name_b, target_size, 1))

    if compressibility != COMPRESS_NEVER:
        log.info("write_collision_pair_mixed_to_disk: target_size=%d (%.2f MiB), "
                 "estimated_compressed~=%d (%.2f MiB, ~%.0f%%)",
                 target_size, target_size / MB,
                 compressed_est, compressed_est / MB,
                 100.0 * compressed_est / target_size)

#-------------------------------------------------------------------------------
def get_actual_compressed_sizes(target_size, num_copies, verbose=False):
    """Get actual on-disk sizes via rados stat (useful for compressed objects)."""
    poolname = get_config_data_pool()
    result = rados(['ls', '-p ', poolname])
    assert result[1] == 0
    rados_names = result[0].split()
    total_compressed = 0
    for rname in rados_names:
        stat_result = rados(['-p ', poolname, 'stat', rname])
        if stat_result[1] == 0:
            byte_size = int(stat_result[0].split()[-1])
            total_compressed += byte_size

    if verbose:
        log.info("get_actual_compressed_sizes: rados_obj_count=%d, size=%d: "
                 "uncompressed_total=%d, compressed_on_disk_total=%d (%.0f%%)",
                 len(rados_names),
                 target_size, num_copies * target_size, total_compressed,
                 100.0 * total_compressed / (num_copies * target_size))

    return (len(rados_names), total_compressed)

#-------------------------------------------------------------------------------
def adjust_stats_for_collision(dedup_stats, compressed, num_copies, obj_size):
    # Test PUT @num_copies objects with different data, but all share the same ETAG
    # This is because of and MD5 collision and it will confuse dedup
    # Its early stats will behave as if all the objects are identical, but after
    # calculating a strong-head the mismatch will be discovered
    size_combined = num_copies * obj_size

    # dedup will be confused to think objects are identical (so no singletons)
    dedup_stats.skip_singleton       = 0
    dedup_stats.skip_singleton_bytes = 0

    # dedup will be confused to think objects are identical (so one is a SRC)
    dedup_stats.skip_src_record      = 1
    dedup_stats.invalid_hash         = num_copies
    dedup_stats.set_hash             = num_copies
    dedup_stats.singleton_obj        = 0
    dedup_stats.unique_obj           = 1
    dedup_stats.duplicate_obj        = num_copies - dedup_stats.unique_obj
    dedup_stats.size_before_dedup    = size_combined
    dedup_stats.dedup_bytes_estimate = obj_size
    dedup_stats.hash_mismatch        = 1
    if compressed:
        dedup_stats.compressed_objs  = num_copies
        dedup_stats.compressed_bytes = size_combined


#-------------------------------------------------------------------------------
def _md5_collision_test(compressibility, compressed):
    """Shared logic for large MD5 collision tests.

    Args:
        compressibility: COMPRESS_NEVER, COMPRESS_ALWAYS, or COMPRESS_ALTERNATE.
        compressed: if True, create compressed buckets and verify compression
            stats; if False, use regular buckets.
    """

    sizes = [64*KB, 2*MB, 11*MB, 61*MB, 256*MB]
    num_copies = 2
    config = default_config
    conn = None
    bucket_name = gen_bucket_name()
    try:
        prepare_test()

        if compressed:
            enable_default_compression_via_period()
        else:
            disable_default_compression_via_period()

        conn = get_single_connection()
        conn.create_bucket(Bucket=bucket_name)

        for obj_size in sizes:
            files = []
            log.debug("write_collision_pair_mixed_to_disk size=%d", obj_size)
            write_collision_pair_mixed_to_disk(files, obj_size, compressibility)

            indices = [0] * len(files)
            check_obj_count = not compressed
            ret = upload_objects(bucket_name, files, indices, conn, config,
                                 check_obj_count)
            dedup_stats = ret[1]
            adjust_stats_for_collision(dedup_stats, compressed, num_copies, obj_size)
            if compressed:
                on_disk=get_actual_compressed_sizes(obj_size, num_copies, verbose=True)
                # compressed objects logical size is different from on-disk size
                ret=exec_dedup_internal(dedup_stats, dry_run=False, max_dedup_time=120)
            else:
                # dedup will fail, so we should stay with size_before_dedup
                ret = exec_dedup(dedup_stats, dry_run=False, verify_stats=True,
                                 post_dedup_size=dedup_stats.size_before_dedup)

            actual_stats = ret[1]
            if actual_stats != dedup_stats:
                print_dedup_stats_diff(actual_stats, dedup_stats)
                assert actual_stats == dedup_stats

            if compressed:
                on_disk2=get_actual_compressed_sizes(obj_size, num_copies, verbose=True)
                assert on_disk == on_disk2, "on disk objects changed!"

            verify_objects(bucket_name, files, conn, 0, default_config, False)
            for f in files:
                key = gen_object_name(f[0], 0)
                conn.delete_object(Bucket=bucket_name, Key=key)

            verify_pool_is_empty(conn, True)
            log.debug("size=%d: both objects verified intact", obj_size)

    finally:
        if conn:
            cleanup(bucket_name, conn)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_md5_collisions_small():
    disable_default_compression_via_period()
    s1_hash=hashlib.md5(MD5_COLLISION_S1).hexdigest()
    s2_hash=hashlib.md5(MD5_COLLISION_S2).hexdigest()

    # data is different
    assert MD5_COLLISION_S1 != MD5_COLLISION_S2
    # but MD5 is identical
    assert s1_hash == s2_hash

    prepare_test()
    files=[]
    try:
        write_bin_file(files, MD5_COLLISION_S1, "s1")
        write_bin_file(files, MD5_COLLISION_S2, "s2")

        bucket_name = gen_bucket_name()
        log.debug("test_md5_collisions: connect to AWS ...")
        config2=TransferConfig(multipart_threshold=64, multipart_chunksize=1*MB)
        conn=get_single_connection()
        bucket = conn.create_bucket(Bucket=bucket_name)
        indices = [0] * len(files)
        check_obj_count=True
        upload_objects(bucket_name, files, indices, conn, config2, check_obj_count)

        dedup_stats = Dedup_Stats()
        # we wrote 2 different small objects (BLOCK_SIZE) with the same md5
        dedup_stats.total_processed_objects=2
        #dedup_stats.loaded_objects=dedup_stats.total_processed_objects
        # the objects will seem like a duplications with 1 unique and 1 duplicate
        dedup_stats.unique_obj=1
        dedup_stats.duplicate_obj=1
        dedup_stats.skip_src_record=1
        # the objects are 128 Bytes long so will take the min of BLOCK_SIZE each
        dedup_stats.size_before_dedup=2*BLOCK_SIZE
        # the md5 collision confuses the estimate
        dedup_stats.dedup_bytes_estimate=BLOCK_SIZE
        # HASH check will expose the problem
        dedup_stats.invalid_hash=dedup_stats.total_processed_objects
        dedup_stats.set_hash=dedup_stats.total_processed_objects
        dedup_stats.hash_mismatch=1
        s3_bytes_before=dedup_stats.size_before_dedup
        expected_ratio=Dedup_Ratio()
        expected_ratio.s3_bytes_before=s3_bytes_before
        expected_ratio.s3_bytes_after=s3_bytes_before
        expected_ratio.ratio=0

        dry_run=False
        log.debug("test_md5_collisions: first call to exec_dedup")
        ret=exec_dedup(dedup_stats, dry_run, True, 2*BLOCK_SIZE)
        dedup_ratio_actual=ret[3]
        assert expected_ratio == dedup_ratio_actual

        dedup_stats.valid_hash=dedup_stats.total_processed_objects
        dedup_stats.invalid_hash=0
        dedup_stats.set_hash=0

        log.debug("test_md5_collisions: second call to exec_dedup")
        ret=exec_dedup(dedup_stats, dry_run, True, 2*BLOCK_SIZE)
        dedup_ratio_actual=ret[3]

        assert expected_ratio == dedup_ratio_actual

    finally:
        # cleanup must be executed even after a failure
        cleanup(bucket_name, conn)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_md5_collision_large():
    """BLAKE3 rejects MD5 collisions on large uncompressed objects (random padding)."""
    disable_default_compression_via_period()
    _md5_collision_test(compressibility=COMPRESS_NEVER, compressed=False)


#-------------------------------------------------------------------------------
def loop_dedup_split_head_with_tenants():
    prepare_test()
    config=default_config
    success=False
    max_copies_count=4
    files=[]
    num_files=11 # [16KB-32MB]
    base_size = 16*KB
    log.debug("generate files: base size=%d KiB, max_size=%d KiB",
              base_size/KB, (pow(2, num_files) * base_size)/KB)
    try:
        gen_files(files, base_size, num_files, max_copies_count)
        indices=[0] * len(files)
        ret=gen_connections_multi(max_copies_count)
        #tenants=ret[0]
        bucket_names=ret[1]
        conns=ret[2]

        ret=upload_objects_multi(files, conns, bucket_names, indices, config, True)
        expected_results = ret[0]
        dedup_stats = ret[1]

        dry_run=False
        exec_dedup(dedup_stats, dry_run, True)
        log.debug("Verify all objects")
        verify_objects_multi(files, conns, bucket_names, expected_results, config,
                             True)
        success=True
    finally:
        cleanup_all_buckets(bucket_names, conns)
        if not success:
            print_files(files, config)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_split_head_with_tenants():
    disable_default_compression_via_period()
    for idx in range(0, 9):
        log.debug("test_dedup_split_head_with_tenants: loop #%d", idx);
        loop_dedup_split_head_with_tenants()


#-------------------------------------------------------------------------------
def loop_dedup_split_head():
    prepare_test()
    bucket_name = "splitheadbucket"
    config=default_config
    files=[]
    max_copies_count=4
    num_files=11 # [16KB-32MB]
    base_size = 16*KB
    log.debug("generate files: base size=%d KiB, max_size=%d KiB",
              base_size/KB, (pow(2, num_files) * base_size)/KB)
    try:
        gen_files(files, base_size, num_files, max_copies_count)
        indices=[0] * len(files)

        conn=get_single_connection()
        conn.create_bucket(Bucket=bucket_name)
        check_obj_count=True
        ret=upload_objects(bucket_name, files, indices, conn, config, check_obj_count)
        expected_results = ret[0]
        dedup_stats = ret[1]
        dry_run=False
        exec_dedup(dedup_stats, dry_run, True)
        verify_objects(bucket_name, files, conn, expected_results, config, True)
    finally:
        cleanup(bucket_name, conn)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_split_head_simple():
    disable_default_compression_via_period()
    for idx in range(0, 9):
        log.debug("test_dedup_split_head: loop #%d", idx);
        loop_dedup_split_head()

#-------------------------------------------------------------------------------
def dedup_copy_internal(multi_buckets):
    disable_default_compression_via_period()
    prepare_test()
    bucket_names=[]
    config=default_config
    max_copies_count=4
    files=[]
    num_files=6 # [5MB-512MB]
    base_size=5*MB
    log.debug("generate files: base size=%d KiB, max_size=%d KiB",
              base_size/KB, (pow(2, num_files) * base_size)/KB)
    conn=get_single_connection()
    try:
        gen_files(files, base_size, num_files, max_copies_count)
        indices=[0] * len(files)
        if multi_buckets:
            bucket_names=create_buckets(conn, max_copies_count)
        else:
            bucket_name = "bucket1"
            conn.create_bucket(Bucket=bucket_name)
            bucket_names=[bucket_name] * max_copies_count

        ret=upload_objects_with_copy(files, conn, bucket_names, indices, config)
        expected_results = ret[0]
        dedup_stats = ret[1]
        dry_run=False
        max_dedup_time = 5*60
        exec_dedup_internal(dedup_stats, dry_run, max_dedup_time)

        assert expected_results == count_object_parts_in_all_buckets(True, dedup_stats.size_before_dedup)
        expected_results=0  # skip object_parts verification
        conns=[conn] * len(bucket_names)
        verify_objects_multi(files, conns, bucket_names, expected_results, config, True)
    finally:
        # cleanup must be executed even after a failure
        if multi_buckets:
            conns=[conn]*len(bucket_names)
            cleanup_all_buckets(bucket_names, conns)
        else:
            cleanup(bucket_names[0], conn)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_copy():
    dedup_copy_internal(False)

#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_copy_multi_buckets():
    dedup_copy_internal(True)

#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_copy_after_dedup():
    disable_default_compression_via_period()
    prepare_test()
    log.debug("test_copy_after_dedup: connect to AWS ...")
    config=default_config
    max_copies_count=3
    num_files=8
    files=[]
    min_size=8*MB

    # create files in range [1MB, 4MB] to force split-head
    # This will verify server-side-copy with split-head generated tails
    gen_files_in_range(files, num_files, 1*MB, 4*MB)

    # create files in range [8MB, 32MB] aligned on RADOS_OBJ_SIZE
    gen_files_in_range(files, num_files, 8*MB, 32*MB)

    bucket_cp=gen_bucket_name()
    bucket_names=[]
    conns=[]
    conn=None
    try:
        conn = get_single_connection()
        conn.create_bucket(Bucket=bucket_cp)
        bucket_names=create_buckets(conn, max_copies_count)
        # need a vector holding multiple copies of conns to support
        #      upload_objects_multi()/verify_objects_multi()
        conns=[conn] * max_copies_count
        indices=[0] * len(files)
        ret=upload_objects_multi(files, conns, bucket_names, indices, config)
        expected_results = ret[0]
        dedup_stats = ret[1]
        dry_run=False
        exec_dedup(dedup_stats, dry_run)
        verify_objects_multi(files, conns, bucket_names, expected_results, config,
                             False)

        cp_head_count=0
        for f in files:
            filename=f[0]
            obj_size=f[1]
            num_copies=f[2]
            for i in range(0, num_copies):
                key = gen_object_name(filename, i)
                key_cp = key + "_cp"
                bucket_name = bucket_names[i]
                base_obj = {'Bucket': bucket_name, 'Key': key}
                log.debug("copy_object({%s, %s} -> %s/%s", bucket_name, key, bucket_cp, key_cp);
                conn.copy_object(CopySource=base_obj, Bucket=bucket_cp, Key=key_cp)
                cp_head_count += 1

        # Make sure that server-side-copy behaved as expected copying only the head
        # object and linking to the existing tail-objects
        assert (expected_results + cp_head_count) == count_object_parts_in_all_buckets(False, 0)
        # delete the original objects and verify server-side-copy objects are valid
        for bucket_name in bucket_names:
            delete_bucket_with_all_objects(bucket_name, conn)

        result = admin(['gc', 'process', '--include-all'])
        assert result[1] == 0
        bucket_names.clear()
        conns.clear()

        # At this point the original obejcts are all removed
        # Objects created by server-side-copy should keep the tail in place
        # because of the refcount
        verify_objects_copy(bucket_cp, files, conn, expected_results, config)

    finally:
        # cleanup must be executed even after a failure
        if conn:
            delete_bucket_with_all_objects(bucket_cp, conn)
            if len(bucket_names) > 0:
                cleanup_all_buckets(bucket_names, conns)

            result = admin(['gc', 'process', '--include-all'])
            assert result[1] == 0
        else:
            cleanup_local()

#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_small():
    disable_default_compression_via_period()
    bucket_name = gen_bucket_name()
    log.debug("test_dedup_small: connect to AWS ...")
    conn=get_single_connection()
    small_single_part_objs_dedup(conn, bucket_name, False)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_small_with_tenants():
    if skip_small_objs_tests():
        return

    disable_default_compression_via_period()
    prepare_test()
    max_copies_count=3
    files=[]
    num_files=5 # [64B-2048B]
    base_size = 64
    log.debug("generate files: base size=%d Bytes, max_size=%d Bytes",
              base_size, (pow(2, num_files) * base_size))

    try:
        gen_files(files, base_size, num_files, max_copies_count)
        indices=[0] * len(files)
        ret=gen_connections_multi(max_copies_count)
        tenants=ret[0]
        bucket_names=ret[1]
        conns=ret[2]

        ret=upload_objects_multi(files, conns, bucket_names, indices, default_config)
        expected_results = ret[0]
        dedup_stats = ret[1]
        s3_objects_total = ret[2]

        # expected stats for small objects - all zeros except for skip_too_small
        small_objs_dedup_stats = Dedup_Stats()
        small_objs_dedup_stats.size_before_dedup=dedup_stats.size_before_dedup
        small_objs_dedup_stats.skip_too_small_bytes=dedup_stats.size_before_dedup
        small_objs_dedup_stats.skip_too_small=s3_objects_total

        dry_run=False
        exec_dedup(dedup_stats, dry_run)
        log.debug("Verify all objects")
        verify_objects_multi(files, conns, bucket_names, expected_results,
                             default_config, True)
    finally:
        # cleanup must be executed even after a failure
        cleanup_all_buckets(bucket_names, conns)


#------------------------------------------------------------------------------
# Trivial incremental dedup:
# 1) Run the @simple_dedup test above without cleanup post dedup
# 2) Run a second dedup *without making any change*
# 3) The stats-counters should show the same dedup ratio, but no change
#    should be made to the system
@pytest.mark.basic_test
def test_dedup_inc_0_with_tenants():
    disable_default_compression_via_period()
    prepare_test()
    log.debug("test_dedup_inc_0: connect to AWS ...")
    max_copies_count=3
    config=default_config
    ret=gen_connections_multi(max_copies_count)
    tenants=ret[0]
    bucket_names=ret[1]
    conns=ret[2]
    try:
        files=[]
        num_files=11
        gen_files_in_range(files, num_files, 1*MB, 64*MB)
        # upload objects, dedup, verify, but don't cleanup
        ret=simple_dedup_with_tenants(files, conns, bucket_names, config)
        expected_results = ret[0]
        dedup_stats = ret[1]
        s3_objects_total = ret[2]

        dedup_stats2 = dedup_stats
        dedup_stats2.skip_shared_manifest=dedup_stats.deduped_obj
        dedup_stats2.skip_src_record=dedup_stats.set_shared_manifest_src
        dedup_stats2.set_shared_manifest_src=0
        dedup_stats2.deduped_obj=0
        dedup_stats2.deduped_obj_bytes=0
        dedup_stats2.valid_hash=dedup_stats.unique_obj
        dedup_stats2.invalid_hash=0
        dedup_stats2.set_hash=0

        log.debug("test_dedup_inc_0_with_tenants: incremental dedup:")
        # run dedup again and make sure nothing has changed
        dry_run=False
        exec_dedup(dedup_stats2, dry_run)
        verify_objects_multi(files, conns, bucket_names, expected_results,
                             config, True)
    finally:
        # cleanup must be executed even after a failure
        cleanup_all_buckets(bucket_names, conns)


#------------------------------------------------------------------------------
# Trivial incremental dedup:
# 1) Run the @simple_dedup test above without cleanup post dedup
# 2) Run a second dedup *without making any change*
# 3) The stats-counters should show the same dedup ratio, but no change
#    should be made to the system
@pytest.mark.basic_test
def test_dedup_inc_0():
    disable_default_compression_via_period()
    config=default_config
    prepare_test()
    bucket_name = gen_bucket_name()
    log.debug("test_dedup_inc_0: connect to AWS ...")
    conn=get_single_connection()
    try:
        files=[]
        num_files = 11
        gen_files_in_range(files, num_files, 1*MB, 64*MB)
        # upload objects, dedup, verify, but don't cleanup
        run_cleanup_after=False
        dry_run=False
        ret = simple_dedup(conn, files, bucket_name, run_cleanup_after, config, dry_run)
        expected_results = ret[0]
        dedup_stats = ret[1]
        s3_objects_total = ret[2]

        dedup_stats2 = dedup_stats
        dedup_stats2.skip_shared_manifest=dedup_stats.deduped_obj
        dedup_stats2.skip_src_record=dedup_stats.set_shared_manifest_src
        dedup_stats2.set_shared_manifest_src=0
        dedup_stats2.deduped_obj=0
        dedup_stats2.deduped_obj_bytes=0
        dedup_stats2.valid_hash=dedup_stats.unique_obj
        dedup_stats2.invalid_hash=0
        dedup_stats2.set_hash=0

        log.debug("test_dedup_inc_0: incremental dedup:")
        # run dedup again and make sure nothing has changed
        dry_run=False
        exec_dedup(dedup_stats2, dry_run)
        verify_objects(bucket_name, files, conn, expected_results, config, True)
    finally:
        # cleanup must be executed even after a failure
        cleanup(bucket_name, conn)


#-------------------------------------------------------------------------------
# Basic incremental dedup:
# 1) Run the @simple_dedup test above without cleanup post dedup
# 2) Add more copies of the *original objects*
# 3) Run another dedup
@pytest.mark.basic_test
def test_dedup_inc_1_with_tenants():
    disable_default_compression_via_period()
    prepare_test()
    log.debug("test_dedup_inc_1_with_tenants: connect to AWS ...")
    max_copies_count=6
    config=default_config
    ret=gen_connections_multi(max_copies_count)
    tenants=ret[0]
    bucket_names=ret[1]
    conns=ret[2]
    try:
        files=[]
        num_files=17
        # gen_files_in_range creates 2-3 copies
        gen_files_in_range(files, num_files, 1*MB, 64*MB)
        # upload objects, dedup, verify, but don't cleanup
        ret=simple_dedup_with_tenants(files, conns, bucket_names, config)
        expected_results_base=ret[0]
        stats_base=ret[1]

        # upload more copies of the same objects
        indices=[]
        files_combined=[]
        for f in files:
            filename=f[0]
            obj_size=f[1]
            num_copies_base=f[2]
            # indices holds the start index of the new copies
            indices.append(num_copies_base)
            num_copies_to_add=random.randint(0, 2)
            num_copies_combined=num_copies_to_add+num_copies_base
            files_combined.append((filename, obj_size, num_copies_combined))

        ret=upload_objects_multi(files_combined, conns, bucket_names, indices, config, False)
        expected_results=ret[0]
        stats_combined=ret[1]

        stats_combined.skip_shared_manifest = stats_base.deduped_obj
        stats_combined.skip_src_record     -= stats_base.skip_src_record
        stats_combined.skip_src_record     += stats_base.set_shared_manifest_src

        stats_combined.set_shared_manifest_src -= stats_base.set_shared_manifest_src
        stats_combined.deduped_obj         -= stats_base.deduped_obj
        stats_combined.deduped_obj_bytes   -= stats_base.deduped_obj_bytes

        stats_combined.valid_hash    = stats_base.unique_obj
        stats_combined.invalid_hash -= stats_base.set_hash
        stats_combined.set_hash      = stats_combined.set_shared_manifest_src + stats_combined.deduped_obj

        log.debug("test_dedup_inc_1_with_tenants: incremental dedup:")
        # run dedup again
        dry_run=False
        exec_dedup(stats_combined, dry_run)
        verify_objects_multi(files_combined, conns, bucket_names, expected_results,
                             config, True)
    finally:
        # cleanup must be executed even after a failure
        cleanup_all_buckets(bucket_names, conns)


#-------------------------------------------------------------------------------
# Basic incremental dedup:
# 1) Run the @simple_dedup test above without cleanup post dedup
# 2) Add more copies of the *original objects*
# 3) Run another dedup
@pytest.mark.basic_test
def test_dedup_inc_1():
    disable_default_compression_via_period()
    config=default_config
    prepare_test()

    bucket_name = gen_bucket_name()
    log.debug("test_dedup_inc_1: connect to AWS ...")
    conn=get_single_connection()
    try:
        files=[]
        num_files = 4
        gen_files_in_range(files, num_files, 1*MB, 64*MB)
        # upload objects, dedup, verify, but don't cleanup
        ret = simple_dedup(conn, files, bucket_name, False, config, False)
        expected_results_base = ret[0]
        stats_base = ret[1]

        # upload more copies of the same objects
        indices=[]
        files_combined=[]
        for f in files:
            filename=f[0]
            obj_size=f[1]
            num_copies_base=f[2]
            # indices holds the start index of the new copies
            indices.append(num_copies_base)
            num_copies_to_add=random.randint(0, 2)
            num_copies_combined=num_copies_to_add+num_copies_base
            files_combined.append((filename, obj_size, num_copies_combined))

        check_obj_count=False
        ret=upload_objects(bucket_name, files_combined, indices, conn, config, check_obj_count)
        expected_results = ret[0]
        stats_combined = ret[1]
        stats_combined.skip_shared_manifest = stats_base.deduped_obj
        stats_combined.skip_src_record     -= stats_base.skip_src_record
        stats_combined.skip_src_record     += stats_base.set_shared_manifest_src

        stats_combined.set_shared_manifest_src -= stats_base.set_shared_manifest_src
        stats_combined.deduped_obj         -= stats_base.deduped_obj
        stats_combined.deduped_obj_bytes   -= stats_base.deduped_obj_bytes

        stats_combined.valid_hash    = stats_base.unique_obj
        stats_combined.invalid_hash -= stats_base.set_hash
        stats_combined.set_hash      = stats_combined.set_shared_manifest_src + stats_combined.deduped_obj

        log.debug("test_dedup_inc_1: incremental dedup:")
        # run dedup again
        dry_run=False
        exec_dedup(stats_combined, dry_run)
        verify_objects(bucket_name, files_combined, conn, expected_results, config, True)
    finally:
        # cleanup must be executed even after a failure
        cleanup(bucket_name, conn)


#-------------------------------------------------------------------------------
# Simple incremental dedup:
# 1) Run the @simple_dedup test above without cleanup post dedup
# 2) Add more copies of the original objects
# 3) Add new objects to buckets
# 4) Run another dedup
@pytest.mark.basic_test
def test_dedup_inc_2_with_tenants():
    disable_default_compression_via_period()
    prepare_test()

    log.debug("test_dedup_inc_2_with_tenants: connect to AWS ...")
    max_copies_count=6
    config=default_config
    ret=gen_connections_multi(max_copies_count)
    tenants=ret[0]
    bucket_names=ret[1]
    conns=ret[2]
    try:
        files=[]
        num_files = 17
        # gen_files_in_range creates 2-3 copies
        gen_files_in_range(files, num_files, 1*MB, 64*MB)
        # upload objects, dedup, verify, but don't cleanup
        ret=simple_dedup_with_tenants(files, conns, bucket_names, config)
        expected_results_base=ret[0]
        stats_base=ret[1]

        # upload more copies of the same files
        indices=[]
        files_combined=[]
        for f in files:
            filename=f[0]
            obj_size=f[1]
            num_copies_base=f[2]
            # indices holds the start index of the new copies
            indices.append(num_copies_base)
            num_copies_inc=random.randint(0, 2)
            num_copies_combined=num_copies_inc+num_copies_base
            files_combined.append((filename, obj_size, num_copies_combined))

        # add new files
        num_files_new = 13
        gen_files_in_range(files_combined, num_files_new, 2*MB, 32*MB)
        pad_count = len(files_combined) - len(files)
        for i in range(0, pad_count):
            indices.append(0)

        assert(len(indices) == len(files_combined))
        ret=upload_objects_multi(files_combined, conns, bucket_names, indices, config, False)
        expected_results = ret[0]
        stats_combined = ret[1]
        stats_combined.skip_shared_manifest = stats_base.deduped_obj
        stats_combined.skip_src_record     -= stats_base.skip_src_record
        stats_combined.skip_src_record     += stats_base.set_shared_manifest_src

        stats_combined.set_shared_manifest_src -= stats_base.set_shared_manifest_src
        stats_combined.deduped_obj         -= stats_base.deduped_obj
        stats_combined.deduped_obj_bytes   -= stats_base.deduped_obj_bytes

        stats_combined.valid_hash    = stats_base.unique_obj
        stats_combined.invalid_hash -= stats_base.set_hash
        stats_combined.set_hash      = stats_combined.set_shared_manifest_src + stats_combined.deduped_obj

        log.debug("test_dedup_inc_2_with_tenants: incremental dedup:")
        # run dedup again
        dry_run=False
        exec_dedup(stats_combined, dry_run)
        verify_objects_multi(files_combined, conns, bucket_names, expected_results,
                             config, True)
    finally:
        # cleanup must be executed even after a failure
        cleanup_all_buckets(bucket_names, conns)


#-------------------------------------------------------------------------------
# Simple incremental dedup:
# 1) Run the @simple_dedup test above without cleanup post dedup
# 2) Add more copies of the original objects
# 3) Add new objects to buckets
# 4) Run another dedup
@pytest.mark.basic_test
def test_dedup_inc_2():
    disable_default_compression_via_period()
    config=default_config
    prepare_test()

    bucket_name = gen_bucket_name()
    log.debug("test_dedup_inc_2: connect to AWS ...")
    conn=get_single_connection()
    try:
        files=[]
        num_files = 17
        gen_files_in_range(files, num_files, 1*MB, 64*MB)
        # upload objects, dedup, verify, but don't cleanup
        ret = simple_dedup(conn, files, bucket_name, False, config, False)
        expected_results_base = ret[0]
        stats_base = ret[1]

        # upload more copies of the same files
        indices=[]
        files_combined=[]
        for f in files:
            filename=f[0]
            obj_size=f[1]
            num_copies_base=f[2]
            indices.append(num_copies_base)
            num_copies_inc=random.randint(0, 2)
            num_copies_combined=num_copies_inc+num_copies_base
            files_combined.append((filename, obj_size, num_copies_combined))

        # add new files
        num_files_new = 13
        gen_files_in_range(files_combined, num_files_new, 2*MB, 32*MB)
        pad_count = len(files_combined) - len(files)
        for i in range(0, pad_count):
            indices.append(0)

        assert(len(indices) == len(files_combined))
        check_obj_count=False
        ret=upload_objects(bucket_name, files_combined, indices, conn, config, check_obj_count)
        expected_results = ret[0]
        stats_combined = ret[1]
        stats_combined.skip_shared_manifest = stats_base.deduped_obj
        stats_combined.skip_src_record     -= stats_base.skip_src_record
        stats_combined.skip_src_record     += stats_base.set_shared_manifest_src

        stats_combined.set_shared_manifest_src -= stats_base.set_shared_manifest_src
        stats_combined.deduped_obj         -= stats_base.deduped_obj
        stats_combined.deduped_obj_bytes   -= stats_base.deduped_obj_bytes

        stats_combined.valid_hash    = stats_base.unique_obj
        stats_combined.invalid_hash -= stats_base.set_hash
        stats_combined.set_hash      = stats_combined.set_shared_manifest_src + stats_combined.deduped_obj

        log.debug("test_dedup_inc_2: incremental dedup:")
        # run dedup again
        dry_run=False
        exec_dedup(stats_combined, dry_run)
        verify_objects(bucket_name, files_combined, conn, expected_results,
                       config, True)
    finally:
        # cleanup must be executed even after a failure
        cleanup(bucket_name, conn)


#-------------------------------------------------------------------------------
# Incremental dedup with object removal:
# 1) Run the @simple_dedup test above without cleanup post dedup
# 2) Remove copies of some objects
# 3) Run another dedup
@pytest.mark.basic_test
def test_dedup_inc_with_remove_multi_tenants():
    disable_default_compression_via_period()
    prepare_test()
    log.debug("test_dedup_inc_with_remove_multi_tenants: connect to AWS ...")
    max_copies_count=6
    config=default_config
    ret=gen_connections_multi(max_copies_count)
    tenants=ret[0]
    bucket_names=ret[1]
    conns=ret[2]
    try:
        split_heads_count=0
        split_heads_removed=0
        split_heads=[]
        files=[]
        num_files = 17
        # gen_files_in_range creates 2-3 copies
        gen_files_in_range(files, num_files, 1*MB, 64*MB)
        # upload objects, dedup, verify, but don't cleanup
        ret=simple_dedup_with_tenants(files, conns, bucket_names, config)
        expected_results_base = ret[0]
        stats_base = ret[1]

        ### find which objects got split head before remove
        for f in files:
            obj_size=f[1]
            num_copies=f[2]
            split_head = calc_split_objs_count(obj_size, num_copies, config)
            split_heads.append(split_head)
            if split_head:
                split_heads_count += 1

        # REMOVE some objects and update stats/expected
        src_record=0
        shared_manifest=0
        valid_hash=0
        object_keys=[]
        files_sub=[]
        dedup_stats = Dedup_Stats()
        for idx, f in enumerate(files):
            filename=f[0]
            obj_size=f[1]
            num_copies=f[2]
            num_remove=random.randint(0, num_copies)
            num_copies_2=num_copies-num_remove
            log.debug("objects::%s::size=%d, num_copies=%d", filename, obj_size, num_copies_2);
            if num_copies_2:
                split_head = calc_split_objs_count(obj_size, num_copies_2, config)
                if num_copies_2 > 1 and (obj_size > RADOS_OBJ_SIZE or split_head):
                    valid_hash += 1
                    src_record += 1
                    shared_manifest += (num_copies_2 - 1)

                files_sub.append((filename, obj_size, num_copies_2))
                calc_expected_stats(dedup_stats, obj_size, num_copies_2, config)
            elif split_heads[idx]:
                # we removed all copies of a split-head object
                split_heads_count -= 1
                split_heads_removed += 1

            start_idx=num_copies_2
            for i in range(start_idx, num_copies):
                key = gen_object_name(filename, i)
                log.debug("delete object Bucket=%s, Key=%s", bucket_names[i], key);
                conns[i].delete_object(Bucket=bucket_names[i], Key=key)

        # must call garbage collection for a predictable count
        result = admin(['gc', 'process', '--include-all'])
        assert result[1] == 0

        # run dedup again
        dedup_stats.set_shared_manifest_src=0
        dedup_stats.deduped_obj=0
        dedup_stats.deduped_obj_bytes=0

        dedup_stats.skip_src_record=src_record
        dedup_stats.skip_shared_manifest=shared_manifest
        dedup_stats.valid_hash=valid_hash
        dedup_stats.invalid_hash=0
        dedup_stats.set_hash=0

        log.debug("test_dedup_inc_with_remove: incremental dedup:")
        dry_run=False
        exec_dedup(dedup_stats, dry_run)
        expected_results=calc_expected_results(files_sub, config)
        expected_results += split_heads_count
        verify_objects_multi(files_sub, conns, bucket_names, expected_results,
                             config, True)
    finally:
        # cleanup must be executed even after a failure
        cleanup_all_buckets(bucket_names, conns)


#-------------------------------------------------------------------------------
# Incremental dedup with object removal:
# 1) Run the @simple_dedup test above without cleanup post dedup
# 2) Remove copies of some objects
# 3) Run another dedup
@pytest.mark.basic_test
def test_dedup_inc_with_remove():
    disable_default_compression_via_period()
    config=default_config
    prepare_test()
    bucket_name = gen_bucket_name()
    log.debug("test_dedup_inc_with_remove: connect to AWS ...")
    conn=get_single_connection()
    try:
        split_heads_count=0
        split_heads_removed=0
        split_heads=[]
        files=[]
        num_files = 17
        gen_files_in_range(files, num_files, 1*MB, 64*MB)
        # upload objects, dedup, verify, but don't cleanup
        ret = simple_dedup(conn, files, bucket_name, False, config, False)
        expected_results_base = ret[0]
        stats_base = ret[1]

        ### find which objects got split head before remove
        for f in files:
            obj_size=f[1]
            num_copies=f[2]
            split_head = calc_split_objs_count(obj_size, num_copies, config)
            split_heads.append(split_head)
            if split_head:
                split_heads_count += 1

        # REMOVE some objects and update stats/expected
        src_record=0
        shared_manifest=0
        valid_hash=0
        object_keys=[]
        files_sub=[]
        dedup_stats = Dedup_Stats()
        for idx, f in enumerate(files):
            filename=f[0]
            obj_size=f[1]
            num_copies=f[2]
            num_remove=random.randint(0, num_copies)
            num_copies_2=num_copies-num_remove
            if num_copies_2:
                split_head = calc_split_objs_count(obj_size, num_copies_2, config)
                if num_copies_2 > 1 and (obj_size > RADOS_OBJ_SIZE or split_head):
                    valid_hash += 1
                    src_record += 1
                    shared_manifest += (num_copies_2 - 1)

                files_sub.append((filename, obj_size, num_copies_2))
                calc_expected_stats(dedup_stats, obj_size, num_copies_2, config)
            elif split_heads[idx]:
                # we removed all copies of a split-head object
                split_heads_count -= 1
                split_heads_removed += 1

            start_idx=num_copies_2
            for i in range(start_idx, num_copies):
                key = gen_object_name(filename, i)
                log.debug("delete key::%s::", key);
                object_keys.append(key)

            if len(object_keys) == 0:
                log.debug("Skiping file=%s, num_remove=%d", filename, num_remove)
                continue

            delete_objects(conn, bucket_name, object_keys)

        # must call garbage collection for predictable count
        result = admin(['gc', 'process', '--include-all'])
        assert result[1] == 0

        # run dedup again
        dedup_stats.set_shared_manifest_src=0
        dedup_stats.deduped_obj=0
        dedup_stats.deduped_obj_bytes=0
        dedup_stats.skip_src_record=src_record
        dedup_stats.skip_shared_manifest=shared_manifest
        dedup_stats.valid_hash=valid_hash
        dedup_stats.invalid_hash=0
        dedup_stats.set_hash=0

        log.debug("test_dedup_inc_with_remove: incremental dedup:")
        log.debug("stats_base.size_before_dedup=%d", stats_base.size_before_dedup)
        dry_run=False
        exec_dedup(dedup_stats, dry_run)
        expected_results=calc_expected_results(files_sub, config)
        expected_results += split_heads_count
        verify_objects(bucket_name, files_sub, conn, expected_results, config, True)
    finally:
        # cleanup must be executed even after a failure
        cleanup(bucket_name, conn)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_multipart_with_tenants():
    disable_default_compression_via_period()
    prepare_test()
    log.debug("test_dedup_multipart_with_tenants: connect to AWS ...")
    max_copies_count=3
    num_files=8
    files=[]
    min_size=MULTIPART_SIZE
    # create files in range [MULTIPART_SIZE, 4*MULTIPART_SIZE] aligned on RADOS_OBJ_SIZE
    gen_files_in_range(files, num_files, min_size, min_size*8)

    # add files in range [MULTIPART_SIZE, 4*MULTIPART_SIZE] aligned on MULTIPART_SIZE
    gen_files_in_range(files, num_files, min_size, min_size*8, MULTIPART_SIZE)

    # add file with excatly MULTIPART_SIZE
    write_random(files, MULTIPART_SIZE, 2, 2)

    dedup_basic_with_tenants_common(files, max_copies_count, default_config, False)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_multipart():
    disable_default_compression_via_period()
    prepare_test()
    bucket_name = gen_bucket_name()
    log.debug("test_dedup_multipart: connect to AWS ...")
    conn=get_single_connection()
    files=[]

    num_files=8
    min_size=MULTIPART_SIZE
    # create files in range [MULTIPART_SIZE, 4*MULTIPART_SIZE] aligned on RADOS_OBJ_SIZE
    gen_files_in_range(files, num_files, min_size, min_size*8)

    # add files in range [MULTIPART_SIZE, 4*MULTIPART_SIZE] aligned on MULTIPART_SIZE
    gen_files_in_range(files, num_files, min_size, min_size*8, MULTIPART_SIZE)

    # add file with excatly MULTIPART_SIZE
    write_random(files, MULTIPART_SIZE, 2, 2)

    simple_dedup(conn, files, bucket_name, True, default_config, False)

#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_basic_with_tenants():
    disable_default_compression_via_period()
    prepare_test()
    max_copies_count=3
    num_files=23
    file_size=33*MB
    files=[]
    log.debug("test_dedup_basic_with_tenants: connect to AWS ...")
    gen_files_fixed_size(files, num_files, file_size, max_copies_count)
    dedup_basic_with_tenants_common(files, max_copies_count, default_config, False)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_basic():
    disable_default_compression_via_period()
    prepare_test()
    bucket_name = gen_bucket_name()
    log.debug("test_dedup_basic: connect to AWS ...")
    conn=get_single_connection()
    files=[]
    num_files=5
    base_size = MULTIPART_SIZE
    log.debug("generate files: base size=%d MiB, max_size=%d MiB",
              base_size/MB, (pow(2, num_files) * base_size)/MB)
    gen_files(files, base_size, num_files)
    log.debug("call simple_dedup()")
    run_cleanup_after=True
    dry_run=False
    simple_dedup(conn, files, bucket_name, run_cleanup_after, default_config, dry_run)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_small_multipart_with_tenants():
    disable_default_compression_via_period()
    prepare_test()
    max_copies_count=4
    num_files=10
    min_size=4*KB
    max_size=512*KB
    files=[]
    config=TransferConfig(multipart_threshold=min_size, multipart_chunksize=1*MB)
    log.debug("test_dedup_small_multipart_with_tenants: connect to AWS ...")

    # create files in range [4KB-512KB] aligned on 4KB
    gen_files_in_range(files, num_files, min_size, max_size, min_size)
    dedup_basic_with_tenants_common(files, max_copies_count, config, False)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_small_multipart():
    disable_default_compression_via_period()
    prepare_test()
    log.debug("test_dedup_small_multipart: connect to AWS ...")
    config2=TransferConfig(multipart_threshold=4*KB, multipart_chunksize=1*MB)
    conn=get_single_connection()
    files=[]
    bucket_name=gen_bucket_name()
    bucket = conn.create_bucket(Bucket=bucket_name)
    num_files = 10
    min_size = 4*KB
    max_size = 512*KB

    # create files in range [4KB-512KB] aligned on 4KB
    gen_files_in_range(files, num_files, min_size, max_size, min_size)
    simple_dedup(conn, files, bucket_name, True, config2, False)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_large_scale_with_tenants():
    disable_default_compression_via_period()
    prepare_test()
    max_copies_count=3
    num_threads=16
    num_files=8*1024
    size=1*KB
    files=[]
    config=TransferConfig(multipart_threshold=size, multipart_chunksize=1*MB)
    log.debug("test_dedup_large_scale_with_tenants: connect to AWS ...")
    gen_files_fixed_size(files, num_files, size, max_copies_count)
    threads_dedup_basic_with_tenants_common(files, num_threads, config, False)


#-------------------------------------------------------------------------------
def inc_step_with_tenants(stats_base, files, conns, bucket_names, config):
    max_copies_count=len(conns)
    # upload more copies of the same files
    indices=[]
    files_combined=[]
    for f in files:
        filename=f[0]
        obj_size=f[1]
        num_copies_base=f[2]
        # indices holds the start index of the new copies
        indices.append(num_copies_base)
        num_copies_inc=random.randint(0, 2)
        num_copies_combined=num_copies_inc+num_copies_base
        files_combined.append((filename, obj_size, num_copies_combined))

    # add new files
    num_files_new = 11
    gen_files_in_range(files_combined, num_files_new, 1*MB, 32*MB)
    pad_count = len(files_combined) - len(files)
    for i in range(0, pad_count):
        indices.append(0)

    assert(len(indices) == len(files_combined))
    ret=upload_objects_multi(files_combined, conns, bucket_names, indices, config, False)
    expected_results = ret[0]
    stats_combined = ret[1]

    src_record=0
    for f in files_combined:
        obj_size=f[1]
        num_copies=f[2]
        split_head = calc_split_objs_count(obj_size, num_copies, config)
        if num_copies > 1 and (obj_size > RADOS_OBJ_SIZE or split_head):
            src_record += 1

    stats_combined.skip_shared_manifest = stats_base.deduped_obj
    stats_combined.skip_src_record      = src_record
    stats_combined.set_shared_manifest_src -= stats_base.set_shared_manifest_src
    stats_combined.deduped_obj         -= stats_base.deduped_obj
    stats_combined.deduped_obj_bytes   -= stats_base.deduped_obj_bytes

    stats_combined.valid_hash    = stats_base.unique_obj
    stats_combined.invalid_hash -= stats_base.set_hash
    stats_combined.set_hash      = stats_combined.set_shared_manifest_src + stats_combined.deduped_obj
    log.debug("test_dedup_inc_2_with_tenants: incremental dedup:")
    # run dedup again
    dry_run=False
    exec_dedup(stats_combined, dry_run)
    verify_objects_multi(files_combined, conns, bucket_names, expected_results,
                         config, False)

    return (files_combined, stats_combined)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_inc_loop_with_tenants():
    disable_default_compression_via_period()
    prepare_test()
    log.debug("test_dedup_inc_loop_with_tenants: connect to AWS ...")
    max_copies_count=3
    config=default_config
    ret=gen_connections_multi(max_copies_count)
    tenants=ret[0]
    bucket_names=ret[1]
    conns=ret[2]
    try:
        files=[]
        num_files = 13
        # gen_files_in_range creates 2-3 copies
        gen_files_in_range(files, num_files, 256*KB, 64*MB)
        # upload objects, dedup, verify, but don't cleanup
        ret=simple_dedup_with_tenants(files, conns, bucket_names, config)
        stats_base=ret[1]

        for idx in range(0, 7):
            ret = inc_step_with_tenants(stats_base, files, conns, bucket_names, config)
            files=ret[0]
            stats_last=ret[1]
            stats_base.set_shared_manifest_src += stats_last.set_shared_manifest_src
            stats_base.unique_obj          += stats_last.set_shared_manifest_src
            stats_base.deduped_obj         += stats_last.deduped_obj
            stats_base.deduped_obj_bytes   += stats_last.deduped_obj_bytes
            stats_base.set_hash            += stats_last.set_hash
    finally:
        # cleanup must be executed even after a failure
        cleanup_all_buckets(bucket_names, conns)


#-------------------------------------------------------------------------------
#                                 DRY RUN TESTS
#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_dry_small_with_tenants():
    if skip_small_objs_tests():
        return

    log.debug("test_dedup_dry_small_with_tenants: connect to AWS ...")
    disable_default_compression_via_period()
    prepare_test()
    max_copies_count=3
    files=[]
    num_files=5 # [64B-2048B]
    base_size = 64
    log.debug("generate files: base size=%d Bytes, max_size=%d Bytes",
              base_size, (pow(2, num_files) * base_size))

    try:
        gen_files(files, base_size, num_files, max_copies_count)
        indices=[0] * len(files)
        ret=gen_connections_multi(max_copies_count)
        tenants=ret[0]
        bucket_names=ret[1]
        conns=ret[2]

        ret=upload_objects_multi(files, conns, bucket_names, indices, default_config)
        expected_results = ret[0]
        dedup_stats = ret[1]
        s3_objects_total = ret[2]

        # expected stats for small objects - all zeros except for skip_too_small
        small_objs_dedup_stats = Dedup_Stats()
        small_objs_dedup_stats.size_before_dedup=dedup_stats.size_before_dedup
        small_objs_dedup_stats.skip_too_small_bytes=dedup_stats.size_before_dedup
        small_objs_dedup_stats.skip_too_small=s3_objects_total

        dry_run=True
        exec_dedup(dedup_stats, dry_run)
    finally:
        # cleanup must be executed even after a failure
        cleanup_all_buckets(bucket_names, conns)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_dry_multipart():
    disable_default_compression_via_period()
    prepare_test()
    bucket_name = gen_bucket_name()
    log.debug("test_dedup_dry_multipart: connect to AWS ...")
    conn=get_single_connection()
    files=[]

    num_files=8
    min_size=MULTIPART_SIZE
    # create files in range [MULTIPART_SIZE, 128MB] aligned on RADOS_OBJ_SIZE
    gen_files_in_range(files, num_files, min_size, 128*MB)

    # add files in range [MULTIPART_SIZE, 8*MULTIPART_SIZE] aligned on MULTIPART_SIZE
    gen_files_in_range(files, num_files, min_size, min_size*8, MULTIPART_SIZE)

    # add file with excatly MULTIPART_SIZE
    write_random(files, MULTIPART_SIZE, 2, 2)

    simple_dedup(conn, files, bucket_name, True, default_config, True)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_dry_basic():
    disable_default_compression_via_period()
    prepare_test()
    bucket_name = gen_bucket_name()
    log.debug("test_dedup_dry_basic: connect to AWS ...")
    conn=get_single_connection()
    files=[]
    num_files=5
    base_size = 2*MB
    log.debug("generate files: base size=%d MiB, max_size=%d MiB",
             base_size/MB, (pow(2, num_files) * base_size)/MB)
    gen_files(files, base_size, num_files)
    log.debug("call simple_dedup()")
    simple_dedup(conn, files, bucket_name, True, default_config, True)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_dry_small_multipart():
    disable_default_compression_via_period()
    prepare_test()
    log.debug("test_dedup_dry_small_multipart: connect to AWS ...")
    config2 = TransferConfig(multipart_threshold=4*KB, multipart_chunksize=1*MB)
    conn=get_single_connection()
    files=[]
    bucket_name = gen_bucket_name()
    bucket = conn.create_bucket(Bucket=bucket_name)
    num_files = 10
    min_size = 4*KB
    max_size = 512*KB

    # create files in range [4KB-512KB] aligned on 4KB
    gen_files_in_range(files, num_files, min_size, max_size, min_size)
    simple_dedup(conn, files, bucket_name, True, config2, True)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_dry_small():
    disable_default_compression_via_period()
    bucket_name = gen_bucket_name()
    log.debug("test_dedup_dry_small: connect to AWS ...")
    conn=get_single_connection()
    small_single_part_objs_dedup(conn, bucket_name, True)


#-------------------------------------------------------------------------------
# 1) generate a mix of small and large random files and store them on disk
# 2) upload a random number of copies from each file to bucket
# 3) execute DEDUP!!
# 4) Read dedup stat-counters:
# 5) verify that objects smaller than RADOS_OBJ_SIZE were skipped
# 6) verify that dedup ratio is reported correctly
@pytest.mark.basic_test
def test_dedup_dry_small_large_mix():
    disable_default_compression_via_period()
    dry_run=True
    prepare_test()

    num_threads=4
    max_copies_count=3
    small_file_size=1*MB
    mid_file_size=8*MB
    large_file_size=16*MB
    num_small_files=128
    num_mid_files=32
    num_large_files=16
    files=[]
    conns=[]
    bucket_names=get_buckets(num_threads)
    try:
        gen_files_fixed_size(files, num_small_files, small_file_size, max_copies_count)
        gen_files_fixed_size(files, num_mid_files, mid_file_size, max_copies_count)
        gen_files_fixed_size(files, num_large_files, large_file_size, max_copies_count)

        start = time.time_ns()
        conns=get_connections(num_threads)
        for i in range(num_threads):
            conns[i].create_bucket(Bucket=bucket_names[i])

        indices = [0] * len(files)
        check_obj_count=True
        ret=procs_upload_objects(files, conns, bucket_names, indices, default_config, check_obj_count)
        upload_time_sec = (time.time_ns() - start) / (1000*1000*1000)
        expected_results = ret[0]
        dedup_stats = ret[1]
        s3_objects_total = ret[2]
        log.debug("obj_count=%d, upload_time=%d(sec)", s3_objects_total,
                 upload_time_sec)
        exec_dedup(dedup_stats, dry_run)
    finally:
        # cleanup must be executed even after a failure
        cleanup_all_buckets(bucket_names, conns)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_dry_basic_with_tenants():
    disable_default_compression_via_period()
    prepare_test()
    max_copies_count=3
    num_files=23
    file_size=33*MB
    files=[]
    log.debug("test_dedup_basic_with_tenants: connect to AWS ...")
    gen_files_fixed_size(files, num_files, file_size, max_copies_count)
    dedup_basic_with_tenants_common(files, max_copies_count, default_config, True)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_dry_multipart_with_tenants():
    disable_default_compression_via_period()
    prepare_test()
    log.debug("test_dedup_dry_multipart_with_tenants: connect to AWS ...")
    max_copies_count=3
    num_files=8
    files=[]
    min_size=MULTIPART_SIZE
    # create files in range [MULTIPART_SIZE, 4*MULTIPART_SIZE] aligned on RADOS_OBJ_SIZE
    gen_files_in_range(files, num_files, min_size, min_size*32)

    # add files in range [MULTIPART_SIZE, 4*MULTIPART_SIZE] aligned on MULTIPART_SIZE
    gen_files_in_range(files, num_files, min_size, min_size*8, MULTIPART_SIZE)

    # add file with excatly MULTIPART_SIZE
    write_random(files, MULTIPART_SIZE, 2, 2)

    dedup_basic_with_tenants_common(files, max_copies_count, default_config, True)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_dry_small_multipart_with_tenants():
    disable_default_compression_via_period()
    prepare_test()
    max_copies_count=4
    num_files=10
    min_size=4*KB
    max_size=512*KB
    files=[]
    config=TransferConfig(multipart_threshold=min_size, multipart_chunksize=1*MB)
    log.debug("test_dedup_small_multipart_with_tenants: connect to AWS ...")

    # create files in range [4KB-512KB] aligned on 4KB
    gen_files_in_range(files, num_files, min_size, max_size, min_size)
    dedup_basic_with_tenants_common(files, max_copies_count, config, True)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_dry_large_scale_with_tenants():
    disable_default_compression_via_period()
    prepare_test()
    max_copies_count=3
    num_threads=64
    num_files=16*1024
    size=1*KB
    files=[]
    config=TransferConfig(multipart_threshold=size, multipart_chunksize=1*MB)
    log.info("test_dedup_dry_large_scale: connect to AWS ...")
    gen_files_fixed_size(files, num_files, size, max_copies_count)
    conns=get_connections(num_threads)
    bucket_names=get_buckets(num_threads)
    for i in range(num_threads):
        conns[i].create_bucket(Bucket=bucket_names[i])
    try:
        threads_simple_dedup_with_tenants(files, conns, bucket_names, config, True)
    except Exception:
        assert False, "test_dedup_dry_large_scale_with_tenants failed"
    finally:
        # cleanup must be executed even after a failure
        cleanup_all_buckets(bucket_names, conns)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_dry_large_scale():
    disable_default_compression_via_period()
    prepare_test()
    bucket_name = gen_bucket_name()
    max_copies_count=2
    num_files=1*1024
    size=1*KB
    files=[]
    config=TransferConfig(multipart_threshold=size, multipart_chunksize=1*MB)
    log.info("test_dedup_dry_large_scale: connect to AWS ...")
    try:
        gen_files_fixed_size(files, num_files, size, max_copies_count)
        indices=[0] * len(files)
        conn=get_single_connection()
        conn.create_bucket(Bucket=bucket_name)
        check_obj_count=True
        ret=upload_objects(bucket_name, files, indices, conn, config, check_obj_count)
        dedup_stats = ret[1]
        dry_run=True
        exec_dedup(dedup_stats, dry_run, True)
    finally:
        # cleanup must be executed even after a failure
        cleanup(bucket_name, conn)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_cli_operations():
    """Exercise all dedup CLI subcommands: estimate, stats, exec, pause, resume,
       abort, throttle."""
    prepare_test()
    bucket_name = gen_bucket_name()
    conn = get_single_connection()
    try:
        files = []
        gen_files(files, 16*KB, 3)
        bucket = conn.create_bucket(Bucket=bucket_name)
        indices = [0] * len(files)
        upload_objects(bucket_name, files, indices, conn, default_config, True)

        log.info("Test radosgw-admin dedup estimate");
        result = dedup_admin_cli('estimate')
        assert result[1] == 0, "CLI estimate failed"

        dedup_time     = 0
        dedup_timeout  = 3
        max_dedup_time = 30
        while True:
            assert dedup_time < max_dedup_time
            time.sleep(dedup_timeout)
            dedup_time += dedup_timeout
            ret = read_dedup_stats(dry_run=True)
            if ret[0]:
                break


        log.info("Test radosgw-admin dedup stats");
        result = dedup_admin_cli('stats')
        assert result[1] == 0, "CLI stats after estimate failed"

        log.info("Test radosgw-admin dedup exec");
        result = dedup_admin_cli('exec')
        assert result[1] == 0, "CLI exec failed"

        log.info("Test radosgw-admin dedup throttle");
        result = dedup_admin_cli('throttle', '--max-bucket-index-ops', '100')
        assert result[1] == 0, "CLI throttle failed"

        log.info("Test radosgw-admin dedup throttle stat");
        result = dedup_admin_cli('throttle', '--stat')
        assert result[1] == 0, "CLI throttle failed"

        log.info("Test radosgw-admin dedup pause");
        result = dedup_admin_cli('pause')
        assert result[1] == 0, "CLI pause failed"

        log.info("Test radosgw-admin dedup resume");
        result = dedup_admin_cli('resume')
        assert result[1] == 0, "CLI resume failed"

        log.info("Test radosgw-admin dedup abort");
        result = dedup_admin_cli('abort')
        assert result[1] == 0, "CLI abort failed"

        log.info("Test radosgw-admin dedup stats");
        result = dedup_admin_cli('stats')
        assert result[1] == 0, "CLI stats after abort failed"
    finally:
        cleanup(bucket_name, conn)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_rest_pause_resume():
    """Exercise pause and resume via REST API."""
    prepare_test()
    bucket_name = gen_bucket_name()
    conn = get_single_connection()
    try:
        files = []
        gen_files(files, 16*KB, 3)
        bucket = conn.create_bucket(Bucket=bucket_name)
        indices = [0] * len(files)
        upload_objects(bucket_name, files, indices, conn, default_config, True)

        result = dedup_admin('exec')
        assert result[1] == 0, "REST exec failed"

        result = dedup_admin('pause')
        assert result[1] == 0, "REST pause failed"

        result = dedup_admin('throttle', stat=True)
        assert result[1] == 0, "REST throttle stat failed"

        result = dedup_admin('resume')
        assert result[1] == 0, "REST resume failed"

        result = dedup_admin('abort')
        assert result[1] == 0, "REST abort failed"

        result = dedup_admin('stats')
        assert result[1] == 0, "REST stats after pause/resume failed"
    finally:
        cleanup(bucket_name, conn)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_rest_throttle():
    """Verify REST throttle set/get preserves unmodified values."""
    def parse_throttle(result):
        raw = json.loads(result[0]) if result[0].strip() else {}
        return raw.get('throttle', raw)

    result = dedup_admin('throttle', stat=True)
    assert result[1] == 0, "REST throttle initial stat failed"
    orig = parse_throttle(result)
    orig_bucket = orig.get('bucket_index_throttle', 0)
    orig_metadata = orig.get('metadata_throttle', 0)
    log.info("throttle initial: bucket_index=%s, metadata=%s",
             orig_bucket, orig_metadata)

    new_bucket=orig_bucket+17
    new_metadata=orig_metadata+17
    result = dedup_admin('throttle', max_bucket_index_ops=new_bucket)
    assert result[1] == 0, "REST throttle set bucket-index failed"
    body = parse_throttle(result)
    log.info("throttle after set bucket_index=%d:",
             body.get('bucket_index_throttle', 0))
    assert body.get('bucket_index_throttle') == new_bucket
    assert body.get('metadata_throttle', 0) == orig_metadata

    result = dedup_admin('throttle', max_metadata_ops=new_metadata)
    assert result[1] == 0, "REST throttle set metadata failed"
    body = parse_throttle(result)
    log.info("throttle after set metadata=%d",
             body.get('metadata_throttle', 0))
    assert body.get('bucket_index_throttle') == new_bucket
    assert body.get('metadata_throttle') == new_metadata

    result = dedup_admin('throttle', stat=True)
    assert result[1] == 0, "REST throttle final stat failed"
    body = parse_throttle(result)
    assert body.get('bucket_index_throttle') == new_bucket
    assert body.get('metadata_throttle') == new_metadata

    kwargs = {}
    kwargs['max_bucket_index_ops'] = orig_bucket
    kwargs['max_metadata_ops'] = orig_metadata
    result = dedup_admin('throttle', **kwargs)
    assert result[1] == 0, "REST throttle restore failed"
    body = parse_throttle(result)
    log.info("throttle after restore: bucket_index_throttle=%d, metadata=%d",
             body.get('bucket_index_throttle', 0),
             body.get('metadata_throttle', 0))

    log.info("throttle restored to: bucket_index=%s, metadata=%s",
             orig_bucket, orig_metadata)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_cleanup():
    close_all_connections()

#---------------------------------------------------------------------------
def proc_upload_identical(proc_id, num_procs, filename, access_key, secret_key,
                          bucket_name, num_copies, config_kwargs):
    # See proc_upload(): reload config in case we were spawned, not forked.
    _load_config()
    config = TransferConfig(**config_kwargs)
    conn = _make_s3_client(access_key, secret_key)
    log.debug("Proc_ID=%d/%d::num_copies=%d", proc_id, num_procs, num_copies)
    for idx in range(num_copies):
        log.debug("upload_objects::%s::idx=%d", filename, idx);
        target_proc = (idx % num_procs)
        if (proc_id == target_proc):
            key = gen_object_name(filename, idx)
            conn.upload_file(OUT_DIR+filename, bucket_name, key, Config=config)
            #log.info("[%d]upload_objects::<%s/%s>", proc_id, bucket_name, key)

#---------------------------------------------------------------------------
def proc_parallel_upload_identical(files, conns, bucket_name, config):
    num_procs=len(conns)
    proc_list=list()
    f = files[0]
    filename=f[0]
    num_copies=f[2]
    for idx in range(num_procs):
        log.debug("Create proc_id=%d", idx)
        access_key, secret_key = _s3_credentials(conns[idx])
        p=Process(target=proc_upload_identical,
                  args=(idx, num_procs, filename, access_key, secret_key,
                        bucket_name, num_copies,
                        _transfer_config_kwargs(config)))
        proc_list.append(p)
        proc_list[idx].start()


    # wait for all worker proc to join
    for idx in range(num_procs):
        proc_list[idx].join()

#---------------------------------------------------------------------------
def calc_identical_copies_stats(files, conns, bucket_name, config):
    f = files[0]
    obj_size=f[1]
    filename=f[0]
    copies_count=f[2]
    dedup_stats = Dedup_Stats()
    s3_objects_total=copies_count
    calc_expected_stats(dedup_stats, obj_size, copies_count, config)
    dups_count = min(copies_count, MAX_COPIES_PER_OBJ)
    total_space = (obj_size * copies_count)
    dedupable_space=calc_dedupable_space(obj_size, config)
    duplicated_space = (dups_count * dedupable_space)
    rados_obj_count=calc_rados_obj_count(copies_count, obj_size, config)
    rados_objects_total = (rados_obj_count * copies_count)
    duplicated_tail_objs = (dups_count * (rados_obj_count-1))
    log.info("upload_objects::%s::size=%d, copies_count=%d",
             filename, obj_size, copies_count);

    s3_object_count = count_objects_in_bucket(bucket_name, conns[0])
    assert rados_objects_total == count_object_parts_in_all_buckets()
    assert (s3_object_count == s3_objects_total)
    expected_rados_obj_count_post_dedup=(rados_objects_total-duplicated_tail_objs)
    return (expected_rados_obj_count_post_dedup, dedup_stats, s3_objects_total)

#-------------------------------------------------------------------------------
def __test_dedup_identical_copies(files, config, dry_run, verify, force_clean=False):
    finished=False
    num_threads=32
    bucket_name = "bucket1"
    conns=get_connections(num_threads)
    bucket_names=[bucket_name] * num_threads
    try:
        if dry_run:
            conns[0].create_bucket(Bucket=bucket_name)
            start = time.time_ns()
            proc_parallel_upload_identical(files, conns, bucket_name, config)
            upload_time_sec = (time.time_ns() - start) / (1000*1000*1000)
            log.info("upload time = %d sec", upload_time_sec)

        ret=calc_identical_copies_stats(files, conns, bucket_name, config)
        expected_results = ret[0]
        dedup_stats = ret[1]

        exec_dedup(dedup_stats, dry_run)
        if verify:
            log.info("Verify all objects")
            start_time = time.time_ns()
            threads_verify_objects(files, conns, bucket_names, expected_results, config)
            end_time = time.time_ns()
            log.info("Verify all objects time = %d(sec)",
                     (end_time - start_time)/1_000_000_000)
        finished=True
    finally:
        # cleanup must be executed even after a failure
        if not dry_run or force_clean or not finished:
            log.info("cleanup bucket")
            cleanup(bucket_name, conns[0])

#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_identical_copies_1():
    disable_default_compression_via_period()
    num_files=1
    copies_count=1024
    size=64*KB
    config=default_config
    prepare_test()
    files=[]
    gen_files_fixed_copies(files, num_files, size, copies_count)

    # start with a dry_run
    dry_run=True
    verify=False
    log.info("test_dedup_identical_copies:dry test")
    __test_dedup_identical_copies(files, config, dry_run, verify)

    # and then perform a full dedup
    dry_run=False
    # no need to read-verify data since min size for single-part dedup is 4MB
    verify=False
    force=False
    log.info("test_dedup_identical_copies:full test")
    __test_dedup_identical_copies(files, config, dry_run, verify, force)

#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_identical_copies_multipart_small():
    disable_default_compression_via_period()
    num_files=1
    copies_count=1024
    size=16*KB
    prepare_test()
    files=[]
    gen_files_fixed_copies(files, num_files, size, copies_count)
    config=TransferConfig(multipart_threshold=size, multipart_chunksize=size)

    # start with a dry_run
    dry_run=True
    verify=False
    log.info("test_dedup_identical_copies_multipart:dry test")
    __test_dedup_identical_copies(files, config, dry_run, verify)

    # and then perform a full dedup
    dry_run=False
    verify=True
    force_clean=True
    log.info("test_dedup_identical_copies_multipart:full test")
    __test_dedup_identical_copies(files, config, dry_run, verify, force_clean)


#===============================================================================
#           Test Group 1: Filter File Parsing / Name Validation
#===============================================================================
#-------------------------------------------------------------------------------
def write_filter_list_file(filepath, lines):
    """Write a filter list file with the given lines, one per line."""
    with open(filepath, 'w') as f:
        for line in lines:
            f.write(line + '\n')


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_filter_bucket_list_parsing():
    """Validate CLI parsing of bucket filter list files (allow/deny).
    Verify that illegal files are rejected
    """
    disable_default_compression_via_period()
    prepare_test()
    try:
        # 1. Mutual exclusivity: --allow-bucket-list and --deny-bucket-list together.
        allow_file = OUT_DIR + "allow_buckets.txt"
        deny_file  = OUT_DIR + "deny_buckets.txt"
        write_filter_list_file(allow_file, ['my-bucket-1'])
        write_filter_list_file(deny_file,  ['my-bucket-2'])
        result = admin(['dedup', 'estimate',
                        '--allow-bucket-list', allow_file,
                        '--deny-bucket-list',  deny_file])
        assert result[1] != 0, "Expected failure when both allow and deny lists are given"
        os.remove(allow_file)
        os.remove(deny_file)

        # 2. Non-existent file path.
        result = admin(['dedup', 'estimate', '--allow-bucket-list',
                        '/nonexistent/bucket_list.txt'])
        assert result[1] != 0, "Expected failure for non-existent filter file"

        # 3. Empty file
        empty_file = OUT_DIR + "empty_buckets.txt"
        with open(empty_file, "w") as f:
            pass

        result = admin(['dedup', 'estimate', '--allow-bucket-list', empty_file])
        assert result[1] != 0, "Expected failure for empty filter file"

        result = admin(['dedup', 'estimate', '--deny-bucket-list', empty_file])
        assert result[1] != 0, "Expected failure for empty filter file"
    finally:
        cleanup_local()


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_filter_storage_class_list_parsing():
    """Validate CLI parsing of storage_class filter list files (allow/deny).
    Verify that illegal files are rejected
    """
    disable_default_compression_via_period()
    prepare_test()
    try:
        # 1. Mutual exclusivity: --allow-storage-class-list and --deny-storage-class-list together.
        allow_file = OUT_DIR + "allow_storage_class.txt"
        deny_file  = OUT_DIR + "deny_storage_class.txt"
        write_filter_list_file(allow_file, ['STORAGECLASS1'])
        write_filter_list_file(deny_file,  ['STORAGECLASS2'])
        result = admin(['dedup', 'estimate',
                        '--allow-storage-class-list', allow_file,
                        '--deny-storage-class-list',  deny_file])
        assert result[1] != 0, "Expected failure when both allow and deny lists are given"
        os.remove(allow_file)
        os.remove(deny_file)

        # 2. Non-existent file path.
        result = admin(['dedup', 'estimate', '--allow-storage-class-list',
                        '/nonexistent/storage_class_list.txt'])
        assert result[1] != 0, "Expected failure for non-existent filter file"

        # 3. Empty file
        empty_file = OUT_DIR + "empty_storage_class.txt"
        with open(empty_file, "w") as f:
            pass

        result = admin(['dedup', 'estimate', '--allow-storage-class-list', empty_file])
        assert result[1] != 0, "Expected failure for empty filter file"

        result = admin(['dedup', 'estimate', '--deny-storage-class-list', empty_file])
        assert result[1] != 0, "Expected failure for empty filter file"
    finally:
        cleanup_local()


#-------------------------------------------------------------------------------
def read_filter_skip_stats():
    """Read ingress_skip_filtered_bucket/storage_class from dedup stats JSON."""
    result = dedup_admin('stats')
    assert result[1] == 0
    jstats = json.loads(result[0])
    worker_stats = jstats['worker_stats']
    skipped = worker_stats['skipped']
    skip_bucket = skipped.get('Ingress skip: filtered bucket', 0)
    skip_sc     = skipped.get('Ingress skipped filtered storage class, num objects skipped', 0)
    return (skip_bucket, skip_sc)

#-------------------------------------------------------------------------------
def exec_dedup_with_filter(dry_run, deny_bucket_list=None, allow_bucket_list=None,
                           deny_storage_class_list=None, allow_storage_class_list=None,
                           max_dedup_time=300):
    cmd = ['dedup', 'estimate' if dry_run else 'exec']
    if not dry_run:
        cmd += ['--yes-i-really-mean-it']
    if deny_bucket_list:
        cmd += ['--deny-bucket-list', deny_bucket_list]
    if allow_bucket_list:
        cmd += ['--allow-bucket-list', allow_bucket_list]
    if deny_storage_class_list:
        cmd += ['--deny-storage-class-list', deny_storage_class_list]
    if allow_storage_class_list:
        cmd += ['--allow-storage-class-list', allow_storage_class_list]

    result = admin(cmd)
    assert result[1] == 0
    dedup_time = 0
    dedup_timeout = 3
    while dedup_time < max_dedup_time:
        time.sleep(dedup_timeout)
        dedup_time += dedup_timeout
        ret = read_dedup_stats(dry_run)
        if ret[0]:  # completed
            return ret

    assert False


#==============================================================================
#          Test Group 2: Storage-Class list Filters
#===============================================================================

#-------------------------------------------------------------------------------
def dedup_filter_allow_deny_storage_class_common(dry_run, filter_mode_allow):
    """Verify that objects whose storage class is denied are skipped during estimate.
    Denying STANDARD means every object is filtered
    Allowing STANDARD means nothing is filtered
    """
    prepare_test()
    config=default_config
    filter_file = OUT_DIR + "deny_storage_class.txt"
    bucket_name = gen_bucket_name()
    conn=get_single_connection()
    files=[]
    num_files=7
    base_size = 2*MB
    log.debug("generate files: base size=%d MiB, max_size=%d MiB",
              base_size/MB, (pow(2, num_files) * base_size)/MB)
    gen_files(files, base_size, num_files)
    expected_dedup_stats = Dedup_Stats() # start with an empty-stats
    split_head_objs=0
    rados_objects_total=0

    try:
        obj_count = 0
        bucket = conn.create_bucket(Bucket=bucket_name)

        for f in files:
            filename=f[0]
            obj_size=f[1]
            num_copies=f[2]

            if filter_mode_allow:
                split_head_objs += calc_split_objs_count(obj_size, num_copies, config)
                calc_expected_stats(expected_dedup_stats, obj_size, num_copies, config)
            else:
                rados_obj_count=calc_rados_obj_count(num_copies, obj_size, config)
                rados_objects_total += (rados_obj_count * num_copies)

            for i in range(0, num_copies):
                key = gen_object_name(filename, i)
                log.debug("upload: %s -> %s", OUT_DIR + filename, key)
                obj_count += 1
                conn.upload_file(OUT_DIR + filename, bucket_name, key, Config=config)


        write_filter_list_file(filter_file, ['STANDARD'])
        if filter_mode_allow:
            ret = exec_dedup_with_filter(dry_run, allow_storage_class_list=filter_file)
        else:
            ret = exec_dedup_with_filter(dry_run, deny_storage_class_list=filter_file)

        dedup_stats=ret[1]
        dedup_ratio_estimate=ret[2]

        (skip_bucket, skip_sc) = read_filter_skip_stats()
        assert skip_bucket == 0
        log.debug("filtered storage class, num objects skipped = %d", skip_sc)
        if filter_mode_allow:
            assert skip_sc == 0
            if not dry_run:
                # the number of left rados-object post-dedup should equal the expected_results
                # since we didn't filter any object
                expected_results=calc_expected_results(files, config)
                expected_results += split_head_objs
                log.debug("expected_results=%d, split_head_objs=%d", expected_results, split_head_objs)
                assert expected_results == count_object_parts_in_all_buckets(False)
        else:
            assert skip_sc == obj_count
            # the number of left rados-object post-dedup should equal the rados_obj_count
            # pre-dedup count since all objects were filtered out
            assert rados_objects_total == count_object_parts_in_all_buckets(False)

        if dry_run:
            reset_full_dedup_stats(expected_dedup_stats)

        expected_dedup_stats.size_before_dedup = dedup_stats.size_before_dedup
        assert dedup_stats == expected_dedup_stats
    finally:
        cleanup(bucket_name, conn)

#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_filter_storage_class_estimate():
    disable_default_compression_via_period()
    dry_run=True

    log.info("dedup_filter_storage_class_estimate: filter_mode_allow")
    dedup_filter_allow_deny_storage_class_common(dry_run, filter_mode_allow=True)

    log.info("dedup_filter_bucket_estimate: filter_mode_deny")
    dedup_filter_allow_deny_storage_class_common(dry_run, filter_mode_allow=False)

#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_filter_storage_class_exec():
    disable_default_compression_via_period()
    dry_run=False

    log.info("dedup_filter_storage_class_exec: filter_mode_allow")
    dedup_filter_allow_deny_storage_class_common(dry_run, filter_mode_allow=True)

    log.info("dedup_filter_storage_class_exec: filter_mode_deny")
    dedup_filter_allow_deny_storage_class_common(dry_run, filter_mode_allow=False)


#==============================================================================
#          Test Group 3: Bucket list Filters
#===============================================================================

#-------------------------------------------------------------------------------
def dedup_filter_allow_deny_bucket_common(dry_run, filter_mode_allow):
    """
    Upload identical objects to 4 buckets. Deny bucket_a and bucket_b.
    Verify:
      - ingress_skip_filtered_bucket == 2  (two bucket skipped)
      - dedup estimate reflects only bucket_c + bucket_d (2 visible copies)
      - Rados pool has MORE tail objects than a full (unfiltered) dedup would leave,
        because bucket_a and bucket_b tails were not deduplicated
    """
    prepare_test()
    config=default_config
    filter_file = OUT_DIR + 'filter_bucket_list.txt'
    conn = get_single_connection()
    files = []
    num_files = 11
    bucket_a = gen_bucket_name()
    bucket_b = gen_bucket_name()
    bucket_c = gen_bucket_name()
    bucket_d = gen_bucket_name()

    filtered_bucket_names = [bucket_a, bucket_b]
    num_filtered=len(filtered_bucket_names)
    visible_bucket_names = [bucket_c, bucket_d]
    num_visible=len(visible_bucket_names)
    bucket_names = filtered_bucket_names + visible_bucket_names
    log.debug("filtered=%s, visible=%s, buckets=%s",
              filtered_bucket_names, visible_bucket_names, bucket_names)

    base_size = 16*KB
    log.debug("generate files: base size=%d MiB, max_size=%d MiB",
              base_size/MB, (pow(2, num_files) * base_size)/MB)
    gen_files(files, base_size, num_files)

    try:
        if filter_mode_allow:
            # forgotten buckets from previous tests will cause skip_bucket count
            # to be too high in allow_mode (as they won't appear in the allow list)
            verify_no_forgotten_buckets(conn)

        for b in bucket_names:
            conn.create_bucket(Bucket=b)

        rados_filtered=0
        for f in files:
            filename=f[0]
            obj_size=f[1]
            rados_obj_count = calc_rados_obj_count(1, obj_size, config)
            rados_filtered += (rados_obj_count * num_filtered)
            for i, bkt in enumerate(filtered_bucket_names):
                key = gen_object_name("filtered" + filename, i)
                conn.upload_file(OUT_DIR + filename, bkt, key, Config=config)

        log.debug("rados_filtered=%d", rados_filtered)
        assert rados_filtered == count_object_parts_in_all_buckets(False, 0)

        # Build expected stats for only the VISIBLE copies
        expected_dedup_stats = Dedup_Stats()
        rados_visible=0
        rados_visible_post_dedup=0
        split_head_objs=0
        for f in files:
            filename=f[0]
            obj_size=f[1]
            calc_expected_stats(expected_dedup_stats, obj_size, num_visible, config)
            rados_obj_count = calc_rados_obj_count(1, obj_size, config)
            split_head      = calc_split_objs_count(obj_size, num_visible, config)
            split_head_objs += split_head
            tail_count      =  ((rados_obj_count + split_head) - 1)
            rados_visible_post_dedup += (tail_count + num_visible)
            rados_visible += (rados_obj_count*num_visible)
            for i, bkt in enumerate(visible_bucket_names):
                key = gen_object_name("visible" + filename, i)
                conn.upload_file(OUT_DIR + filename, bkt, key, Config=config)

        log.debug("rados_visible=%d, split_head_objs=%d", rados_visible, split_head_objs)
        assert (rados_filtered + rados_visible) == count_object_parts_in_all_buckets(False, 0)

        if filter_mode_allow:
            # Write the allow-list (only bucket_b and bucket_c are allowed)
            write_filter_list_file(filter_file, visible_bucket_names)

            # Run dedup with allow filter
            ret = exec_dedup_with_filter(dry_run, allow_bucket_list=filter_file)
        else:
            # Write the deny-list (only bucket_a is denied)
            write_filter_list_file(filter_file, filtered_bucket_names)

            # Run dedup with deny filter
            ret = exec_dedup_with_filter(dry_run, deny_bucket_list=filter_file)

        if not dry_run:
            result = admin(['gc', 'process', '--include-all'])
            assert result[1] == 0
            actual_rados = count_object_parts_in_all_buckets(False, 0)
            log.debug("rados_filtered=%d, rados_visible_post_dedup=%d, combined=%d",
                      rados_filtered, rados_visible_post_dedup,
                      (rados_filtered + rados_visible_post_dedup))
            assert actual_rados == (rados_filtered + rados_visible_post_dedup)

        (skip_bucket, skip_sc) = read_filter_skip_stats()
        assert skip_sc     == 0
        assert skip_bucket == num_filtered
    finally:
        conns=[conn] * len(bucket_names)
        cleanup_all_buckets(bucket_names, conns)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_filter_bucket_estimate():
    disable_default_compression_via_period()
    dry_run=True
    log.info("dedup_filter_bucket_estimate: filter_mode_deny")
    dedup_filter_allow_deny_bucket_common(dry_run, filter_mode_allow=False)

    log.info("dedup_filter_bucket_estimate: filter_mode_allow")
    dedup_filter_allow_deny_bucket_common(dry_run, filter_mode_allow=True)

#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_filter_bucket_exec():
    disable_default_compression_via_period()
    dry_run=False
    log.info("dedup_filter_bucket_exec: filter_mode_deny")
    dedup_filter_allow_deny_bucket_common(dry_run, filter_mode_allow=False)

    log.info("dedup_filter_bucket_exec: filter_mode_allow")
    dedup_filter_allow_deny_bucket_common(dry_run, filter_mode_allow=True)


#-------------------------------------------------------------------------------
#                              Compression helpers
#-------------------------------------------------------------------------------

original_compression_period = None
compression_state_period    = None
compression_modified_period = False

DEFAULT_PLACEMENT = 'default-placement'
STANDARD_STORAGE_CLASS = 'STANDARD'

#-------------------------------------------------------------------------------
def _get_zone_default_placement_val(zone_name):
    """Return val dict for default-placement in zone_name."""
    result = admin(['zone', 'get', '--rgw-zone', zone_name])
    assert result[1] == 0, "zone get failed: " + result[0]
    zone = json.loads(result[0])
    for p in zone.get('placement_pools', []):
        if p.get('key') == DEFAULT_PLACEMENT:
            return p.get('val', {})
    assert False, "default-placement not found in zone config for zone %s" % zone_name


#-------------------------------------------------------------------------------
def get_zone_placement_storage_classes(zone_name):
    """Return storage_classes dict for default-placement in zone_name."""
    return _get_zone_default_placement_val(zone_name).get('storage_classes', {})


#-------------------------------------------------------------------------------
def get_placement_sc_compression(zone_name, storage_class):
    """Read compression type for a storage class on default-placement."""
    info = get_zone_placement_storage_classes(zone_name).get(storage_class, {})
    return info.get('compression_type', '')


#-------------------------------------------------------------------------------
def get_placement_compression(zone_name):
    """Read compression type on default-placement STANDARD for zone_name."""
    return get_placement_sc_compression(zone_name, STANDARD_STORAGE_CLASS)


#-------------------------------------------------------------------------------
def ensure_storage_class(storage_class):
    """Add storage_class to default-placement if not already configured.

    Returns True if the storage class was added, False if it already existed.
    """
    zone_name = get_config_zone()
    zonegroup = get_config_zonegroup()
    assert zone_name, "zone must be set in DEDUPTESTS_CONF"
    assert zonegroup, "zonegroup must be set in DEDUPTESTS_CONF"

    if storage_class in get_zone_placement_storage_classes(zone_name):
        log.info("storage class %s already configured on zone %s",
                 storage_class, zone_name)
        return False

    data_pool = get_config_data_pool()
    result = admin(['zonegroup', 'placement', 'add',
                    '--rgw-zonegroup', zonegroup,
                    '--placement-id', DEFAULT_PLACEMENT,
                    '--storage-class', storage_class])
    assert result[1] == 0, ("zonegroup placement add failed for %s: %s"
                              % (storage_class, result[0]))

    result = admin(['zone', 'placement', 'add',
                    '--rgw-zone', zone_name,
                    '--placement-id', DEFAULT_PLACEMENT,
                    '--storage-class', storage_class,
                    '--data-pool', data_pool,
                    '--compression', 'none'])
    assert result[1] == 0, ("zone placement add failed for %s: %s"
                            % (storage_class, result[0]))
    commit_period()
    wait_for_placement_storage_class(zone_name, storage_class, present=True)
    log.info("Added storage class %s to zone %s", storage_class, zone_name)
    return True


#-------------------------------------------------------------------------------
def remove_storage_class(storage_class):
    """Remove storage_class from default-placement on zone and zonegroup."""
    zone_name = get_config_zone()
    zonegroup = get_config_zonegroup()
    assert zone_name, "zone must be set in DEDUPTESTS_CONF"
    assert zonegroup, "zonegroup must be set in DEDUPTESTS_CONF"
    assert storage_class != STANDARD_STORAGE_CLASS, \
        "cannot remove STANDARD storage class"

    if storage_class not in get_zone_placement_storage_classes(zone_name):
        log.info("storage class %s not configured on zone %s, nothing to remove",
                 storage_class, zone_name)
        return

    result = admin(['zone', 'placement', 'rm',
                    '--rgw-zone', zone_name,
                    '--placement-id', DEFAULT_PLACEMENT,
                    '--storage-class', storage_class])
    assert result[1] == 0, ("zone placement rm failed for %s: %s"
                            % (storage_class, result[0]))

    result = admin(['zonegroup', 'placement', 'rm',
                    '--rgw-zonegroup', zonegroup,
                    '--placement-id', DEFAULT_PLACEMENT,
                    '--storage-class', storage_class])
    assert result[1] == 0, ("zonegroup placement rm failed for %s: %s"
                            % (storage_class, result[0]))
    commit_period()
    wait_for_placement_storage_class(zone_name, storage_class, present=False)
    log.info("Removed storage class %s from zone %s", storage_class, zone_name)


#-------------------------------------------------------------------------------
def set_placement_sc_compression(storage_class, compression_type):
    """Set compression on default-placement for one storage class."""
    zone_name = get_config_zone()
    assert zone_name, "zone must be set in DEDUPTESTS_CONF for period-based compression"

    current = normalize_compression_type(get_placement_sc_compression(zone_name, storage_class))
    target = normalize_compression_type(compression_type)
    if current == target:
        log.info("zone '%s' %s compression already '%s'",
                 zone_name, storage_class, current)
        return

    result = admin(['zone', 'placement', 'modify',
                    '--rgw-zone', zone_name,
                    '--placement-id', DEFAULT_PLACEMENT,
                    '--storage-class', storage_class,
                    '--compression', compression_type])
    assert result[1] == 0, ("Failed to set %s compression: %s"
                            % (storage_class, result[0]))
    commit_period()
    wait_for_placement_sc_compression(zone_name, storage_class, target)
    log.info("Set %s compression on zone '%s' default-placement to '%s'",
             storage_class, zone_name, compression_type)


#-------------------------------------------------------------------------------
def restore_placement_sc_compression(storage_class, compression_type):
    """Restore per-SC compression saved before a test (empty means none)."""
    target = compression_type if compression_type else 'none'
    set_placement_sc_compression(storage_class, target)


#-------------------------------------------------------------------------------
def normalize_compression_type(compression_type):
    if compression_type:
        return compression_type.lower()
    return 'none'

#-------------------------------------------------------------------------------
def wait_for_placement_sc_compression(zone_name, storage_class, expected,
                                      timeout=60, interval=0.5):
    """Poll zone config until compression matches expected after period commit."""
    expected = normalize_compression_type(expected)
    deadline = time.time() + timeout
    while time.time() < deadline:
        current = normalize_compression_type(
            get_placement_sc_compression(zone_name, storage_class))
        if current == expected:
            return
        time.sleep(interval)

    current = normalize_compression_type(
        get_placement_sc_compression(zone_name, storage_class))
    raise AssertionError(
        "compression on zone '%s' %s is '%s', expected '%s' after period commit "
        "(timeout=%ds)" % (zone_name, storage_class, current, expected, timeout))

#-------------------------------------------------------------------------------
def wait_for_placement_storage_class(zone_name, storage_class, present,
                                     timeout=60, interval=0.5):
    """Poll zone config until storage class presence matches expected after period commit."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        configured = storage_class in get_zone_placement_storage_classes(zone_name)
        if configured == present:
            return
        time.sleep(interval)

    configured = storage_class in get_zone_placement_storage_classes(zone_name)
    state = "present" if configured else "absent"
    expected_state = "present" if present else "absent"
    raise AssertionError(
        "storage class '%s' on zone '%s' is %s, expected %s after period commit "
        "(timeout=%ds)" % (storage_class, zone_name, state, expected_state, timeout))

#-------------------------------------------------------------------------------
def commit_period():
    """Publish zone/zonegroup changes to running RGW daemons without restart."""
    result = admin(['period', 'update'])
    assert result[1] == 0, "period update failed: " + result[0]
    result = admin(['period', 'commit'])
    assert result[1] == 0, "period commit failed: " + result[0]

    # realm reloader applies the new period asynchronously
    time.sleep(5)


#-------------------------------------------------------------------------------
def enable_disable_default_compression_via_period(compression_type):
    """Set compression on default-placement and apply via period update --commit.

    For multisite/realm deployments: reloads running RGW without restart.
    Requires zone name in DEDUPTESTS_CONF (see deduptests.conf.SAMPLE).
    Pass 'none' to disable compression.
    """
    global original_compression_period, compression_state_period
    global compression_modified_period

    zone_name = get_config_zone()
    assert zone_name, "zone must be set in DEDUPTESTS_CONF for period-based compression"

    current = get_placement_sc_compression(zone_name, STANDARD_STORAGE_CLASS)

    if original_compression_period is None:
        original_compression_period = current
        log.info("Saved original compression setting for zone '%s': '%s'",
                 zone_name, current)

    target = normalize_compression_type(compression_type)
    actual = normalize_compression_type(current)

    if actual == target:
        log.info("zone '%s' default-placement compression already '%s', no change needed",
                 zone_name, actual)
        compression_state_period = actual
        return

    set_placement_sc_compression(STANDARD_STORAGE_CLASS, compression_type)

    compression_state_period = target
    compression_modified_period = True
    log.info("Set compression on zone '%s' default-placement to '%s' (was '%s')",
             zone_name, compression_type, actual)


#-------------------------------------------------------------------------------
def enable_default_compression_via_period():
    enable_disable_default_compression_via_period(compression_type='zlib')

#-------------------------------------------------------------------------------
def disable_default_compression_via_period():
    enable_disable_default_compression_via_period(compression_type='none')

#-------------------------------------------------------------------------------
def restore_default_compression_via_period():
    """Restore original compression on default-placement via period update --commit."""
    global original_compression_period, compression_state_period
    global compression_modified_period

    if not compression_modified_period:
        return

    if original_compression_period is None:
        return

    log.info("Teardown: Restore original compression setting")

    zone_name = get_config_zone()
    assert zone_name, "zone must be set in DEDUPTESTS_CONF for period-based compression"

    restore = normalize_compression_type(original_compression_period)
    current = compression_state_period if compression_state_period else 'none'

    if current == restore:
        log.info("Compression on zone '%s' already at original value '%s', no restore needed",
                 zone_name, restore)
        return

    set_placement_sc_compression(STANDARD_STORAGE_CLASS, restore)
    compression_state_period = restore
    log.info("Restored compression on zone '%s' default-placement to '%s'",
             zone_name, restore)

#-------------------------------------------------------------------------------
def post_dedup_count(num_objs, num_copies, rados_count_before, split_head_count):
    head_count = num_objs * num_copies
    tail_count = rados_count_before - head_count
    assert tail_count % num_copies == 0, (
        "tail_count=%d not divisible by num_copies=%d "
        "(rados_before=%d, head_count=%d, num_objs=%d)" %
        (tail_count, num_copies, rados_count_before, head_count, num_objs))

    log.info("num_objs=%d, num_copies=%d, split=%d, head_count=%d, tail_count=%d",
             num_objs, num_copies, split_head_count, head_count, tail_count)

    return head_count + tail_count // num_copies + split_head_count


#-------------------------------------------------------------------------------
def _dedup_mode_switch_test(start_compressed):
    """Upload objects in one compression mode, switch, upload again, dedup and vice versa.

    start_compressed=False: upload uncompressed first, switch to compressed.
        After dedup all objects should be compressed.
    start_compressed=True:  upload compressed first, switch to uncompressed.
        After dedup all objects should be uncompressed.

    We verify:
      1) Pre-dedup compression state per bucket.
      2) All stat counters match expected values.
      3) RADOS object count drops after dedup.
      4) Post-dedup: every object in both buckets matches the final mode.
      5) Every S3 object is still readable and matches the original file.
      6) After deleting all objects + GC the pool is empty.
    """
    prepare_test()
    config = default_config
    num_copies = 2
    files = []
    sizes = [129*KB, 2*MB+3*KB, 7*MB, 11*MB, 13*MB, 16*MB, 17*MB, 32*MB, 67*MB]
    conn = get_single_connection()
    bucket_names = get_buckets(num_copies)
    created_buckets = []

    try:
        for size in sizes:
            # Make sure obj will be eligible for dedup even if was compressed
            # multipart_threshold is safe since checked before upload/compress
            assert size/2 >= DEDUP_MIN_OBJ_SIZE
            gen_files_fixed_copies(files, 1, size, num_copies)

        if start_compressed:
            first_mode_label = "compressed"
            final_mode_label = "uncompressed"
            enable_default_compression_via_period()
        else:
            first_mode_label = "uncompressed"
            final_mode_label = "compressed"
            disable_default_compression_via_period()

        # phase 1: upload to bucket[0] in the starting mode
        idx = 0
        conn.create_bucket(Bucket=bucket_names[idx])
        created_buckets.append(bucket_names[idx])
        upload_to_bucket(conn, bucket_names[idx], files, config, idx)
        log.info("Phase 1: uploaded %d files to %s (%s)",
                 len(files), bucket_names[idx], first_mode_label)

        rados_bucket0 = count_object_parts_in_all_buckets(True)
        log.info("RADOS object count bucket[0]: %d", rados_bucket0)

        # switch compression mode
        if start_compressed:
            disable_default_compression_via_period()
        else:
            enable_default_compression_via_period()

        # phase 2: upload identical objects to bucket[1] in the new mode
        idx = 1
        conn.create_bucket(Bucket=bucket_names[idx])
        created_buckets.append(bucket_names[idx])
        upload_to_bucket(conn, bucket_names[idx], files, config, idx)
        log.info("Phase 2: uploaded %d files to %s (%s)",
                 len(files), bucket_names[idx], final_mode_label)

        # pre-dedup: verify compression attrs
        assert_bucket_compression(bucket_names[0], files, 0,
                                  start_compressed, "PRE-DEDUP")
        assert_bucket_compression(bucket_names[1], files, 1,
                                  not start_compressed, "PRE-DEDUP")

        rados_bucket0_and_bucket1 = count_object_parts_in_all_buckets(True)
        rados_bucket1 = rados_bucket0_and_bucket1 - rados_bucket0
        log.info("RADOS object count bucket[1]: %d", rados_bucket1)

        # build expected stats
        expected_stats = Dedup_Stats()
        split_head_objs = 0
        for f in files:
            obj_size = f[1]
            split_head_objs += calc_split_objs_count(obj_size, num_copies, config)
            calc_expected_stats(expected_stats, obj_size, num_copies, config)
            on_disk = calc_on_disk_byte_size(obj_size)
            # exactly one copy per file is compressed
            expected_stats.compressed_objs += 1
            expected_stats.compressed_bytes += on_disk
            if on_disk >= DEDUP_MIN_OBJ_SIZE:
                # SRC matches current placement; TGT is in the old mode
                if start_compressed:
                    expected_stats.clear_compression_on_tgt += 1
                else:
                    expected_stats.set_compression_on_tgt += 1

        num_files = len(files)

        # Bucket[0] is uploaded first (will become TGT).
        # Bucket[1] holds the SRC copy (matches final placement compression in
        #           mode-switch tests)
        # TGT tail objects are removed; SRC tails remain.
        src_bucket_count = rados_bucket1 + split_head_objs
        expected_rados_count = src_bucket_count + num_files

        ret = exec_dedup_internal(expected_stats, dry_run=False, max_dedup_time=300)
        actual_stats = ret[1]

        if actual_stats != expected_stats:
            print_dedup_stats_diff(actual_stats, expected_stats)
            assert False, "Mode-switch dedup stat counter mismatch (see log above)"

        rados_count_after = count_object_parts_in_all_buckets(True)
        log.info("RADOS object count after dedup: %d (expected=%d)",
                 rados_count_after, expected_rados_count)
        assert rados_count_after == expected_rados_count, \
            ("Bad RADOS object count: before=%d, expected=%d, after=%d "
             "(rados_bucket0=%d)" %
             (rados_bucket0_and_bucket1, expected_rados_count, rados_count_after,
              rados_bucket0))

        # post-dedup: all objects in both buckets should match the final mode
        final_compressed = not start_compressed
        for idx, bkt in enumerate(bucket_names):
            assert_bucket_compression(bkt, files, idx, final_compressed, "POST-DEDUP")

        # verify all objects are still readable
        conns=[conn] * len(bucket_names)
        verify_objects_multi(files, conns, bucket_names, 0, config, True)
        log.info("All objects verified after mode-switch dedup "
                 "(%s -> %s)", first_mode_label, final_mode_label)
    finally:
        restore_default_compression_via_period()
        conns=[conn] * len(created_buckets)
        cleanup_all_buckets(created_buckets, conns)

#-------------------------------------------------------------------------------
def is_object_compressed(bucket_name, object_key):
    """Check if an S3 object has RGW_ATTR_COMPRESSION set.

    Uses radosgw-admin object stat with latin-1 decoding because the
    output may contain binary attribute data that is not valid UTF-8.
    """
    cluster=get_config_cluster()
    cmd = [test_path + 'test-rgw-call.sh', 'call_rgw_admin', cluster,
           'object', 'stat', '--bucket', bucket_name,
           '--object', object_key]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE)
    raw = proc.communicate()[0]
    assert proc.returncode == 0, \
        "object stat failed for %s/%s (rc=%d)" % (bucket_name, object_key, proc.returncode)
    text = raw.decode('latin-1')
    obj_info = json.loads(text)
    comp_type = obj_info.get('compression', {}).get('compression_type', '')
    return bool(comp_type)


#-------------------------------------------------------------------------------
def count_compression_attr(bucket_name, files, idx=0):
    """Count compressed vs uncompressed objects in a bucket.

    Checks one copy per file (index 0).
    Returns (compressed_count, uncompressed_count).
    """
    compressed = 0
    uncompressed = 0
    for f in files:
        filename = f[0]
        key = gen_object_name(filename, idx)
        if is_object_compressed(bucket_name, key):
            compressed += 1
        else:
            uncompressed += 1
    return (compressed, uncompressed)


#-------------------------------------------------------------------------------
def assert_bucket_compression(bucket_name, files, idx, expect_compressed, tag):
    """Count, log, and assert compression state for one bucket."""
    c, u = count_compression_attr(bucket_name, files, idx)
    log.info("%s %s: compressed=%d, uncompressed=%d", tag, bucket_name, c, u)
    n = len(files)
    if expect_compressed:
        assert c == n and u == 0, \
            "%s %s should be all compressed: c=%d, u=%d" % (tag, bucket_name, c, u)
    else:
        assert u == n and c == 0, \
            "%s %s should be all uncompressed: c=%d, u=%d" % (tag, bucket_name, c, u)


#-------------------------------------------------------------------------------
def create_bucket_with_placement(conn, bucket_name, placement_id=DEFAULT_PLACEMENT,
                                 storage_class=None):
    """Create a bucket bound to placement_id and optional storage class."""
    sc = storage_class or STANDARD_STORAGE_CLASS
    if placement_id == DEFAULT_PLACEMENT and sc == STANDARD_STORAGE_CLASS:
        conn.create_bucket(Bucket=bucket_name)
        log.info("created bucket %s on %s/%s", bucket_name, placement_id, sc)
        return

    zonegroup = get_config_zonegroup()
    assert zonegroup, "zonegroup must be set in DEDUPTESTS_CONF"
    location = '%s:%s' % (zonegroup, placement_id)
    params = {
        'Bucket': bucket_name,
        'CreateBucketConfiguration': {'LocationConstraint': location},
    }

    handler = None
    if sc != STANDARD_STORAGE_CLASS:
        def add_storage_class_header(request, **kwargs):
            request.headers['x-amz-storage-class'] = sc
        handler = add_storage_class_header
        conn.meta.events.register('before-sign.s3.CreateBucket', handler)
    try:
        conn.create_bucket(**params)
        log.info("created bucket %s on %s/%s", bucket_name, placement_id, sc)
    finally:
        if handler:
            conn.meta.events.unregister('before-sign.s3.CreateBucket', handler)


#-------------------------------------------------------------------------------
def upload_to_bucket(conn, bucket_name, files, config, idx=0):
    """Upload all files (one copy each) to a single bucket."""
    for f in files:
        filename = f[0]
        key = gen_object_name(filename, idx)
        conn.upload_file(OUT_DIR + filename, bucket_name, key, Config=config)
        log.debug("uploaded %s -> %s/%s", filename, bucket_name, key)

#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_placement_compression_cache_per_storage_class():
    """Per-SC placement compression cache (rule.to_str(), not placement name alone).

    - Startup:
       Set compression-mode on SC1=STANDARD to none on default-placement.
       Set compression-mode on SC2=LUKEWARM to zlib on default-placement.
    - Upload one copy per SC
    - Flip compression (SC1 none->zlib, SC2 zlib->none)
    - Upload a second copy per SC
    - Run dedup
    - Verify that after dedup SC1 copies are all compressed
             and SC2 copies all uncompressed.
    - Return system to initial state
    """
    sc1 = STANDARD_STORAGE_CLASS
    sc2 = 'LUKEWARM'
    prepare_test()
    config = default_config
    num_copies = 2
    files = []
    sizes = [127*KB, 2*MB+3*KB, 7*MB, 11*MB, 13*MB, 16*MB]
    for idx, size in enumerate(sizes):
        gen_files_fixed_copies(files, 1, size, num_copies)

    conn = get_single_connection()
    bucket_sc1 = gen_bucket_name()
    bucket_sc2 = gen_bucket_name()
    created_buckets = []
    zone_name = get_config_zone()
    assert zone_name, "zone must be set in DEDUPTESTS_CONF for period-based compression"
    orig_sc1_compression = get_placement_sc_compression(zone_name, sc1)
    orig_sc2_compression = None
    added_sc2 = False

    try:
        added_sc2 = ensure_storage_class(sc2)
        if not added_sc2:
            orig_sc2_compression = get_placement_sc_compression(zone_name, sc2)

        set_placement_sc_compression(sc1, 'none')
        set_placement_sc_compression(sc2, 'zlib')

        create_bucket_with_placement(conn, bucket_sc1, DEFAULT_PLACEMENT, sc1)
        created_buckets.append(bucket_sc1)
        create_bucket_with_placement(conn, bucket_sc2, DEFAULT_PLACEMENT, sc2)
        created_buckets.append(bucket_sc2)

        upload_to_bucket(conn, bucket_sc1, files, config, 0)
        upload_to_bucket(conn, bucket_sc2, files, config, 0)

        set_placement_sc_compression(sc1, 'zlib')
        set_placement_sc_compression(sc2, 'none')

        upload_to_bucket(conn, bucket_sc1, files, config, 1)
        upload_to_bucket(conn, bucket_sc2, files, config, 1)

        assert_bucket_compression(bucket_sc1, files, 0, False, "PRE-DEDUP-SC1")
        assert_bucket_compression(bucket_sc1, files, 1, True,  "PRE-DEDUP-SC1")
        assert_bucket_compression(bucket_sc2, files, 0, True,  "PRE-DEDUP-SC2")
        assert_bucket_compression(bucket_sc2, files, 1, False, "PRE-DEDUP-SC2")

        expected_stats = Dedup_Stats()
        split_head_objs = 0
        for obj_size in sizes:
            split_head_objs += calc_split_objs_count(obj_size, num_copies, config)
            calc_expected_stats(expected_stats, obj_size, num_copies, config)
            calc_expected_stats(expected_stats, obj_size, num_copies, config)
            on_disk = calc_on_disk_byte_size(obj_size)
            expected_stats.compressed_objs += 2
            expected_stats.compressed_bytes += (on_disk * 2)
            if on_disk >= DEDUP_MIN_OBJ_SIZE:
                expected_stats.set_compression_on_tgt += 1
                expected_stats.clear_compression_on_tgt += 1

        expected_stats.non_default_storage_class_objs_bytes = expected_stats.size_before_dedup/2
        ret = exec_dedup_internal(expected_stats, dry_run=False, max_dedup_time=300)
        actual_stats = ret[1]
        if actual_stats != expected_stats:
            print_dedup_stats_diff(actual_stats, expected_stats)
            assert False, "placement compression cache dedup stat mismatch"

        assert_bucket_compression(bucket_sc1, files, 0, True,  "POST-DEDUP-SC1")
        assert_bucket_compression(bucket_sc1, files, 1, True,  "POST-DEDUP-SC1")
        assert_bucket_compression(bucket_sc2, files, 0, False, "POST-DEDUP-SC2")
        assert_bucket_compression(bucket_sc2, files, 1, False, "POST-DEDUP-SC2")

        log.info("verify_objects(bucket_sc1, files..)")
        verify_objects(bucket_sc1, files, conn, 0, default_config, True)
        log.info("verify_objects(bucket_sc2, files..)")
        verify_objects(bucket_sc2, files, conn, 0, default_config, True)
    finally:
        cleanup_all_buckets(created_buckets, [conn, conn])
        restore_placement_sc_compression(sc1, orig_sc1_compression)
        if added_sc2:
            remove_storage_class(sc2)
        elif orig_sc2_compression is not None:
            restore_placement_sc_compression(sc2, orig_sc2_compression)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_uncompressed_to_compressed():
    """Dedup with mode switch: uncompressed -> compressed.

    Upload objects without compression, switch to compressed mode, upload
    identical copies. After dedup every object should be compressed
    (matching the current placement setting).
    """
    _dedup_mode_switch_test(start_compressed=False)



#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_compressed_md5_collision_large():
    """BLAKE3 rejects MD5 collisions on large compressed objects (random padding)."""
    _md5_collision_test(compressibility=COMPRESS_NEVER, compressed=True)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_compressed_md5_collision_mixed():
    """BLAKE3 rejects MD5 collisions on large partially-compressible objects."""
    _md5_collision_test(compressibility=COMPRESS_ALTERNATE, compressed=True)


#-------------------------------------------------------------------------------
def _dedup_inc_shared_manifest_test(start_compressed):
    """Incremental dedup proving shared_manifest SRC trumps compression match.

    Phase 1: upload identical objects to bucket[0] and bucket[1] in the
        starting mode, run dedup. The SRC gets shared_manifest.
    Phase 2: switch compression mode, upload same objects to bucket[2] in
        the new mode, run dedup again. Even though bucket[2] now matches
        the current placement, the existing SRC keeps its shared_manifest
        priority and is NOT replaced.

    Post-dedup: all objects in all 3 buckets have the starting mode's
    compression state (the SRC's mode from cycle 1 wins).
    """
    prepare_test()
    config = default_config
    num_copies = 2
    verify_copies = num_copies + 1
    files = []
    sizes = [129*KB, 2*MB+3*KB, 7*MB, 11*MB, 13*MB, 16*MB, 17*MB, 32*MB, 67*MB]
    for size in sizes:
        # Make sure obj will be eligible for dedup even if was compressed
        # multipart_threshold is safe since checked before upload/compress
        assert size/2 >= DEDUP_MIN_OBJ_SIZE
        gen_files_fixed_copies(files, 1, size, verify_copies)

    num_files = len(files)
    conn = get_single_connection()
    bucket_names = get_buckets(3)

    if start_compressed:
        first_mode_label = "compressed"
        final_mode_label = "uncompressed"
        enable_default_compression_via_period()
    else:
        first_mode_label = "uncompressed"
        final_mode_label = "compressed"
        disable_default_compression_via_period()

    created_buckets = []
    try:
        # -- phase 1: two buckets in starting mode, first dedup ---------------
        for idx in range(2):
            conn.create_bucket(Bucket=bucket_names[idx])
            created_buckets.append(bucket_names[idx])
            upload_to_bucket(conn, bucket_names[idx], files, config, idx)

        log.info("Phase 1: uploaded %d files to %s and %s (%s)",
                 num_files, bucket_names[0], bucket_names[1], first_mode_label)

        # pre-dedup-1: verify starting compression state
        for idx in range(2):
            assert_bucket_compression(bucket_names[idx], files, idx, start_compressed,
                                      "PRE-DEDUP-1")

        rados_before_1 = count_object_parts_in_all_buckets(True)
        log.info("RADOS count before dedup-1: %d", rados_before_1)

        # build expected stats for cycle 1
        expected_1 = Dedup_Stats()
        split_head_1 = 0
        num_dedupable = 0
        for f in files:
            obj_size = f[1]
            split_head_1 += calc_split_objs_count(obj_size, num_copies, config)
            calc_expected_stats(expected_1, obj_size, num_copies, config)
            on_disk = calc_on_disk_byte_size(obj_size)
            if on_disk >= DEDUP_MIN_OBJ_SIZE:
                num_dedupable += 1
            if start_compressed:
                expected_1.compressed_objs += num_copies
                expected_1.compressed_bytes += (on_disk * num_copies)

        if start_compressed:
            expected_1.deduped_compressed_objects = expected_1.deduped_obj

        expected_rados_1 = post_dedup_count(num_files, num_copies, rados_before_1,
                                            split_head_1)

        ret = exec_dedup_internal(expected_1, dry_run=False, max_dedup_time=300)
        actual_1 = ret[1]
        if actual_1 != expected_1:
            print_dedup_stats_diff(actual_1, expected_1)
            assert False, "Cycle 1 stat counter mismatch"

        rados_after_1 = count_object_parts_in_all_buckets(True)
        log.info("RADOS count after dedup-1: %d (expected=%d)",
                 rados_after_1, expected_rados_1)
        assert rados_after_1 == expected_rados_1, \
            ("Cycle 1 RADOS count: before=%d, expected=%d, after=%d" %
             (rados_before_1, expected_rados_1, rados_after_1))

        # -- phase 2: switch mode, add bucket[2], second dedup ----------------
        if start_compressed:
            disable_default_compression_via_period()
        else:
            enable_default_compression_via_period()

        idx = 2
        conn.create_bucket(Bucket=bucket_names[idx])
        created_buckets.append(bucket_names[idx])
        upload_to_bucket(conn, bucket_names[idx], files, config, idx)
        log.info("Phase 2: uploaded %d files to %s (%s)",
                 num_files, bucket_names[idx], final_mode_label)

        # pre-dedup-2: verify bucket[2] is in the new mode
        assert_bucket_compression(bucket_names[idx], files, idx,
                                  not start_compressed, "PRE-DEDUP-2")

        rados_before_2 = count_object_parts_in_all_buckets(True)
        log.info("RADOS count before dedup-2: %d", rados_before_2)

        # build expected stats for cycle 2 (incremental)
        expected_2 = Dedup_Stats()
        split_head_2 = 0
        for f in files:
            obj_size = f[1]
            on_disk = calc_on_disk_byte_size(obj_size)
            if on_disk < DEDUP_MIN_OBJ_SIZE:
                expected_2.skip_too_small += 3
                expected_2.skip_too_small_bytes += (on_disk * 3)
                expected_2.size_before_dedup += (on_disk * 3)
                continue

            expected_2.size_before_dedup += (on_disk * 3)
            expected_2.total_processed_objects += 3

            # cycle-1 TGT has shared_manifest -> skipped before compression
            # check, so only 2 objects reach the compression counter
            if start_compressed:
                # SRC (compressed) counted, bucket[2] (uncompressed) not
                expected_2.compressed_objs += 1
                expected_2.compressed_bytes += on_disk
            else:
                # SRC (uncompressed) not counted, bucket[2] (compressed) counted
                expected_2.compressed_objs += 1
                expected_2.compressed_bytes += on_disk

            # cycle-1 TGT now has shared_manifest -> skipped
            expected_2.skip_shared_manifest += 1
            # cycle-1 SRC is the source record -> skipped
            expected_2.skip_src_record += 1

            # bucket[2] is the only new TGT
            expected_2.unique_obj += 1
            expected_2.duplicate_obj += 2
            expected_2.deduped_obj += 1
            deduped_obj_bytes = calc_dedupable_space(on_disk, config)
            expected_2.deduped_obj_bytes += deduped_obj_bytes
            deduped_block_bytes = ((deduped_obj_bytes + BLOCK_SIZE - 1) // BLOCK_SIZE) * BLOCK_SIZE
            # inc_counters called twice per file in STEP_BUILD_TABLE (3 copies)
            expected_2.dedup_bytes_estimate += (deduped_block_bytes * 2)

            # only SRC has valid hash (TGT with shared_manifest skipped
            # before hash check); bucket[2] needs hash calculation
            expected_2.valid_hash += 1
            expected_2.invalid_hash += 1
            expected_2.set_hash += 1

            # split-head: only the new TGT (bucket[2]) may need split
            split_head_2 += calc_split_objs_count(obj_size, 2, config)

            if start_compressed:
                expected_2.set_compression_on_tgt += 1
            else:
                expected_2.clear_compression_on_tgt += 1

        # After cycle 2, bucket[2]'s duplicate tails are removed leaving only
        #       only head-objects (1 per object) behind
        expected_rados_2 = rados_after_1 + num_files

        ret = exec_dedup_internal(expected_2, dry_run=False, max_dedup_time=300)
        actual_2 = ret[1]
        if actual_2 != expected_2:
            print_dedup_stats_diff(actual_2, expected_2)
            assert False, "Cycle 2 stat counter mismatch"

        rados_after_2 = count_object_parts_in_all_buckets(True)
        log.info("RADOS count after dedup-2: %d (expected=%d)",
                 rados_after_2, expected_rados_2)
        assert rados_after_2 == expected_rados_2, \
            ("Cycle 2 RADOS count: before=%d, expected=%d, after=%d"
             % (rados_before_2, expected_rados_2, rados_after_2))

        # post-dedup-2: all objects should match the STARTING mode
        # (shared_manifest SRC wins over compression-match)
        for idx, bkt in enumerate(bucket_names):
            assert_bucket_compression(bkt, files, idx, start_compressed, "POST-DEDUP-2")

        # verify all objects readable
        conns=[conn] * len(bucket_names)
        verify_objects_multi(files, conns, bucket_names, 0, config, True)
        log.info("All objects verified after incremental shared_manifest test "
                 "(start=%s)", first_mode_label)
    finally:
        restore_default_compression_via_period()
        conns=[conn] * len(created_buckets)
        cleanup_all_buckets(created_buckets, conns)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_inc_compressed_shared_manifest():
    """Incremental dedup: start compressed, switch to uncompressed.
    shared_manifest SRC keeps all objects compressed."""
    _dedup_inc_shared_manifest_test(start_compressed=True)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_inc_uncompressed_shared_manifest():
    """Incremental dedup: start uncompressed, switch to compressed.
    shared_manifest SRC keeps all objects uncompressed."""
    _dedup_inc_shared_manifest_test(start_compressed=False)


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_compressed_to_uncompressed():
    """Dedup with mode switch: compressed -> uncompressed.

    Upload objects with compression enabled, switch to uncompressed mode,
    upload identical copies. After dedup every object should be uncompressed
    (matching the current placement setting).
    """
    _dedup_mode_switch_test(start_compressed=True)


#-------------------------------------------------------------------------------
NUM_PERIOD_COMMIT_CYCLES = 12

@pytest.mark.basic_test
def test_period_commit_cycling_s3_ops():
    """Repeated period commit with S3 only (no dedup admin).

    Each cycle toggles default-placement compression (zone placement modify +
    period update/commit), then create_bucket, upload, download, delete.
    Use this to see whether realm-reloader / notify-110 / frontend-paused
    issues are general RGW period-commit behavior vs dedup-specific.

    After a failure, check radosgw logs, e.g.:
      grep -a 'frontend pause\\|frontend unpaused' .../radosgw.8101.log | tail -20
    """

    # Debug-only test; enable by removing the skip.
    #pytest.skip("debug-only test; enable manually when needed")

    prepare_test()
    conn = get_single_connection()
    config = default_config

    files = []
    sizes = [127*KB, 2*MB+3*KB, 7*MB, 11*MB, 13*MB, 16*MB, 17*MB, 32*MB, 67*MB]
    for size in sizes:
        gen_files_fixed_copies(files, 1, size, 1)

    filename = files[0][0]
    src_path = OUT_DIR + filename

    disable_default_compression_via_period()
    created_buckets = []

    try:
        for cycle in range(NUM_PERIOD_COMMIT_CYCLES):
            log.info("=== period commit cycle %d/%d ===",
                     cycle + 1, NUM_PERIOD_COMMIT_CYCLES)

            if cycle % 2 == 0:
                enable_default_compression_via_period()
            else:
                disable_default_compression_via_period()

            bucket_name = gen_bucket_name()
            conn.create_bucket(Bucket=bucket_name)
            created_buckets.append(bucket_name)
            upload_to_bucket(conn, bucket_name, files, config)
            dedup_stats = Dedup_Stats()
            exec_dedup_internal(dedup_stats, dry_run=True, max_dedup_time=300)

        log.info("completed %d period commit + S3 cycles (no dedup)",
                 NUM_PERIOD_COMMIT_CYCLES)
    finally:
        if created_buckets:
            cleanup_all_buckets(created_buckets, [conn] * len(created_buckets))
        else:
            cleanup_local()


#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_compression_sanity():
    """Sanity: upload one object with compression enabled, stop.
    Manually verify RGW_ATTR_COMPRESSION is set on the object head."""

    # Debug-only test; enable by removing the skip.
    pytest.skip("debug-only test; enable manually when needed")

    prepare_test()
    enable_default_compression_via_period()
    bucket_name = "compression-sanity"
    obj_key = "compression_sanity_obj"
    filename="compression_sanity_file"
    size=1024*MB
    conn = get_single_connection()
    try:
        conn.create_bucket(Bucket=bucket_name)
        # ~50% compressible: alternate 256KB random / 256KB repeating chunks
        with open(OUT_DIR + filename, 'wb') as f:
            written = 0
            compressible = False
            while written < size:
                chunk_len = min(256 * KB, size - written)
                if compressible:
                    f.write(b"ABCDEFGHIJKLMNOP" * (chunk_len // 16))
                else:
                    f.write(os.urandom(chunk_len))

                written += chunk_len
                compressible = not compressible

        conn.upload_file(OUT_DIR + filename, bucket_name, obj_key,
                         Config=default_config)
        ret=get_actual_compressed_sizes(size, 1, True)
        obj_count_compressed = ret[0]
        size_compressed = ret[1]
        conn.delete_object(Bucket=bucket_name, Key=obj_key)
        result = admin(['gc', 'process', '--include-all'])
        assert result[1] == 0
        assert count_object_parts_in_all_buckets(False, 0) == 0

        disable_default_compression_via_period()
        conn.upload_file(OUT_DIR + filename, bucket_name, obj_key + "UC",
                         Config=default_config)
        ret=get_actual_compressed_sizes(size, 1, True)
        obj_count_uncompressed = ret[0]
        size_uncompressed = ret[1]
        log.info("original_size=%d, size_compressed=%d, size_uncompressed=%d"
                 "obj_count_compressed=%d, obj_count_compressed=%d",
                 size, size_compressed, size_uncompressed,
                 obj_count_compressed, obj_count_uncompressed)
        ratio = obj_count_compressed / obj_count_uncompressed
        assert ratio > 0.45 # ~50% compressible
        ratio = size_compressed / size_uncompressed
        assert ratio > 0.45 # ~50% compressible
    finally:
        log.info("Uploaded %s to %s -- check RGW_ATTR_COMPRESSION manually",
                 obj_key, bucket_name)
        cleanup(bucket_name, conn)

#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_many_buckets():
    """Regression: dedup must not crash on multi-page listing of buckets.
    The default page size for meta_list_keys_next() is 1000.
    Make sure dedup can handle more than a single page
    """

    num_test_buckets = 1500
    bucket_names = []

    # raise per-user bucket limit (default is 1000) to allow 1500 buckets
    access_key = get_access_key()
    result = admin(['user', 'info', '--access-key', access_key])
    assert result[1] == 0
    info = json.loads(result[0])
    uid = info['user_id']
    tenant = info.get('tenant', '')
    if tenant:
        uid = tenant + '$' + uid

    orig_max_buckets = info['max_buckets']
    log.info("orig_max_buckets=%d, setting unlimited max-buckets", orig_max_buckets)
    # max_buckets < 0 means unlimited; 0 means disabled (see #82622 / PR #73449)
    result = admin(['user', 'modify', '--uid', uid, '--max-buckets', '-1'])
    assert result[1] == 0, "failed to set unlimited max-buckets"
    try:
        conn = get_single_connection()
        log.info("creating %d empty buckets to trigger multi-page listing",
                 num_test_buckets)
        start_time = time.perf_counter()
        for i in range(num_test_buckets):
            name = gen_bucket_name()
            log.debug("conn.create_bucket(%s)", name)
            conn.create_bucket(Bucket=name)
            bucket_names.append(name)

        log.info("mb total time=%d(sec) for %d buckets",
                 time.perf_counter() - start_time, len(bucket_names))
        result = dedup_admin('estimate')
        assert result[1] == 0

        max_time = 5 * 60
        elapsed = 0
        while elapsed < max_time:
            time.sleep(3)
            elapsed += 3
            result = dedup_admin('stats')
            assert result[1] == 0, "RGW crashed or became unresponsive (segfault in collect_all_buckets_stats?)"
            jstats = json.loads(result[0])
            if jstats['completed']:
                log.info("dedup estimate completed in %d seconds", elapsed)
                break
        else:
            assert False, "dedup estimate did not complete within %d seconds" % max_time

        # verify RGW is still alive after estimate (would fail if process segfaulted)
        response = conn.list_buckets()
        assert 'Buckets' in response, "RGW not responding after estimate — possible crash"
        log.info("RGW is alive after multi-page bucket estimate, listed %d buckets",
                 len(response['Buckets']))

        # verify dedup_bg thread is still running (segfault kills the thread)
        pgrep_out, rc = bash(['pgrep', '-x', 'radosgw'])
        assert rc == 0, "radosgw process not found — likely crashed"
        for pid in pgrep_out.strip().split('\n'):
            ps_out, _ = bash(['ps', '-T', '-p', pid])
            assert 'dedup_bg' in ps_out, \
                "dedup_bg thread not found in radosgw pid %s — thread died (segfault?)" % pid

        log.info("dedup_bg thread is alive in all radosgw processes")
    finally:
        log.info("calling conn.delete_bucket() for %d buckets (can be slow)",
                 len(bucket_names))
        start_time = time.perf_counter()
        for name in bucket_names:
            conn.delete_bucket(Bucket=name)

        log.info("delete_bucket() total time=%d(sec) for %d buckets",
                 time.perf_counter() - start_time, len(bucket_names))

        log.info("restore orig_max_buckets=%d", orig_max_buckets)
        admin(['user', 'modify', '--uid', uid,
               '--max-buckets', str(orig_max_buckets)])

#-------------------------------------------------------------------------------
def collect_object_mtimes(conn, bucket_name, files):
    """Return LastModified per S3 key for all copies in files."""
    mtimes = {}

    for f in files:
        filename = f[0]
        num_copies = f[2]
        for i in range(num_copies):
            key = gen_object_name(filename, i)
            resp = conn.head_object(Bucket=bucket_name, Key=key)
            mtimes[key] = resp['LastModified']
            log.debug("collect_object_mtimes: %s/%s mtime=%s",
                      bucket_name, key, mtimes[key])

    return mtimes

#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_maintain_mtime():
    prepare_test()
    bucket_name = gen_bucket_name()
    conn = get_single_connection()
    config = default_config
    files = []
    for size in (1*MB, 7*MB, 16*MB):
        gen_files_fixed_copies(files, 1, size, 2)

    try:
        conn.create_bucket(Bucket=bucket_name)
        indices = [0] * len(files)
        ret = upload_objects(bucket_name, files, indices, conn, config, True)
        dedup_stats = ret[1]
        mtimes_before = collect_object_mtimes(conn, bucket_name, files)
        time.sleep(10)
        exec_dedup(dedup_stats, dry_run=False)
        mtimes_after = collect_object_mtimes(conn, bucket_name, files)

        success=True
        for key, mtime_before in mtimes_before.items():
            assert key in mtimes_after
            if mtimes_after[key] != mtime_before:
                log.warning("mtime changed for %s: before=%s, after=%s",
                            key, mtime_before, mtimes_after[key])
                success=False

        assert success

    finally:
        cleanup(bucket_name, conn)

#-------------------------------------------------------------------------------
@pytest.mark.basic_test
def test_dedup_gen_files():
    # local file generator for an s5cmd sync; enable by removing the skip.
    pytest.skip("debug-only test; enable manually when needed")

    min_size=2*KB
    max_size=4*KB
    num_files=1024*KB
    files = []

    if not os.path.isdir(OUT_DIR):
        log.info("os.mkdir(%s)", OUT_DIR)
        os.mkdir(OUT_DIR)

    gen_files_in_range_single_copy(files, num_files, min_size, max_size)

