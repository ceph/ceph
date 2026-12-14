#!/usr/bin/env python3
"""
Write to zone 1 while its gateway is reloaded, restarted, resharded and
stopped, then check that no write was lost or left half done and that zone 2
has the same objects. --set picks the buckets: plain, or versioned (a
versioned and a suspended bucket). Started by run.sh. see README.md.
"""

import argparse
import json
import os
import random
import signal
import subprocess
import threading
import time
from collections import Counter

import boto3
import botocore
from botocore.config import Config

BUILD = os.environ.get('BUILD', os.getcwd())
ZONE1, ZONE2 = 'http://localhost:8101', 'http://localhost:8201'
ACCESS_KEY, SECRET_KEY = '0987654321', 'crayon'   # created by test-rgw-multisite.sh
GATEWAY_LOG = f'{BUILD}/run/c1/out/radosgw.8101.log'
GATEWAY_PID = f'{BUILD}/run/c1/out/radosgw.8101.pid'
OSD_LOG = f'{BUILD}/run/c1/out/osd.0.log'
GATEWAY_ENV = os.environ.get('GATEWAY_ENV', '')
SLOW = os.environ.get('SLOW_BUILD') == '1'
TIMEOUT = 300 if SLOW else 120
KEYS = 20   # few keys, so requests on the same object overlap

failures = []


def log(*args):
    print(time.strftime('%H:%M:%S'), *args, flush=True)


def fail(msg):
    log(f'  FAIL: {msg}')
    failures.append(msg)


def run(cmd, timeout=900):
    r = subprocess.run(cmd, shell=True, cwd=BUILD, capture_output=True,
                       text=True, errors='replace', timeout=timeout)
    return r.returncode, r.stdout, r.stderr


def admin(zone, args, timeout=900):
    _, out, _ = run(f'../src/mrun {zone} radosgw-admin {args}', timeout)
    return out


def s3(url, timeout=120):
    return boto3.client('s3', endpoint_url=url, region_name='zg1',
                        aws_access_key_id=ACCESS_KEY, aws_secret_access_key=SECRET_KEY,
                        config=Config(s3={'addressing_style': 'path'},
                                      read_timeout=timeout, connect_timeout=10,
                                      retries={'max_attempts': 2, 'mode': 'standard'}))


def gateway_pid():
    try:
        pid = int(open(GATEWAY_PID).read())
        os.kill(pid, 0)
        return pid
    except (OSError, ValueError):
        return None


def start_gateway(zone='c1', port=8101, env=GATEWAY_ENV):
    rc, _, err = run(f'{env} ../src/mrgw.sh {zone} {port} 0 --debug-rgw=10 --debug-ms=0 '
                     f'--rgw-graceful-stop=true --rgw-exit-timeout-secs=600', TIMEOUT)
    if rc != 0:
        raise RuntimeError(f'could not start the {zone} gateway: {err[-300:]}')
    deadline = time.time() + TIMEOUT
    while time.time() < deadline:
        try:
            s3(f'http://localhost:{port}', 5).list_buckets()
            return
        except Exception:
            time.sleep(1)
    raise RuntimeError(f'{zone} gateway did not answer within {TIMEOUT}s')


def stop_gateway():
    """returns (seconds taken, exited by itself)"""
    pid = gateway_pid()
    if not pid:
        return 0, True
    start = time.time()
    os.kill(pid, signal.SIGTERM)
    while time.time() - start < TIMEOUT:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return time.time() - start, True
        time.sleep(0.2)
    os.kill(pid, signal.SIGKILL)
    return time.time() - start, False


def gateway_status():
    """(memory MB, threads) of zone 1's gateway"""
    pid = gateway_pid()
    mem = threads = 0
    try:
        for line in open(f'/proc/{pid}/status'):
            if line.startswith('VmRSS:'):
                mem = int(line.split()[1]) // 1024
            elif line.startswith('Threads:'):
                threads = int(line.split()[1])
    except (OSError, TypeError):
        pass
    return mem, threads


def log_size():
    return os.path.getsize(GATEWAY_LOG)


def log_lines(start):
    with open(GATEWAY_LOG, 'rb') as f:
        f.seek(start)
        for line in f:
            yield line.decode('utf-8', 'replace')


def crash_line(start):
    for line in log_lines(start):
        if 'Caught signal' in line:
            return line.strip()[:200]
    return None


def check_crashed(start, when):
    if gateway_pid():
        return False
    fail(f'zone 1 gateway crashed {when}: {crash_line(start) or "no crash line in its log"}')
    start_gateway()
    return True


def check_shutdown_order(start, what):
    down = None
    late = []
    for line in log_lines(start):
        if down is None:
            if 'renew_entries canceled, going down' in line:
                down = line[:23]
        elif 'rgw complete_op: ' in line or 'rgw suggest_changes: ' in line:
            if line[:23] > down:
                late.append(line[:23])
        if 'driver closed' in line:   # reload: later updates belong to the new driver
            break
    if down is None:
        log(f'  note: {what}: shutdown log line not found, order not checked')
    elif late:
        fail(f'{what}: {len(late)} index updates after shutdown began at {down}, '
             f'first at {late[0]}')


PLAIN_OPS = {'put': 30, 'delete': 10, 'multipart': 4, 'copy': 5, 'list': 4,
             'multi_delete': 4, 'put_acl': 3, 'put_tagging': 3,
             'put_own': 6, 'delete_own': 2}
VERSIONED_OPS = {'put_version': 18, 'delete_version': 8, 'delete_marker': 5,
                 'list_versions': 4, 'put_suspended': 8, 'delete_suspended': 4}


class Load:
    """32 threads writing to the set's buckets. Errors while the gateway
    reloads or restarts are counted, not failed"""

    def __init__(self, buckets, threads=32):
        self.plain = buckets.get('plain')
        self.versioned = buckets.get('versioned')
        self.suspended = buckets.get('suspended')
        self.ops = PLAIN_OPS if self.plain else VERSIONED_OPS
        self.stopping = threading.Event()
        self.lock = threading.Lock()
        self.done = Counter()
        self.errors = Counter()
        self.versions = []      # (key, version id) in the versioned bucket
        self.stale = []         # listings that missed the thread's own write
        self.threads = [threading.Thread(target=self.worker, args=(i,), daemon=True)
                        for i in range(threads)]

    def __enter__(self):
        for t in self.threads:
            t.start()
        return self

    def __exit__(self, *exc):
        self.stopping.set()
        for t in self.threads:
            t.join(timeout=TIMEOUT)
        top = ', '.join(f'{k}={n}' for k, n in self.errors.most_common(4))
        log(f'  writes: {sum(self.done.values())} ok, {sum(self.errors.values())} '
            f'failed{" (" + top + ")" if top else ""}')
        lost = {k: n for k, n in self.errors.items()
                if k.split(':')[0] in ('put', 'put_own', 'put_version', 'put_suspended')
                and k.endswith(':NoSuchKey')}
        if lost:
            fail(f'uploads failed with NoSuchKey: {lost}')
        if self.stale:
            fail(f'read after write: {len(self.stale)} listings did not show the write '
                 f'just made, e.g. {self.stale[:3]}')

    def worker(self, i):
        client = s3(ZONE1)
        rnd = random.Random(i)
        ops = {getattr(self, name): weight for name, weight in self.ops.items()}
        names, weights = list(ops), list(ops.values())
        while not self.stopping.is_set():
            op = rnd.choices(names, weights)[0]
            key = f'k{rnd.randrange(KEYS)}'
            if op.__name__.endswith('_own'):
                key = f'own{i}-{rnd.randrange(3)}'   # only this thread writes it
            try:
                op(client, key, rnd)
                with self.lock:
                    self.done[op.__name__] += 1
            except Exception as e:
                code = e.response['Error'].get('Code', '?') \
                    if isinstance(e, botocore.exceptions.ClientError) else type(e).__name__
                with self.lock:
                    self.errors[f'{op.__name__}:{code}'] += 1
                time.sleep(0.2)

    def put(self, c, key, rnd):
        c.put_object(Bucket=self.plain, Key=key, Body=os.urandom(rnd.randrange(1, 4096)))

    def delete(self, c, key, rnd):
        c.delete_object(Bucket=self.plain, Key=key)

    def multipart(self, c, key, rnd):
        upload = c.create_multipart_upload(Bucket=self.plain, Key=key)['UploadId']
        part = c.upload_part(Bucket=self.plain, Key=key, UploadId=upload, PartNumber=1,
                             Body=os.urandom(rnd.randrange(1, 8192)))
        c.complete_multipart_upload(Bucket=self.plain, Key=key, UploadId=upload,
                                    MultipartUpload={'Parts': [{'PartNumber': 1,
                                                                'ETag': part['ETag']}]})

    def copy(self, c, key, rnd):
        try:
            c.copy_object(Bucket=self.plain, Key=f'copy-{key}',
                          CopySource={'Bucket': self.plain, 'Key': key})
        except botocore.exceptions.ClientError as e:
            if e.response['Error']['Code'] != 'NoSuchKey':
                raise

    def list(self, c, key, rnd):
        c.list_objects_v2(Bucket=self.plain)

    def multi_delete(self, c, key, rnd):
        keys = {key} | {f'k{rnd.randrange(KEYS)}' for _ in range(2)}
        c.delete_objects(Bucket=self.plain,
                         Delete={'Objects': [{'Key': k} for k in keys], 'Quiet': True})

    def put_acl(self, c, key, rnd):
        try:
            c.put_object_acl(Bucket=self.plain, Key=key,
                             ACL=rnd.choice(('private', 'public-read')))
        except botocore.exceptions.ClientError as e:
            if e.response['Error']['Code'] != 'NoSuchKey':
                raise

    def put_tagging(self, c, key, rnd):
        try:
            c.put_object_tagging(Bucket=self.plain, Key=key, Tagging={
                'TagSet': [{'Key': 't', 'Value': str(rnd.randrange(100))}]})
        except botocore.exceptions.ClientError as e:
            if e.response['Error']['Code'] != 'NoSuchKey':
                raise

    def own_listing(self, c, key):
        return {o['Key']: o['ETag'] for o in
                c.list_objects_v2(Bucket=self.plain, Prefix=key).get('Contents', [])}

    def put_own(self, c, key, rnd):
        etag = c.put_object(Bucket=self.plain, Key=key,
                            Body=os.urandom(rnd.randrange(1, 4096)))['ETag']
        if self.own_listing(c, key).get(key) != etag:
            with self.lock:
                self.stale.append(f'{key} after PUT')

    def delete_own(self, c, key, rnd):
        c.delete_object(Bucket=self.plain, Key=key)
        if key in self.own_listing(c, key):
            with self.lock:
                self.stale.append(f'{key} after DELETE')

    def put_version(self, c, key, rnd):
        vid = c.put_object(Bucket=self.versioned, Key=key, Body=b'v' * rnd.randrange(1, 512))['VersionId']
        with self.lock:
            self.versions.append((key, vid))
            del self.versions[:-1000]

    def delete_version(self, c, key, rnd):
        with self.lock:
            if not self.versions:
                return
            key, vid = self.versions.pop(rnd.randrange(len(self.versions)))
        c.delete_object(Bucket=self.versioned, Key=key, VersionId=vid)

    def delete_marker(self, c, key, rnd):
        c.delete_object(Bucket=self.versioned, Key=key)

    def list_versions(self, c, key, rnd):
        c.list_object_versions(Bucket=self.versioned)

    def put_suspended(self, c, key, rnd):
        c.put_object(Bucket=self.suspended, Key=key, Body=b'n' * rnd.randrange(1, 256))

    def delete_suspended(self, c, key, rnd):
        c.delete_object(Bucket=self.suspended, Key=key)


def make_bucket(name, versioning=None):
    c = s3(ZONE1)
    c.create_bucket(Bucket=name)
    if versioning:
        c.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Enabled'})
    if versioning == 'Suspended':
        c.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Suspended'})
    return name


def make_buckets(prefix, kind):
    if kind == 'plain':
        return {'plain': make_bucket(f'{prefix}-plain')}
    return {'versioned': make_bucket(f'{prefix}-versioned', 'Enabled'),
            'suspended': make_bucket(f'{prefix}-suspended', 'Suspended')}


def run_for(seconds, every, action):
    end = time.time() + seconds
    n = 0
    first = gateway_status()
    peak = first
    while time.time() < end:
        time.sleep(min(every, max(0, end - time.time())))
        peak = tuple(map(max, peak, gateway_status()))
        if time.time() < end:
            n += 1
            action(n)
    now = gateway_status()
    log(f'  gateway: {first[0]} -> {now[0]} MB (peak {peak[0]}), '
        f'{first[1]} -> {now[1]} threads (peak {peak[1]})')


def step_reload(buckets, minutes, every):
    log(f'step reload: change the configuration every {every}s for {minutes} min')

    def reload(n):
        start = log_size()
        t0 = time.time()
        if check_crashed(start, f'before reload {n}'):
            return
        admin('c1', 'period update --commit')
        while time.time() - t0 < TIMEOUT:
            if any('Resuming frontends with new realm' in l for l in log_lines(start)):
                log(f'  reload {n}: done in {time.time() - t0:.1f}s')
                check_shutdown_order(start, f'reload {n}')
                return
            if check_crashed(start, f'during reload {n}'):
                return
            time.sleep(1)
        fail(f'reload {n} did not finish within {TIMEOUT}s')

    with Load(buckets):
        run_for(minutes * 60, every, reload)


def step_restart(buckets, minutes):
    log(f'step restart: stop and start the gateway every 2 min for {minutes} min')

    def restart(n):
        start = log_size()
        if check_crashed(start, f'before restart {n}'):
            return
        secs, by_itself = stop_gateway()
        if not by_itself:
            fail(f'restart {n}: gateway did not exit within {TIMEOUT}s and was killed')
        elif not any('final shutdown' in l for l in log_lines(start)):
            fail(f'restart {n}: gateway exited without a clean shutdown: '
                 f'{crash_line(start) or "no crash line"}')
        else:
            log(f'  restart {n}: stopped in {secs:.1f}s')
        check_shutdown_order(start, f'restart {n}')
        start_gateway()

    with Load(buckets):
        run_for(minutes * 60, 120, restart)


def step_reshard(prefix, kind):
    log(f'step reshard: reshard a {kind} bucket twice while writing new keys to it')
    versioned = kind == 'versioned'
    bucket = make_bucket(f'{prefix}-reshard', 'Enabled' if versioned else None)
    lister = list_versions if versioned else list_objects
    stopping = threading.Event()
    written = set()
    lock = threading.Lock()

    def writer(t):
        c = s3(ZONE1)
        i = 0
        while not stopping.is_set():
            key = f't{t}-{i}'
            i += 1
            try:
                r = c.put_object(Bucket=bucket, Key=key, Body=b'r')
                with lock:
                    written.add((key, r['VersionId']) if versioned else key)
            except Exception:
                time.sleep(0.2)

    threads = [threading.Thread(target=writer, args=(t,), daemon=True) for t in range(16)]
    for t in threads:
        t.start()
    for shards in (7, 13):
        time.sleep(10)
        rc, _, err = run(f'../src/mrun c1 radosgw-admin bucket reshard --bucket={bucket} '
                         f'--num-shards={shards} --yes-i-really-mean-it')
        if rc != 0:
            fail(f'reshard to {shards} shards failed: {err.strip()[-200:]}')
        else:
            log(f'  resharded to {shards} shards')
    time.sleep(10)
    stopping.set()
    for t in threads:
        t.join(timeout=TIMEOUT)
    time.sleep(15)
    check_half_done(bucket)
    listed = set(lister(s3(ZONE1), bucket))
    missing = written - listed
    log(f'  {len(written)} written, {len(listed)} listed')
    if missing:
        fail(f'reshard: {len(missing)} writes not listed, e.g. {sorted(missing)[:3]}')
    return bucket, lister


def step_stop(buckets):
    log('step stop: stop the gateway while writing to it')
    with Load(buckets):
        time.sleep(30)
        start = log_size()
        if not check_crashed(start, 'before the stop'):
            secs, by_itself = stop_gateway()
            if not by_itself:
                fail(f'stop: gateway did not exit within {TIMEOUT}s and was killed')
            elif not any('final shutdown' in l for l in log_lines(start)):
                fail(f'stop: gateway exited without a clean shutdown: '
                     f'{crash_line(start) or "no crash line"}')
            else:
                log(f'  stopped in {secs:.1f}s')
            check_shutdown_order(start, 'stop')
    start_gateway()


def list_objects(c, bucket):
    out = {}
    for page in c.get_paginator('list_objects_v2').paginate(Bucket=bucket):
        for o in page.get('Contents', []):
            out[o['Key']] = o['ETag']
    return out


def list_versions(c, bucket):
    out = {}
    for page in c.get_paginator('list_object_versions').paginate(Bucket=bucket):
        for o in page.get('Versions', []):
            out[(o['Key'], o['VersionId'])] = (o['ETag'], o['IsLatest'])
        for o in page.get('DeleteMarkers', []):
            out[(o['Key'], o['VersionId'])] = ('delete marker', o['IsLatest'])
    return out


def check_half_done(bucket):
    """a pending entry is a write that never finished"""
    entries = json.loads(admin('c1', f'bi list --bucket={bucket} --max-entries=10000000'))
    pending = [e['idx'] for e in entries
               if isinstance(e.get('entry'), dict) and e['entry'].get('pending_map')]
    if pending:
        fail(f'{bucket}: {len(pending)} index entries left half done, e.g. {pending[:3]!r}')


def check_counts(bucket):
    result = json.loads(admin('c1', f'bucket check --bucket={bucket}'))['check_result']

    def counts(header):
        return {c: (u.get('num_objects'), u.get('size'))
                for c, u in header['usage'].items() if u.get('num_objects') or u.get('size')}
    stored, actual = counts(result['existing_header']), counts(result['calculated_header'])
    if stored != actual:
        fail(f'{bucket}: index header counts {stored}, entries add up to {actual}')


def check_zone2(bucket, lister):
    deadline = time.time() + 900
    while True:
        _, out, err = run(f'../src/mrun c2 radosgw-admin bucket sync checkpoint '
                          f'--bucket={bucket} --timeout-sec=300', 400)
        if 'checkpoint complete' in out + err:
            break
        if time.time() > deadline:
            fail(f'{bucket}: zone 2 did not catch up within 15 min')
            return
        time.sleep(10)
    one, two = lister(s3(ZONE1, 600), bucket), lister(s3(ZONE2, 600), bucket)
    only1, only2 = set(one) - set(two), set(two) - set(one)
    differ = [k for k in set(one) & set(two) if one[k] != two[k]]
    if only1 or only2 or differ:
        fail(f'{bucket}: zones differ: {len(only1)} only in zone 1 (e.g. {sorted(only1)[:2]}), '
             f'{len(only2)} only in zone 2 (e.g. {sorted(only2)[:2]}), {len(differ)} different')


def check_expired(start):
    """a listing removes pending ops older than 2 minutes, and the OSD logs
    each one: a write that was stuck that long"""
    with open(OSD_LOG, 'rb') as f:
        f.seek(start)
        found = [l.decode('utf-8', 'replace').strip() for l in f
                 if b'expired pending map entry' in l]
    if found:
        fail(f'{len(found)} stuck index entries were cleared by a listing, '
             f'e.g. {found[0][-150:]}')


def end_checks(buckets, reshard, osd_start):
    log('end checks: writes have stopped; waiting 15s for index updates to land')
    time.sleep(15)
    listers = {buckets[k]: list_versions if k != 'plain' else list_objects for k in buckets}
    for b in listers:
        check_half_done(b)
    if reshard:
        listers[reshard[0]] = reshard[1]
    for b in listers:
        check_counts(b)
    for b, lister in listers.items():
        check_zone2(b, lister)
    check_expired(osd_start)
    log('end checks done')


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--steps', default='reload,restart,reshard,stop',
                    help='comma-separated steps to run, in order (default: all)')
    ap.add_argument('--minutes', type=int, default=10,
                    help='minutes for each of the reload and restart steps (default 10)')
    ap.add_argument('--reload-every', type=int, default=60,
                    help='seconds between reloads (default 60)')
    ap.add_argument('--set', choices=('plain', 'versioned'), default='plain',
                    help='plain bucket, or versioned and suspended buckets (default plain)')
    a = ap.parse_args()
    steps = a.steps.split(',')
    prefix = f'stress-{a.set}-{time.strftime("%H%M%S")}'

    log(f'set {a.set}: zone 1 gateway {ZONE1}, zone 2 gateway {ZONE2}, build {BUILD}')
    osd_start = os.path.getsize(OSD_LOG)
    start_gateway()
    buckets = make_buckets(prefix, a.set)
    reshard = None
    for step in steps:
        if step == 'reload':
            step_reload(buckets, a.minutes, a.reload_every)
        elif step == 'restart':
            step_restart(buckets, a.minutes)
        elif step == 'reshard':
            reshard = step_reshard(prefix, a.set)
        elif step == 'stop':
            step_stop(buckets)
        else:
            raise SystemExit(f'unknown step {step}')
    end_checks(buckets, reshard, osd_start)

    print()
    if failures:
        log(f'RESULT {a.set}: FAIL ({len(failures)} problems)')
        for f in failures:
            print(f'  - {f}')
        raise SystemExit(1)
    log(f'RESULT {a.set}: PASS')


if __name__ == '__main__':
    main()
