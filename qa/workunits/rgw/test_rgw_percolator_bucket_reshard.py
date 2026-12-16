#!/usr/bin/env python3
"""
Live RGW Multi-RADOS Percolator Bucket Lifecycle & Dynamic Reshard Workunit.

Exercises atomic bucket create, delete, ownership transfer (chown), and
generation-guarded reshard cutover (plus guard_reshard ENOENT refresh) against
a live Ceph RGW cluster with `rgw_percolator_bucket_reshard = true`.

Environment variables:
  RGW_URL                    S3 endpoint URL (default: http://127.0.0.1:8000)
  AWS_ACCESS_KEY_ID          Optional S3 access key (auto-creates test users if unset)
  AWS_SECRET_ACCESS_KEY      Optional S3 secret key
  RADOSGW_ADMIN              Path to radosgw-admin binary (default: radosgw-admin)
  RADOS_BIN                  Path to rados binary (default: rados)
  CEPH_CONF                  Optional path to ceph.conf
  RGW_META_POOL              Optional RADOS pool containing perc.bucket.* objects
  PERCOLATOR_BUCKET_RESHARD  Optional override (1/true/0/false) for Percolator checks
"""

import concurrent.futures
import datetime
import hashlib
import hmac
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET

try:
    import boto3
    from botocore.config import Config as BotoConfig
    from botocore.exceptions import ClientError as BotoClientError
    HAS_BOTO3 = True
except ImportError:
    HAS_BOTO3 = False


RGW_URL = os.environ.get("RGW_URL", "http://127.0.0.1:8000").rstrip("/")
RADOSGW_ADMIN = os.environ.get("RADOSGW_ADMIN", "radosgw-admin")
RADOS_BIN = os.environ.get("RADOS_BIN", "rados")
CEPH_CONF = os.environ.get("CEPH_CONF", "")
ENV_META_POOL = os.environ.get("RGW_META_POOL", "")

_PERC_ENABLED_CACHE = None
_PERC_POOL_CONFIG_CACHE = None


def run_cmd(args, check=True, env=None):
    full_cmd = list(args)
    if CEPH_CONF and "-c" not in full_cmd and "--conf" not in full_cmd:
        full_cmd = [full_cmd[0], "-c", CEPH_CONF] + full_cmd[1:]
    proc = subprocess.run(
        full_cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"Command failed (rc={proc.returncode}): {' '.join(full_cmd)}\n"
            f"stdout: {proc.stdout}\nstderr: {proc.stderr}"
        )
    return proc


def rgw_admin(args, check=True):
    return run_cmd([RADOSGW_ADMIN] + list(args), check=check)


def rados_cmd(args, check=True):
    return run_cmd([RADOS_BIN] + list(args), check=check)


def percolator_enabled() -> bool:
    global _PERC_ENABLED_CACHE
    if _PERC_ENABLED_CACHE is not None:
        return _PERC_ENABLED_CACHE
    env_val = os.environ.get("PERCOLATOR_BUCKET_RESHARD", "").strip().lower()
    if env_val:
        _PERC_ENABLED_CACHE = env_val in ("1", "true", "yes", "on")
        return _PERC_ENABLED_CACHE
    proc = rgw_admin(["--show-config-value", "rgw_percolator_bucket_reshard"], check=False)
    if proc.returncode == 0:
        val = proc.stdout.strip().lower()
        if val in ("true", "1", "yes", "on"):
            _PERC_ENABLED_CACHE = True
            return True
        if val in ("false", "0", "no", "off"):
            _PERC_ENABLED_CACHE = False
            return False
    _PERC_ENABLED_CACHE = True
    return True


def configured_percolator_pool() -> str:
    global _PERC_POOL_CONFIG_CACHE
    if _PERC_POOL_CONFIG_CACHE is not None:
        return _PERC_POOL_CONFIG_CACHE
    proc = rgw_admin(["--show-config-value", "rgw_percolator_pool"], check=False)
    if proc.returncode == 0:
        _PERC_POOL_CONFIG_CACHE = proc.stdout.strip()
    else:
        _PERC_POOL_CONFIG_CACHE = ""
    return _PERC_POOL_CONFIG_CACHE


# ---- Minimal pure-stdlib SigV4 S3 fallback (used only if boto3 is absent) ----

class S3Error(Exception):
    def __init__(self, status: int, code: str, message: str = ""):
        super().__init__(f"S3Error({status}, {code}): {message}")
        self.status = status
        self.code = code
        self.message = message


def _sigv4_sign(key, msg):
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _sigv4_key(secret, date_stamp, region="us-east-1", service="s3"):
    k_date = _sigv4_sign(("AWS4" + secret).encode("utf-8"), date_stamp)
    k_region = _sigv4_sign(k_date, region)
    k_service = _sigv4_sign(k_region, service)
    return _sigv4_sign(k_service, "aws4_request")


class StdlibS3Client:
    def __init__(self, endpoint_url, access_key, secret_key, region="us-east-1"):
        self.endpoint_url = endpoint_url.rstrip("/")
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        parsed = urllib.parse.urlparse(self.endpoint_url)
        self.host = parsed.netloc

    def _request(self, method, path, query="", body=b""):
        now = datetime.datetime.now(datetime.timezone.utc)
        amz_date = now.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = now.strftime("%Y%m%d")
        payload_hash = hashlib.sha256(body).hexdigest()

        canonical_uri = urllib.parse.quote(path, safe="/~-._")
        canonical_headers = (
            f"host:{self.host}\n"
            f"x-amz-content-sha256:{payload_hash}\n"
            f"x-amz-date:{amz_date}\n"
        )
        signed_headers = "host;x-amz-content-sha256;x-amz-date"
        canonical_request = "\n".join([
            method,
            canonical_uri,
            query,
            canonical_headers,
            signed_headers,
            payload_hash,
        ])
        credential_scope = f"{date_stamp}/{self.region}/s3/aws4_request"
        string_to_sign = "\n".join([
            "AWS4-HMAC-SHA256",
            amz_date,
            credential_scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ])
        signing_key = _sigv4_key(self.secret_key, date_stamp, self.region, "s3")
        signature = hmac.new(
            signing_key, string_to_sign.encode("utf-8"), hashlib.sha256
        ).hexdigest()
        auth_header = (
            f"AWS4-HMAC-SHA256 Credential={self.access_key}/{credential_scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}"
        )

        url = f"{self.endpoint_url}{canonical_uri}"
        if query:
            url += "?" + query
        req = urllib.request.Request(url, data=body if method in ("PUT", "POST") else None, method=method)
        req.add_header("Host", self.host)
        req.add_header("x-amz-date", amz_date)
        req.add_header("x-amz-content-sha256", payload_hash)
        req.add_header("Authorization", auth_header)
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="replace")
            code = str(e.code)
            msg = err_body
            try:
                root = ET.fromstring(err_body)
                c = root.find("Code")
                m = root.find("Message")
                if c is not None and c.text:
                    code = c.text
                if m is not None and m.text:
                    msg = m.text
            except ET.ParseError:
                pass
            raise S3Error(e.code, code, msg)

    def create_bucket(self, bucket):
        self._request("PUT", f"/{bucket}")

    def delete_bucket(self, bucket):
        self._request("DELETE", f"/{bucket}")

    def list_buckets(self):
        _, data = self._request("GET", "/")
        root = ET.fromstring(data)
        ns = ""
        if root.tag.startswith("{"):
            ns = root.tag.split("}")[0] + "}"
        return [b.findtext(f"{ns}Name") for b in root.findall(f".//{ns}Bucket")]

    def put_object(self, bucket, key, data: bytes):
        self._request("PUT", f"/{bucket}/{key}", body=data)

    def get_object(self, bucket, key) -> bytes:
        _, data = self._request("GET", f"/{bucket}/{key}")
        return data

    def delete_object(self, bucket, key):
        self._request("DELETE", f"/{bucket}/{key}")

    def list_objects(self, bucket):
        keys = []
        token = None
        while True:
            params = [("list-type", "2")]
            if token:
                params.append(("continuation-token", token))
            params.sort()
            query = urllib.parse.urlencode(params, quote_via=urllib.parse.quote)
            _, data = self._request("GET", f"/{bucket}", query=query)
            root = ET.fromstring(data)
            ns = ""
            if root.tag.startswith("{"):
                ns = root.tag.split("}")[0] + "}"
            for obj in root.findall(f".//{ns}Contents"):
                k = obj.findtext(f"{ns}Key")
                if k is not None:
                    keys.append(k)
            trunc = root.findtext(f"{ns}IsTruncated")
            if trunc == "true":
                token = root.findtext(f"{ns}NextContinuationToken")
            else:
                break
        return keys


class BotoS3Wrapper:
    def __init__(self, endpoint_url, access_key, secret_key):
        self.access_key = access_key
        self.secret_key = secret_key
        self._session = boto3.session.Session()
        self._cli = self._session.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name="us-east-1",
            config=BotoConfig(
                retries={"max_attempts": 1},
                s3={"addressing_style": "path"},
            ),
        )

    @staticmethod
    def _wrap_err(e):
        err = e.response.get("Error", {})
        status = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 500)
        return S3Error(status, err.get("Code", str(status)), err.get("Message", ""))

    def create_bucket(self, bucket):
        try:
            self._cli.create_bucket(Bucket=bucket)
        except BotoClientError as e:
            raise self._wrap_err(e)

    def delete_bucket(self, bucket):
        try:
            self._cli.delete_bucket(Bucket=bucket)
        except BotoClientError as e:
            raise self._wrap_err(e)

    def list_buckets(self):
        try:
            resp = self._cli.list_buckets()
            return [b["Name"] for b in resp.get("Buckets", [])]
        except BotoClientError as e:
            raise self._wrap_err(e)

    def put_object(self, bucket, key, data: bytes):
        try:
            self._cli.put_object(Bucket=bucket, Key=key, Body=data)
        except BotoClientError as e:
            raise self._wrap_err(e)

    def get_object(self, bucket, key) -> bytes:
        try:
            resp = self._cli.get_object(Bucket=bucket, Key=key)
            return resp["Body"].read()
        except BotoClientError as e:
            raise self._wrap_err(e)

    def delete_object(self, bucket, key):
        try:
            self._cli.delete_object(Bucket=bucket, Key=key)
        except BotoClientError as e:
            raise self._wrap_err(e)

    def list_objects(self, bucket):
        keys = []
        token = None
        try:
            while True:
                kwargs = {"Bucket": bucket}
                if token:
                    kwargs["ContinuationToken"] = token
                resp = self._cli.list_objects_v2(**kwargs)
                for obj in resp.get("Contents", []):
                    keys.append(obj["Key"])
                if resp.get("IsTruncated"):
                    token = resp.get("NextContinuationToken")
                else:
                    break
        except BotoClientError as e:
            raise self._wrap_err(e)
        return keys


def make_s3_client(access_key, secret_key):
    if HAS_BOTO3:
        return BotoS3Wrapper(RGW_URL, access_key, secret_key)
    return StdlibS3Client(RGW_URL, access_key, secret_key)


# ---- Cluster / RADOS Introspection Helpers ----

def get_zone_pools():
    proc = rgw_admin(["zone", "get"], check=False)
    if proc.returncode != 0:
        return "default.rgw.control", "default.rgw.meta", "root"
    info = json.loads(proc.stdout)
    control_pool = info.get("control_pool", "default.rgw.control")
    domain_root = info.get("domain_root", "default.rgw.meta:root")
    if ":" in domain_root:
        dr_pool, dr_ns = domain_root.split(":", 1)
    else:
        dr_pool, dr_ns = domain_root, ""
    return control_pool, dr_pool, dr_ns


def discover_percolator_pool(control_pool, dr_pool):
    cfg_pool = configured_percolator_pool()
    candidates = []
    for p in (cfg_pool, ENV_META_POOL, control_pool, dr_pool):
        if p and p not in candidates:
            candidates.append(p)
    for pool in candidates:
        proc = rados_cmd(["-p", pool, "ls"], check=False)
        if proc.returncode == 0:
            oids = proc.stdout.splitlines()
            if any(o.startswith("perc.bucket.") for o in oids):
                return pool
    return cfg_pool or ENV_META_POOL or control_pool


def list_pool_oids(pool, namespace=""):
    args = ["-p", pool]
    if namespace:
        args += ["-N", namespace]
    args.append("ls")
    proc = rados_cmd(args, check=False)
    if proc.returncode != 0:
        return []
    return [line.strip() for line in proc.stdout.splitlines() if line.strip()]


def assert_no_dangling_percolator_locks(pool, oid_prefixes=("perc.bucket.", "perc.acct.buckets.")):
    """Verify zero leftover Percolator L:* lock keys on bucket metadata objects."""
    if not pool:
        return
    # Allow brief settle time for async secondary commit cleanup
    for attempt in range(5):
        oids = [
            o for o in list_pool_oids(pool)
            if any(o.startswith(pfx) for pfx in oid_prefixes)
        ]
        dangling = {}
        for oid in oids:
            proc = rados_cmd(["-p", pool, "listomapkeys", oid], check=False)
            if proc.returncode != 0:
                continue
            locks = [k for k in proc.stdout.splitlines() if k.startswith("L:")]
            if locks:
                dangling[oid] = locks
        if not dangling:
            return
        if attempt < 4:
            time.sleep(0.2)
    raise AssertionError(f"Dangling Percolator locks detected in pool {pool}: {dangling}")


def ensure_test_user(uid, display_name, access_key=None, secret_key=None):
    if access_key:
        by_key = rgw_admin(["user", "info", f"--access-key={access_key}"], check=False)
        if by_key.returncode == 0:
            data = json.loads(by_key.stdout)
            resolved_uid = data.get("user_id") or data.get("uid") or uid
            keys = data.get("keys", [])
            for k in keys:
                if k.get("access_key") == access_key:
                    return resolved_uid, access_key, secret_key or k.get("secret_key", "")
            if keys:
                return resolved_uid, keys[0]["access_key"], keys[0]["secret_key"]
    proc = rgw_admin(["user", "info", f"--uid={uid}"], check=False)
    if proc.returncode == 0:
        data = json.loads(proc.stdout)
        keys = data.get("keys", [])
        if keys:
            return uid, keys[0]["access_key"], keys[0]["secret_key"]
    args = ["user", "create", f"--uid={uid}", f"--display-name={display_name}"]
    if access_key and secret_key:
        args += [f"--access-key={access_key}", f"--secret-key={secret_key}"]
    proc = rgw_admin(args)
    data = json.loads(proc.stdout)
    keys = data["keys"][0]
    return uid, keys["access_key"], keys["secret_key"]


def cleanup_bucket(bucket_name):
    rgw_admin(["bucket", "rm", f"--bucket={bucket_name}", "--purge-objects"], check=False)


def get_bucket_stats(bucket_name):
    proc = rgw_admin(["bucket", "stats", f"--bucket={bucket_name}"], check=False)
    if proc.returncode != 0:
        return None
    return json.loads(proc.stdout)


# ---- Test Cases ----

def test_concurrent_create_bucket_race(uid_a, cli_a, uid_b, cli_b,
                                       control_pool, dr_pool, dr_ns, run_tag):
    print("[TEST 1a] Cross-owner concurrent CreateBucket race...")
    bucket_cross = f"perc-race-cross-{run_tag}"
    cleanup_bucket(bucket_cross)

    barrier = threading.Barrier(2)
    results = {}

    def attempt_create(label, cli):
        w_cli = make_s3_client(cli.access_key, cli.secret_key)
        barrier.wait()
        try:
            w_cli.create_bucket(bucket_cross)
            results[label] = ("OK", None)
        except S3Error as e:
            results[label] = ("ERR", e.code)

    t1 = threading.Thread(target=attempt_create, args=("A", cli_a))
    t2 = threading.Thread(target=attempt_create, args=("B", cli_b))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    print(f"  cross-owner race results: {results}")
    ok_labels = [k for k, (st, _) in results.items() if st == "OK"]
    err_labels = [k for k, (st, _) in results.items() if st == "ERR"]

    stats = get_bucket_stats(bucket_cross)
    assert stats is not None, "Winning bucket must exist in radosgw-admin bucket stats"
    winner_uid = stats["owner"]
    bucket_id = stats["id"]
    assert winner_uid in (uid_a, uid_b), f"Unexpected owner: {winner_uid}"

    # Under Percolator, cross-owner CreateBucket race returns 409 BucketAlreadyExists
    # to the loser, so strictly 1 caller succeeds.
    if percolator_enabled():
        assert len(ok_labels) == 1 and len(err_labels) == 1, (
            f"Expected strictly 1 winner and 1 BucketAlreadyExists loser, got {results}"
        )
        loser_code = results[err_labels[0]][1]
        assert loser_code in ("BucketAlreadyExists", "BucketAlreadyOwnedByYou", "409"), (
            f"Unexpected loser error code: {loser_code}"
        )

    # Verify owner list consistency: winner sees bucket, loser does NOT
    list_a = cli_a.list_buckets()
    list_b = cli_b.list_buckets()
    if winner_uid == uid_a:
        assert bucket_cross in list_a, f"Winner {uid_a} missing {bucket_cross} in ListBuckets"
        assert bucket_cross not in list_b, f"Loser {uid_b} should NOT see {bucket_cross}"
    else:
        assert bucket_cross in list_b, f"Winner {uid_b} missing {bucket_cross} in ListBuckets"
        assert bucket_cross not in list_a, f"Loser {uid_a} should NOT see {bucket_cross}"

    # Verify zero orphaned .bucket.meta.<bucket>:* instances in domain_root
    root_oids = list_pool_oids(dr_pool, dr_ns)
    inst_oids = [o for o in root_oids if o.startswith(f".bucket.meta.{bucket_cross}:")]
    assert len(inst_oids) == 1, f"Expected 1 bucket instance oid, found {inst_oids}"
    assert inst_oids[0] == f".bucket.meta.{bucket_cross}:{bucket_id}", (
        f"Instance oid mismatch: {inst_oids[0]} vs {bucket_id}"
    )

    perc_pool = discover_percolator_pool(control_pool, dr_pool)
    perc_oids = list_pool_oids(perc_pool)
    if percolator_enabled():
        assert f"perc.bucket.ep..{bucket_cross}" in perc_oids, (
            f"Missing perc.bucket.ep..{bucket_cross} in {perc_pool}"
        )
        assert f"perc.bucket.inst.{bucket_id}" in perc_oids, (
            f"Missing perc.bucket.inst.{bucket_id} in {perc_pool}"
        )
        assert f"perc.acct.buckets.{winner_uid}" in perc_oids, (
            f"Missing perc.acct.buckets.{winner_uid} in {perc_pool}"
        )
        assert f"perc.bucket.reshard.{bucket_id}" in perc_oids, (
            f"Missing perc.bucket.reshard.{bucket_id} in {perc_pool}"
        )
        assert_no_dangling_percolator_locks(perc_pool)

    print("[TEST 1b] Same-owner 8-way concurrent CreateBucket race...")
    bucket_same = f"perc-race-same-{run_tag}"
    cleanup_bucket(bucket_same)
    n_threads = 8
    same_barrier = threading.Barrier(n_threads)
    same_results = []

    def same_create(idx):
        w_cli = make_s3_client(cli_a.access_key, cli_a.secret_key)
        same_barrier.wait()
        try:
            w_cli.create_bucket(bucket_same)
            return ("OK", None)
        except S3Error as e:
            return ("ERR", e.code)

    with concurrent.futures.ThreadPoolExecutor(max_workers=n_threads) as ex:
        futs = [ex.submit(same_create, i) for i in range(n_threads)]
        same_results = [f.result() for f in futs]

    print(f"  same-owner race results: {same_results}")
    assert any(st == "OK" for st, _ in same_results), f"No create succeeded: {same_results}"
    for st, code in same_results:
        if st == "ERR":
            assert code in ("BucketAlreadyExists", "BucketAlreadyOwnedByYou", "409"), (
                f"Unexpected error in same-owner CreateBucket race: {code}"
            )

    stats_same = get_bucket_stats(bucket_same)
    assert stats_same is not None and stats_same["owner"] == uid_a
    root_oids = list_pool_oids(dr_pool, dr_ns)
    inst_oids = [o for o in root_oids if o.startswith(f".bucket.meta.{bucket_same}:")]
    assert len(inst_oids) == 1, f"Orphaned instances after same-owner race: {inst_oids}"
    assert_no_dangling_percolator_locks(perc_pool)

    # Clean up Test 1 buckets
    cleanup_bucket(bucket_cross)
    cleanup_bucket(bucket_same)
    print("  [PASS] Concurrent CreateBucket races verified.")


def test_atomic_bucket_chown(uid_a, cli_a, uid_b, cli_b, control_pool, dr_pool, run_tag):
    print("[TEST 2] Atomic bucket ownership transfer (chown)...")
    bucket = f"perc-chown-{run_tag}"
    cleanup_bucket(bucket)

    cli_a.create_bucket(bucket)
    cli_a.put_object(bucket, "hello.txt", b"hello-chown-world")
    assert bucket in cli_a.list_buckets()
    assert bucket not in cli_b.list_buckets()

    rgw_admin(["bucket", "chown", f"--bucket={bucket}", f"--uid={uid_b}"])

    stats = get_bucket_stats(bucket)
    assert stats is not None and stats["owner"] == uid_b, f"Expected owner {uid_b}, got {stats}"
    assert bucket in cli_b.list_buckets(), f"New owner {uid_b} missing {bucket}"
    assert bucket not in cli_a.list_buckets(), f"Old owner {uid_a} still lists {bucket}"
    assert cli_b.get_object(bucket, "hello.txt") == b"hello-chown-world"

    perc_pool = discover_percolator_pool(control_pool, dr_pool)
    assert_no_dangling_percolator_locks(perc_pool)
    cleanup_bucket(bucket)
    print("  [PASS] Atomic bucket chown verified.")


def test_reshard_cutover_and_concurrent_puts(uid_a, cli_a, control_pool, dr_pool, run_tag):
    print("[TEST 3] Dynamic/manual reshard generation cutover + concurrent PUTs...")
    bucket = f"perc-reshard-{run_tag}"
    cleanup_bucket(bucket)

    cli_a.create_bucket(bucket)
    stats0 = get_bucket_stats(bucket)
    assert stats0 is not None
    bucket_id = stats0["id"]
    init_shards = int(stats0.get("num_shards") or 1)
    target1 = max(4, init_shards + 4)
    target2 = target1 + 4
    print(f"  created bucket {bucket} (id={bucket_id}, initial num_shards={init_shards}, targets={target1}->{target2})")

    expected = {}
    for i in range(30):
        key = f"init-{i:03d}"
        payload = f"initial-payload-{i}-{run_tag}".encode("utf-8")
        cli_a.put_object(bucket, key, payload)
        expected[key] = payload

    # Run concurrent PUT workers while resharding target1 and target2 shards
    stop_evt = threading.Event()
    writer_errors = []
    live_written = {}
    live_lock = threading.Lock()

    def writer_worker(worker_id):
        # Each worker uses its own S3 client for thread safety
        w_cli = make_s3_client(cli_a.access_key, cli_a.secret_key)
        seq = 0
        while not stop_evt.is_set() and seq < 25:
            key = f"live-w{worker_id}-{seq:03d}"
            payload = f"live-payload-w{worker_id}-{seq}-{run_tag}".encode("utf-8")
            try:
                w_cli.put_object(bucket, key, payload)
                with live_lock:
                    live_written[key] = payload
            except Exception as e:
                with live_lock:
                    writer_errors.append((key, repr(e)))
            seq += 1
            time.sleep(0.02)

    writers = [threading.Thread(target=writer_worker, args=(w,)) for w in range(3)]
    for t in writers:
        t.start()

    time.sleep(0.05)
    rgw_admin(["bucket", "reshard", f"--bucket={bucket}", f"--num-shards={target1}"])
    stats1 = get_bucket_stats(bucket)
    assert stats1 is not None and stats1["num_shards"] == target1, (
        f"Expected num_shards={target1} after first reshard, got {stats1}"
    )

    # Second generation cutover (target1 -> target2 shards) while writers are still active
    rgw_admin(["bucket", "reshard", f"--bucket={bucket}", f"--num-shards={target2}"])
    stop_evt.set()
    for t in writers:
        t.join()

    stats2 = get_bucket_stats(bucket)
    assert stats2 is not None and stats2["num_shards"] == target2, (
        f"Expected num_shards={target2} after second reshard, got {stats2}"
    )
    assert stats2["id"] == bucket_id, "In-place reshard should preserve bucket_id"
    assert not writer_errors, f"Concurrent PUT errors during reshard: {writer_errors}"

    # Verify EVERY initial + concurrent object is listed AND readable with exact payload
    all_expected = dict(expected)
    all_expected.update(live_written)
    listed = set(cli_a.list_objects(bucket))
    missing = set(all_expected.keys()) - listed
    assert not missing, f"Objects missing from listing after reshard: {sorted(missing)[:10]}"

    for k, expected_bytes in all_expected.items():
        got = cli_a.get_object(bucket, k)
        assert got == expected_bytes, f"Payload mismatch for {k}"

    # Verify post-reshard PUT/GET works cleanly
    cli_a.put_object(bucket, "post-reshard-obj", b"after-gen-cutover")
    assert cli_a.get_object(bucket, "post-reshard-obj") == b"after-gen-cutover"

    perc_pool = discover_percolator_pool(control_pool, dr_pool)
    if percolator_enabled():
        perc_oids = list_pool_oids(perc_pool)
        assert f"perc.bucket.reshard.{bucket_id}" in perc_oids
        assert f"perc.bucket.inst.{bucket_id}" in perc_oids
        assert_no_dangling_percolator_locks(perc_pool)

    cleanup_bucket(bucket)
    print(f"  [PASS] Reshard {init_shards}->{target1}->{target2} cutover verified ({len(all_expected)} objects intact, 0 write errors).")


def test_atomic_delete_and_reshard_vs_delete_race(uid_a, cli_a, control_pool,
                                                  dr_pool, dr_ns, run_tag):
    print("[TEST 4a] Atomic bucket delete + recreate-after-delete...")
    bucket = f"perc-del-{run_tag}"
    cleanup_bucket(bucket)

    cli_a.create_bucket(bucket)
    stats = get_bucket_stats(bucket)
    assert stats is not None
    old_id = stats["id"]
    cli_a.put_object(bucket, "temp-obj", b"delete-me")
    cli_a.delete_object(bucket, "temp-obj")
    cli_a.delete_bucket(bucket)

    # Verify completely gone across S3, radosgw-admin, and RADOS meta
    assert bucket not in cli_a.list_buckets(), f"Deleted bucket {bucket} still in ListBuckets"
    assert get_bucket_stats(bucket) is None, f"Deleted bucket {bucket} still in bucket stats"
    try:
        cli_a.list_objects(bucket)
        raise AssertionError("Expected NoSuchBucket on deleted bucket")
    except S3Error as e:
        assert e.code in ("NoSuchBucket", "404"), f"Unexpected error on deleted bucket: {e}"

    root_oids = list_pool_oids(dr_pool, dr_ns)
    assert bucket not in root_oids, f"Orphaned legacy entrypoint {bucket} in {dr_pool}:{dr_ns}"
    leftover_inst = [o for o in root_oids if o.startswith(f".bucket.meta.{bucket}:")]
    assert not leftover_inst, f"Orphaned legacy instances after delete: {leftover_inst}"

    # Verify recreate with same name succeeds after Percolator delete tombstones!
    cli_a.create_bucket(bucket)
    stats_new = get_bucket_stats(bucket)
    assert stats_new is not None and stats_new["id"] != old_id
    assert bucket in cli_a.list_buckets()
    cli_a.delete_bucket(bucket)
    assert bucket not in cli_a.list_buckets()
    assert get_bucket_stats(bucket) is None

    print("[TEST 4b] Concurrent reshard vs S3 DeleteBucket & bucket rm (no resurrection)...")
    # Part 1: Direct S3 DeleteBucket (returns real HTTP 204 only on actual delete)
    # racing bucket reshard head-on across Percolator atomic_delete_bucket vs atomic_reshard_transition.
    for rnd in range(5):
        rbucket = f"perc-rs3del-{rnd}-{run_tag}"
        cleanup_bucket(rbucket)
        cli_a.create_bucket(rbucket)
        rstats = get_bucket_stats(rbucket)
        rtarget = max(4, int((rstats or {}).get("num_shards") or 1) + 4)

        barrier = threading.Barrier(2)
        race_out = {}

        def do_reshard_s3():
            barrier.wait()
            proc = rgw_admin(
                ["bucket", "reshard", f"--bucket={rbucket}", f"--num-shards={rtarget}"],
                check=False,
            )
            race_out["reshard_rc"] = proc.returncode

        def do_s3_delete(delay_s=rnd * 0.03):
            d_cli = make_s3_client(cli_a.access_key, cli_a.secret_key)
            barrier.wait()
            if delay_s > 0:
                time.sleep(delay_s)
            try:
                d_cli.delete_bucket(rbucket)
                race_out["s3_delete"] = "OK"
            except S3Error as e:
                race_out["s3_delete"] = f"ERR:{e.code}"

        tr = threading.Thread(target=do_reshard_s3)
        td = threading.Thread(target=do_s3_delete)
        tr.start()
        td.start()
        tr.join()
        td.join()
        print(f"  S3-delete round {rnd} outcomes: {race_out}")

        if race_out["s3_delete"] == "OK":
            assert get_bucket_stats(rbucket) is None, (
                f"RESURRECTION DETECTED: {rbucket} reappeared after S3 DeleteBucket won race!"
            )
            assert rbucket not in cli_a.list_buckets(), (
                f"RESURRECTION DETECTED: {rbucket} still in ListBuckets!"
            )
            root_oids = list_pool_oids(dr_pool, dr_ns)
            leftover = [o for o in root_oids if o == rbucket or o.startswith(f".bucket.meta.{rbucket}:")]
            assert not leftover, f"Resurrected legacy meta oids after delete: {leftover}"
        else:
            cleanup_bucket(rbucket)
            assert get_bucket_stats(rbucket) is None
            assert rbucket not in cli_a.list_buckets()

    # Part 2: Populated bucket rm --purge-objects vs reshard
    # (Note: upstream radosgw-admin OPT::BUCKET_RM ignores remove_bucket()'s return value
    # and exits 0 even on error, printing ERROR: to stderr.)
    for rnd in range(3):
        rbucket = f"perc-rdel-{rnd}-{run_tag}"
        cleanup_bucket(rbucket)
        cli_a.create_bucket(rbucket)
        for i in range(15):
            cli_a.put_object(rbucket, f"k-{i:02d}", f"val-{i}".encode("utf-8"))

        barrier = threading.Barrier(2)
        race_out = {}

        rstats = get_bucket_stats(rbucket)
        rtarget = max(4, int((rstats or {}).get("num_shards") or 1) + 4)

        def do_reshard():
            barrier.wait()
            proc = rgw_admin(
                ["bucket", "reshard", f"--bucket={rbucket}", f"--num-shards={rtarget}"],
                check=False,
            )
            race_out["reshard_rc"] = proc.returncode

        def do_delete():
            barrier.wait()
            proc = rgw_admin(
                ["bucket", "rm", f"--bucket={rbucket}", "--purge-objects"],
                check=False,
            )
            race_out["delete_rc"] = proc.returncode
            race_out["delete_err"] = "ERROR:" in proc.stderr

        tr = threading.Thread(target=do_reshard)
        td = threading.Thread(target=do_delete)
        tr.start()
        td.start()
        tr.join()
        td.join()
        print(f"  purge-rm round {rnd} reshard vs delete outcomes: {race_out}")

        # Verify strict linearizability across both possible winners:
        post_stats = get_bucket_stats(rbucket)
        if post_stats is None:
            # Delete won: bucket must be completely gone everywhere (no resurrection)
            assert rbucket not in cli_a.list_buckets(), (
                f"RESURRECTION DETECTED: {rbucket} still in ListBuckets!"
            )
            root_oids = list_pool_oids(dr_pool, dr_ns)
            leftover = [o for o in root_oids if o == rbucket or o.startswith(f".bucket.meta.{rbucket}:")]
            assert not leftover, f"Resurrected legacy meta oids after delete: {leftover}"
        else:
            # Reshard won before delete reached atomic_delete_bucket: bucket must be
            # in a clean post-reshard state, and subsequent delete must cleanly remove it.
            assert race_out["reshard_rc"] == 0, (
                f"Bucket {rbucket} survived even though reshard failed: {race_out}, stats={post_stats}"
            )
            assert post_stats["num_shards"] == rtarget, (
                f"Expected clean post-reshard num_shards={rtarget}, got {post_stats}"
            )
            assert post_stats.get("reshard_status") == "None", (
                f"Stuck reshard_status after race: {post_stats}"
            )
            cleanup_bucket(rbucket)
            assert get_bucket_stats(rbucket) is None
            assert rbucket not in cli_a.list_buckets()

    perc_pool = discover_percolator_pool(control_pool, dr_pool)
    assert_no_dangling_percolator_locks(perc_pool)
    print("  [PASS] Atomic bucket delete and concurrent reshard vs delete verified.")


def main():
    run_tag = uuid.uuid4().hex[:8]
    print(f"=== RGW Percolator Bucket & Reshard Workunit (tag={run_tag}, "
          f"boto3={HAS_BOTO3}, percolator_enabled={percolator_enabled()}) ===")

    control_pool, dr_pool, dr_ns = get_zone_pools()
    print(f"  RGW_URL={RGW_URL} control_pool={control_pool} domain_root={dr_pool}:{dr_ns}")

    env_ak = os.environ.get("AWS_ACCESS_KEY_ID", "")
    env_sk = os.environ.get("AWS_SECRET_ACCESS_KEY", "")
    if env_ak and env_sk:
        uid_a, ak_a, sk_a = ensure_test_user("perc-bucket-user-a", "Perc Bucket User A", env_ak, env_sk)
    else:
        uid_a, ak_a, sk_a = ensure_test_user("perc-bucket-user-a", "Perc Bucket User A")
    uid_b, ak_b, sk_b = ensure_test_user("perc-bucket-user-b", "Perc Bucket User B")

    cli_a = make_s3_client(ak_a, sk_a)
    cli_b = make_s3_client(ak_b, sk_b)

    test_concurrent_create_bucket_race(uid_a, cli_a, uid_b, cli_b,
                                       control_pool, dr_pool, dr_ns, run_tag)
    test_atomic_bucket_chown(uid_a, cli_a, uid_b, cli_b,
                             control_pool, dr_pool, run_tag)
    test_reshard_cutover_and_concurrent_puts(uid_a, cli_a,
                                             control_pool, dr_pool, run_tag)
    test_atomic_delete_and_reshard_vs_delete_race(uid_a, cli_a,
                                                  control_pool, dr_pool, dr_ns, run_tag)

    print("=== ALL RGW PERCOLATOR BUCKET & RESHARD TESTS PASSED ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())
