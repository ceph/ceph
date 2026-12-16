#!/usr/bin/env python3
"""
Live integration and concurrency test suite for Percolator-backed RGW
Persistent Bucket Notification 2PC Reservations (`rgw_percolator_notify`,
PR #74862 re-reserve expired reservation on commit, PR #72212 prevent
reserved_size leaks), built on `librados-percolator` (`cls_percolator`)
and `librados-tso` (`ceph-tso`).

Exercises a live RGW instance configured with `rgw_percolator_notify=true`
across:
  1. Persistent topic + bucket notification configuration under concurrent
     PUTs, aborted/failed PUTs (BadDigest, PreconditionFailed, truncated
     streaming uploads), large-metadata PUTs (>4KB event payload), and
     concurrent DELETEs verifying all valid notifications succeed cleanly
     without queue/reservation errors or leaked reservation space (#72212).
  2. Multi-step/delayed streaming uploads + multipart uploads interleaved
     with concurrent notification writes verifying commit after reservation
     aging succeeds cleanly without lost notifications or leaked
     reserved_size (#74862).

Environment variables:
  RGW_ENDPOINT / AWS_ENDPOINT_URL    RGW URL (default: auto-detect or http://localhost:8000)
  RADOSGW_ADMIN                      Path to radosgw-admin binary (default: radosgw-admin)
  RGW_ADMIN_ACCESS_KEY / SECRET_KEY  Optional pre-existing user credentials
  RGW_NOTIFY_RECEIVER_HOST           Host/IP reachable by RGW for HTTP push (default: 127.0.0.1)
  RGW_NOTIFY_RESERVATION_TTL_SEC     If RGW was configured with a short
                                     `rgw_percolator_notify_reservation_ttl_sec` (e.g. 3),
                                     automatically ages delayed uploads past TTL+2s
  RGW_NOTIFY_AGE_DELAY_SEC           Explicit delay (seconds) for delayed streaming PUTs
"""

import argparse
import base64
import concurrent.futures
import hashlib
import http.client
import http.server
import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import boto3
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials
from botocore.exceptions import ClientError


def log(msg: str) -> None:
    print(f"[test_rgw_percolator_notify] {msg}", flush=True)


def run_radosgw_admin(args, check: bool = True, env_override=None):
    binary = os.environ.get("RADOSGW_ADMIN", "radosgw-admin")
    cmd = [binary, "--format=json"] + list(args)
    env = os.environ.copy()
    if env_override:
        env.update(env_override)
    proc = subprocess.run(cmd, capture_output=True, text=True, env=env)
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"radosgw-admin {' '.join(args)} failed (rc={proc.returncode}): "
            f"stdout={proc.stdout!r} stderr={proc.stderr!r}"
        )
    return proc


def detect_endpoint() -> str:
    for key in ("RGW_ENDPOINT", "AWS_ENDPOINT_URL"):
        val = os.environ.get(key)
        if val:
            return val.rstrip("/")
    host = os.environ.get("RGW_HOST", "localhost")
    for candidate in (f"http://{host}:8000", f"http://{host}:80"):
        try:
            with urllib.request.urlopen(candidate, timeout=2):
                return candidate
        except urllib.error.HTTPError:
            return candidate
        except Exception:
            continue
    return f"http://{host}:8000"


def ensure_test_user(prefix: str):
    ak = os.environ.get("RGW_ADMIN_ACCESS_KEY")
    sk = os.environ.get("RGW_ADMIN_SECRET_KEY")
    if ak and sk:
        return None, ak, sk

    uid = f"{prefix}-user"
    proc = run_radosgw_admin([
        "user", "create",
        f"--uid={uid}",
        f"--display-name={uid}",
        "--caps=users=*;buckets=*;metadata=*",
        "--gen-access-key",
        "--gen-secret",
    ])
    info = json.loads(proc.stdout)
    key = info["keys"][0]
    return uid, key["access_key"], key["secret_key"]


def delete_user_best_effort(uid: str):
    if not uid:
        return
    run_radosgw_admin(["user", "rm", f"--uid={uid}", "--purge-data"], check=False)


def make_boto_client(service: str, endpoint: str, ak: str, sk: str,
                     region: str = "us-east-1"):
    extra = {}
    if service == "s3":
        extra["s3"] = {"addressing_style": "path"}
    return boto3.session.Session().client(
        service,
        endpoint_url=endpoint,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        region_name=region,
        verify=False,
        config=Config(retries={"max_attempts": 1}, **extra),
    )


def run_concurrent(fn, items, max_workers=None):
    if not items:
        return []
    workers = max(max_workers or len(items), len(items))
    barrier = threading.Barrier(len(items))

    def wrapped(item):
        barrier.wait()
        return fn(item)

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(wrapped, item) for item in items]
        return [f.result() for f in futs]


# ---------------------------------------------------------------------------
# Embedded HTTP Push Notification Receiver
# ---------------------------------------------------------------------------

class NotificationReceiver:
    """In-process HTTP server recording S3 bucket notification payloads."""

    def __init__(self, bind_host: str = "127.0.0.1"):
        self.bind_host = bind_host
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._events = []
        self._accept = True

        receiver = self

        class _Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length > 0 else b""
                with receiver._cond:
                    if not receiver._accept:
                        self.send_response(503)
                        self.end_headers()
                        return
                    try:
                        payload = json.loads(body.decode("utf-8"))
                        records = payload.get("Records", [])
                        if isinstance(records, list):
                            receiver._events.extend(records)
                            receiver._cond.notify_all()
                    except Exception as exc:
                        log(f"WARN: receiver failed to parse event JSON: {exc}")
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"OK")

            def log_message(self, format, *args):
                # Silence per-request stdout noise
                pass

        self._server = http.server.ThreadingHTTPServer((bind_host, 0), _Handler)
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.1},
            daemon=True,
        )
        self._thread.start()

    @property
    def url(self) -> str:
        return f"http://{self.bind_host}:{self.port}"

    def set_accept(self, accept: bool) -> None:
        with self._cond:
            self._accept = accept

    def clear(self) -> None:
        with self._cond:
            self._events.clear()

    def snapshot(self):
        with self._cond:
            return list(self._events)

    def wait_for(self, predicate, timeout: float = 30.0) -> bool:
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                if predicate(self._events):
                    return True
                rem = deadline - time.monotonic()
                if rem <= 0:
                    return False
                self._cond.wait(timeout=min(rem, 0.5))

    def close(self) -> None:
        try:
            self._server.shutdown()
            self._server.server_close()
        except Exception:
            pass
        self._thread.join(timeout=5)


def extract_event_keys(events, bucket_name: str, event_prefix: str):
    keys = []
    for rec in events:
        ename = rec.get("eventName", "")
        s3_info = rec.get("s3", {})
        bname = s3_info.get("bucket", {}).get("name", "")
        okey = urllib.parse.unquote_plus(s3_info.get("object", {}).get("key", ""))
        if bname == bucket_name and ename.startswith(event_prefix):
            keys.append(okey)
    return keys


# ---------------------------------------------------------------------------
# Topic Stats & Drain Helpers
# ---------------------------------------------------------------------------

def get_topic_stats(topic_name: str, tenant: str = ""):
    args = ["topic", "stats", f"--topic={topic_name}"]
    if tenant:
        args.append(f"--tenant={tenant}")
    proc = run_radosgw_admin(args, check=False)
    if proc.returncode != 0:
        return None
    data = json.loads(proc.stdout)
    return data.get("Topic Stats", data)


def wait_for_topic_drain(topic_name: str, timeout: float = 30.0):
    deadline = time.monotonic() + timeout
    last_stats = None
    while time.monotonic() < deadline:
        stats = get_topic_stats(topic_name)
        last_stats = stats
        if stats is not None:
            entries = int(stats.get("Entries", -1))
            size = int(stats.get("Size", -1))
            reservations = int(stats.get("Reservations", -1))
            if entries == 0 and size == 0 and reservations == 0:
                return stats
        time.sleep(0.5)
    raise AssertionError(
        f"Topic {topic_name} did not drain cleanly within {timeout}s; "
        f"last stats={last_stats}"
    )


# ---------------------------------------------------------------------------
# Low-level Streaming HTTP PUT Helpers (Aborted PUTs & Aged Reservations)
# ---------------------------------------------------------------------------

def _build_signed_put_headers(endpoint: str, ak: str, sk: str, bucket: str,
                              key: str, content_length: int,
                              region: str = "us-east-1",
                              body_for_sig: bytes | None = None):
    parsed = urllib.parse.urlparse(endpoint)
    path = f"/{urllib.parse.quote(bucket)}/{urllib.parse.quote(key, safe='/')}"
    full_url = f"{parsed.scheme}://{parsed.netloc}{path}"
    headers = {
        "Host": parsed.netloc,
        "Content-Length": str(content_length),
    }
    if body_for_sig is not None:
        headers["x-amz-content-sha256"] = hashlib.sha256(body_for_sig).hexdigest()
        aws_req = AWSRequest(method="PUT", url=full_url, data=body_for_sig, headers=headers)
    else:
        headers["x-amz-content-sha256"] = "UNSIGNED-PAYLOAD"
        aws_req = AWSRequest(method="PUT", url=full_url, headers=headers)
        aws_req.context["payload_signing_enabled"] = False
    creds = Credentials(ak, sk)
    S3SigV4Auth(creds, "s3", region).add_auth(aws_req)
    return parsed, path, dict(aws_req.headers.items())


def _open_http_conn(parsed, timeout: float):
    host = parsed.hostname
    if parsed.scheme == "https":
        port = parsed.port or 443
        return http.client.HTTPSConnection(host, port, timeout=timeout)
    port = parsed.port or 80
    return http.client.HTTPConnection(host, port, timeout=timeout)


def slow_streaming_put(endpoint: str, ak: str, sk: str, bucket: str, key: str,
                       part1: bytes, part2: bytes, delay_sec: float,
                       region: str = "us-east-1"):
    """
    Send PUT headers + first chunk (triggering publish_reserve on RGW),
    hold the stream open for `delay_sec` so the reservation ages, then send
    the remaining bytes to trigger publish_commit.
    """
    full_body = (part1 or b"") + (part2 or b"")
    total_len = len(full_body)
    parsed, path, signed_headers = _build_signed_put_headers(
        endpoint, ak, sk, bucket, key, total_len, region, body_for_sig=full_body
    )
    conn = _open_http_conn(parsed, timeout=max(30.0, delay_sec + 30.0))
    try:
        conn.putrequest("PUT", path, skip_host=True)
        for hk, hv in signed_headers.items():
            conn.putheader(hk, hv)
        conn.endheaders()
        if part1:
            conn.send(part1)
        time.sleep(delay_sec)
        if part2:
            conn.send(part2)
        resp = conn.getresponse()
        body = resp.read()
        return resp.status, resp.getheader("ETag", ""), body.decode("utf-8", errors="replace")
    finally:
        conn.close()


def aborted_streaming_put(endpoint: str, ak: str, sk: str, bucket: str, key: str,
                          declared_len: int = 262144,
                          initial_chunk: bytes = b"partial-aborted-payload",
                          pause_sec: float = 0.15,
                          region: str = "us-east-1"):
    """
    Send PUT headers + partial body (< Content-Length) so RGW executes
    publish_reserve, then abruptly close the TCP socket so RGW aborts the
    upload and runs ~reservation_t() -> publish_abort().
    """
    parsed, path, signed_headers = _build_signed_put_headers(
        endpoint, ak, sk, bucket, key, declared_len, region
    )
    conn = _open_http_conn(parsed, timeout=15.0)
    try:
        conn.putrequest("PUT", path, skip_host=True)
        for hk, hv in signed_headers.items():
            conn.putheader(hk, hv)
        conn.endheaders()
        if initial_chunk:
            conn.send(initial_chunk)
        time.sleep(pause_sec)
    except OSError:
        pass
    finally:
        try:
            if conn.sock is not None:
                conn.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        conn.close()


def create_persistent_topic_and_notif(sns, s3, bucket: str, topic_name: str,
                                      push_url: str, notif_id: str) -> str:
    topic_arn = sns.create_topic(
        Name=topic_name,
        Attributes={
            "push-endpoint": push_url,
            "persistent": "true",
            "retry_sleep_duration": "1",
        },
    )["TopicArn"]
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_notification_configuration(
        Bucket=bucket,
        NotificationConfiguration={
            "TopicConfigurations": [
                {
                    "Id": notif_id,
                    "TopicArn": topic_arn,
                    "Events": [
                        "s3:ObjectCreated:*",
                        "s3:ObjectRemoved:*",
                    ],
                }
            ]
        },
    )
    return topic_arn


def cleanup_bucket_and_topic(s3, sns, bucket: str, topic_arn: str):
    if bucket:
        try:
            s3.put_bucket_notification_configuration(
                Bucket=bucket, NotificationConfiguration={}
            )
        except Exception:
            pass
        try:
            uploads = s3.list_multipart_uploads(Bucket=bucket).get("Uploads", [])
            for up in uploads:
                try:
                    s3.abort_multipart_upload(
                        Bucket=bucket, Key=up["Key"], UploadId=up["UploadId"]
                    )
                except Exception:
                    pass
        except Exception:
            pass
        try:
            paginator = s3.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=bucket):
                for obj in page.get("Contents", []):
                    try:
                        s3.delete_object(Bucket=bucket, Key=obj["Key"])
                    except Exception:
                        pass
        except Exception:
            pass
        try:
            s3.delete_bucket(Bucket=bucket)
        except Exception:
            pass
    if topic_arn:
        try:
            sns.delete_topic(TopicArn=topic_arn)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Test 1 (#72212): Concurrent PUTs, aborted/failed PUTs, large metadata,
#                  and DELETEs with zero reservation leaks
# ---------------------------------------------------------------------------

def test_concurrent_puts_aborts_and_deletes(endpoint: str, ak: str, sk: str,
                                            prefix: str,
                                            receiver: NotificationReceiver) -> None:
    log("=== Test 1 (#72212): Concurrent PUTs, aborted/failed PUTs & DELETEs ===")
    s3 = make_boto_client("s3", endpoint, ak, sk)
    sns = make_boto_client("sns", endpoint, ak, sk)
    bucket = f"{prefix}-b1"
    topic_name = f"{prefix}-topic1"
    topic_arn = None
    receiver.clear()

    try:
        topic_arn = create_persistent_topic_and_notif(
            sns, s3, bucket, topic_name, receiver.url, f"{prefix}-notif1"
        )
        initial_stats = get_topic_stats(topic_name)
        assert initial_stats is not None, f"Failed to read topic stats for {topic_name}"
        assert int(initial_stats.get("Reservations", -1)) == 0, (
            f"Expected 0 initial reservations, got {initial_stats}"
        )

        # Seed a sentinel object so If-None-Match:* deterministically aborts after reserve
        sentinel_key = "sentinel-existing"
        s3.put_object(Bucket=bucket, Key=sentinel_key, Body=b"sentinel")
        assert receiver.wait_for(
            lambda evs: sentinel_key in extract_event_keys(evs, bucket, "ObjectCreated:"),
            timeout=20.0,
        ), "Sentinel object creation notification not delivered"
        receiver.clear()

        # 1a. Concurrent valid PUTs interleaved with failed & aborted PUTs
        n_valid = 16
        n_bad_md5 = 8
        n_precond = 8
        n_truncated = 6

        valid_keys = [f"conc-put-{i:02d}" for i in range(n_valid)]
        bad_md5_keys = [f"bad-md5-{i:02d}" for i in range(n_bad_md5)]
        trunc_keys = [f"aborted-stream-{i:02d}" for i in range(n_truncated)]

        work_items = (
            [("put", k) for k in valid_keys]
            + [("bad_md5", k) for k in bad_md5_keys]
            + [("precond", f"precond-{i}") for i in range(n_precond)]
            + [("trunc", k) for k in trunc_keys]
        )

        wrong_md5 = base64.b64encode(hashlib.md5(b"definitely-wrong").digest()).decode("ascii")

        def run_op(item):
            kind, key = item
            cli = make_boto_client("s3", endpoint, ak, sk)
            if kind == "put":
                body = f"payload-for-{key}".encode("utf-8") * 16
                resp = cli.put_object(Bucket=bucket, Key=key, Body=body)
                return kind, key, "OK", resp["ResponseMetadata"]["HTTPStatusCode"]
            if kind == "bad_md5":
                try:
                    cli.put_object(
                        Bucket=bucket,
                        Key=key,
                        Body=b"real-body-mismatching-md5",
                        ContentMD5=wrong_md5,
                    )
                    return kind, key, "UNEXPECTED_OK", 200
                except ClientError as exc:
                    return kind, key, exc.response["Error"]["Code"], exc.response["ResponseMetadata"]["HTTPStatusCode"]
            if kind == "precond":
                try:
                    cli.put_object(
                        Bucket=bucket,
                        Key=sentinel_key,
                        Body=b"should-fail-precondition",
                        IfNoneMatch="*",
                    )
                    return kind, key, "UNEXPECTED_OK", 200
                except ClientError as exc:
                    return kind, key, exc.response["Error"]["Code"], exc.response["ResponseMetadata"]["HTTPStatusCode"]
            if kind == "trunc":
                aborted_streaming_put(endpoint, ak, sk, bucket, key)
                return kind, key, "ABORTED_STREAM", 0
            raise ValueError(kind)

        results = run_concurrent(run_op, work_items, max_workers=len(work_items))
        for kind, key, status, code in results:
            if kind == "put":
                assert status == "OK" and code == 200, (
                    f"Valid concurrent PUT {key} failed: {status} ({code})"
                )
            elif kind == "bad_md5":
                assert status == "BadDigest" and code == 400, (
                    f"Expected BadDigest for {key}, got {status} ({code})"
                )
            elif kind == "precond":
                assert status == "PreconditionFailed" and code == 412, (
                    f"Expected PreconditionFailed for {key}, got {status} ({code})"
                )

        # Wait for all valid PUT notifications to arrive
        ok = receiver.wait_for(
            lambda evs: set(valid_keys).issubset(
                set(extract_event_keys(evs, bucket, "ObjectCreated:"))
            ),
            timeout=30.0,
        )
        got_created = extract_event_keys(receiver.snapshot(), bucket, "ObjectCreated:")
        assert ok, f"Missing ObjectCreated events; expected {valid_keys}, got {got_created}"

        # Assert NO aborted/failed PUT emitted a notification
        for bad_k in bad_md5_keys + trunc_keys:
            assert bad_k not in got_created, (
                f"Aborted/failed PUT {bad_k} erroneously emitted a notification!"
            )

        stats_after_puts = wait_for_topic_drain(topic_name, timeout=30.0)
        log(
            f"  1a PASS: {n_valid} concurrent PUTs notified, "
            f"{n_bad_md5 + n_precond + n_truncated} aborted/failed PUTs cleanly "
            f"released (stats={stats_after_puts})"
        )

        # 1b. Large-metadata PUTs (>4KB default reservation -> triggers larger reserve path)
        receiver.clear()
        large_meta_keys = [f"large-meta-{i:02d}" for i in range(4)]
        big_metadata = {f"k{j:02d}": "v" * 200 for j in range(25)}  # >5KB metadata

        def put_large_meta(k):
            cli = make_boto_client("s3", endpoint, ak, sk)
            resp = cli.put_object(
                Bucket=bucket, Key=k, Body=b"large-meta-payload", Metadata=big_metadata
            )
            return k, resp["ResponseMetadata"]["HTTPStatusCode"]

        lm_results = run_concurrent(put_large_meta, large_meta_keys)
        for k, code in lm_results:
            assert code == 200, f"Large-metadata PUT {k} failed with {code}"

        ok = receiver.wait_for(
            lambda evs: set(large_meta_keys).issubset(
                set(extract_event_keys(evs, bucket, "ObjectCreated:"))
            ),
            timeout=30.0,
        )
        assert ok, "Missing notifications for large-metadata (>4KB) PUTs"
        wait_for_topic_drain(topic_name, timeout=30.0)
        log(f"  1b PASS: {len(large_meta_keys)} large-metadata (>4KB) PUTs notified & drained")

        # 1c. Concurrent DELETEs of all objects
        receiver.clear()
        all_live_keys = [sentinel_key] + valid_keys + large_meta_keys

        def del_obj(k):
            cli = make_boto_client("s3", endpoint, ak, sk)
            resp = cli.delete_object(Bucket=bucket, Key=k)
            return k, resp["ResponseMetadata"]["HTTPStatusCode"]

        del_results = run_concurrent(del_obj, all_live_keys, max_workers=16)
        for k, code in del_results:
            assert code in (200, 204), f"DELETE {k} failed with {code}"

        ok = receiver.wait_for(
            lambda evs: set(all_live_keys).issubset(
                set(extract_event_keys(evs, bucket, "ObjectRemoved:"))
            ),
            timeout=30.0,
        )
        got_deleted = extract_event_keys(receiver.snapshot(), bucket, "ObjectRemoved:")
        assert ok, f"Missing ObjectRemoved events; expected {len(all_live_keys)}, got {len(got_deleted)}"

        final_stats = wait_for_topic_drain(topic_name, timeout=30.0)
        log(
            f"  1c PASS: {len(all_live_keys)} concurrent DELETEs notified & queue drained "
            f"to zero reservations/entries/size (stats={final_stats})"
        )
    finally:
        cleanup_bucket_and_topic(s3, sns, bucket, topic_arn)


# ---------------------------------------------------------------------------
# Test 2 (#74862): Delayed streaming uploads & multi-step MPU interleaved
#                  with concurrent notification writes
# ---------------------------------------------------------------------------

def test_delayed_uploads_and_aged_reservations(endpoint: str, ak: str, sk: str,
                                               prefix: str,
                                               receiver: NotificationReceiver,
                                               age_delay_sec: float) -> None:
    log(
        f"=== Test 2 (#74862): Delayed streaming uploads (age_delay={age_delay_sec:.1f}s) "
        f"& multi-step MPU with concurrent notification writes ==="
    )
    s3 = make_boto_client("s3", endpoint, ak, sk)
    sns = make_boto_client("sns", endpoint, ak, sk)
    bucket = f"{prefix}-b2"
    topic_name = f"{prefix}-topic2"
    topic_arn = None
    receiver.clear()

    try:
        topic_arn = create_persistent_topic_and_notif(
            sns, s3, bucket, topic_name, receiver.url, f"{prefix}-notif2"
        )

        # 2a. Delayed streaming PUTs (publish_reserve -> age -> publish_commit)
        #     interleaved with concurrent foreground PUTs, aborted PUTs & DELETEs
        n_slow = 4
        n_bg_puts = 12
        n_bg_aborts = 6
        slow_keys = [f"slow-aged-put-{i:02d}" for i in range(n_slow)]
        bg_keys = [f"bg-put-{i:02d}" for i in range(n_bg_puts)]
        slow_payloads = {
            k: (f"head-{k}-".encode("utf-8") * 512, f"tail-{k}-".encode("utf-8") * 512)
            for k in slow_keys
        }
        wrong_md5 = base64.b64encode(hashlib.md5(b"wrong-bg").digest()).decode("ascii")

        def run_slow_put(k):
            p1, p2 = slow_payloads[k]
            status, etag, err_body = slow_streaming_put(
                endpoint, ak, sk, bucket, k, p1, p2, age_delay_sec
            )
            return k, status, etag, err_body

        def run_bg_traffic():
            # Wait briefly so slow PUTs have already called publish_reserve
            time.sleep(min(0.5, age_delay_sec / 4.0))

            def bg_put(k):
                cli = make_boto_client("s3", endpoint, ak, sk)
                resp = cli.put_object(Bucket=bucket, Key=k, Body=f"bg-{k}".encode("utf-8") * 32)
                return resp["ResponseMetadata"]["HTTPStatusCode"]

            def bg_abort(i):
                cli = make_boto_client("s3", endpoint, ak, sk)
                try:
                    cli.put_object(
                        Bucket=bucket,
                        Key=f"bg-bad-{i}",
                        Body=b"mismatch",
                        ContentMD5=wrong_md5,
                    )
                    return 200
                except ClientError as exc:
                    return exc.response["ResponseMetadata"]["HTTPStatusCode"]

            codes_put = run_concurrent(bg_put, bg_keys, max_workers=8)
            assert all(c == 200 for c in codes_put), f"Background PUT failed: {codes_put}"
            codes_ab = run_concurrent(bg_abort, list(range(n_bg_aborts)), max_workers=6)
            assert all(c == 400 for c in codes_ab), f"Background BadDigest unexpected: {codes_ab}"

        with concurrent.futures.ThreadPoolExecutor(max_workers=n_slow + 1) as ex:
            slow_futs = [ex.submit(run_slow_put, k) for k in slow_keys]
            bg_fut = ex.submit(run_bg_traffic)
            bg_fut.result()
            slow_results = [f.result() for f in slow_futs]

        for k, status, etag, err_body in slow_results:
            assert status == 200, (
                f"Delayed streaming PUT {k} failed after {age_delay_sec}s: "
                f"status={status} body={err_body!r}"
            )
            # Verify object integrity
            p1, p2 = slow_payloads[k]
            expected = p1 + p2
            got = s3.get_object(Bucket=bucket, Key=k)["Body"].read()
            assert got == expected, f"Payload mismatch on delayed PUT {k}"

        expected_created = set(slow_keys) | set(bg_keys)
        ok = receiver.wait_for(
            lambda evs: expected_created.issubset(
                set(extract_event_keys(evs, bucket, "ObjectCreated:"))
            ),
            timeout=30.0,
        )
        got_created = set(extract_event_keys(receiver.snapshot(), bucket, "ObjectCreated:"))
        assert ok, (
            f"Missing notifications after delayed uploads: "
            f"missing={sorted(expected_created - got_created)}"
        )

        stats_2a = wait_for_topic_drain(topic_name, timeout=30.0)
        log(
            f"  2a PASS: {n_slow} delayed PUTs ({age_delay_sec:.1f}s) + "
            f"{n_bg_puts} concurrent PUTs + {n_bg_aborts} aborts committed & "
            f"drained cleanly (stats={stats_2a})"
        )

        # 2b. Multi-step Multipart Upload (completed + aborted) with concurrent writes
        receiver.clear()
        mpu_key = "multi-step-mpu-obj"
        aborted_mpu_key = "aborted-mpu-obj"
        part_size = 5 * 1024 * 1024  # 5 MiB minimum S3 non-final MPU part size
        part1_data = b"A" * part_size
        part2_data = b"B" * 65536

        up_ok = s3.create_multipart_upload(Bucket=bucket, Key=mpu_key)["UploadId"]
        up_ab = s3.create_multipart_upload(Bucket=bucket, Key=aborted_mpu_key)["UploadId"]

        et1 = s3.upload_part(
            Bucket=bucket, Key=mpu_key, UploadId=up_ok, PartNumber=1, Body=part1_data
        )["ETag"]
        s3.upload_part(
            Bucket=bucket, Key=aborted_mpu_key, UploadId=up_ab, PartNumber=1, Body=b"abort-me"
        )

        # Interleave concurrent notification-producing writes before completing MPU
        interleaved_keys = [f"mpu-interleave-{i:02d}" for i in range(6)]
        run_concurrent(
            lambda k: make_boto_client("s3", endpoint, ak, sk).put_object(
                Bucket=bucket, Key=k, Body=b"interleaved"
            ),
            interleaved_keys,
        )
        time.sleep(min(2.0, age_delay_sec))

        et2 = s3.upload_part(
            Bucket=bucket, Key=mpu_key, UploadId=up_ok, PartNumber=2, Body=part2_data
        )["ETag"]

        s3.abort_multipart_upload(Bucket=bucket, Key=aborted_mpu_key, UploadId=up_ab)
        s3.complete_multipart_upload(
            Bucket=bucket,
            Key=mpu_key,
            UploadId=up_ok,
            MultipartUpload={
                "Parts": [
                    {"PartNumber": 1, "ETag": et1},
                    {"PartNumber": 2, "ETag": et2},
                ]
            },
        )

        # Verify completed MPU object length & checksum
        got_mpu = s3.get_object(Bucket=bucket, Key=mpu_key)["Body"].read()
        assert len(got_mpu) == len(part1_data) + len(part2_data)
        assert hashlib.sha256(got_mpu).hexdigest() == hashlib.sha256(part1_data + part2_data).hexdigest()

        expected_2b = set(interleaved_keys) | {mpu_key}
        ok = receiver.wait_for(
            lambda evs: expected_2b.issubset(
                set(extract_event_keys(evs, bucket, "ObjectCreated:"))
            ),
            timeout=30.0,
        )
        got_2b = set(extract_event_keys(receiver.snapshot(), bucket, "ObjectCreated:"))
        assert ok, f"Missing MPU/interleaved notifications: missing={sorted(expected_2b - got_2b)}"
        assert aborted_mpu_key not in got_2b, "Aborted MPU must not emit ObjectCreated event"

        final_stats = wait_for_topic_drain(topic_name, timeout=30.0)
        log(
            f"  2b PASS: multi-step MPU + aborted MPU + concurrent writes notified "
            f"& drained with zero leaked reservations (stats={final_stats})"
        )
    finally:
        cleanup_bucket_and_topic(s3, sns, bucket, topic_arn)


def resolve_age_delay(cli_delay) -> float:
    if cli_delay is not None:
        return float(cli_delay)
    env_delay = os.environ.get("RGW_NOTIFY_AGE_DELAY_SEC")
    if env_delay:
        return float(env_delay)
    env_ttl = os.environ.get("RGW_NOTIFY_RESERVATION_TTL_SEC")
    if env_ttl:
        try:
            ttl_val = float(env_ttl)
            if ttl_val > 0:
                return ttl_val + 2.0
        except ValueError:
            pass
    # Default fast delay; set rgw_percolator_notify_reservation_ttl_sec=3 on RGW
    # together with RGW_NOTIFY_RESERVATION_TTL_SEC=3 or --age-delay 130 to force
    # full post-TTL expiration + re-reserve on the 120s default TTL.
    return 4.0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Live tests for RGW Percolator-backed Notification Publish Reserve/Commit 2PC"
    )
    parser.add_argument("--endpoint", default=None, help="RGW HTTP endpoint URL")
    parser.add_argument(
        "--receiver-host",
        default=os.environ.get("RGW_NOTIFY_RECEIVER_HOST", "127.0.0.1"),
        help="Host/IP where embedded HTTP push receiver listens (must be reachable by RGW)",
    )
    parser.add_argument(
        "--age-delay",
        type=float,
        default=None,
        help="Delay in seconds between PUT headers/first chunk and final chunk (default: TTL+2s or 4s)",
    )
    args = parser.parse_args()

    endpoint = (args.endpoint or detect_endpoint()).rstrip("/")
    age_delay = resolve_age_delay(args.age_delay)
    prefix = f"perc-notify-{uuid.uuid4().hex[:8]}"
    log(
        f"Using RGW endpoint={endpoint} receiver_host={args.receiver_host} "
        f"age_delay={age_delay:.1f}s prefix={prefix}"
    )

    receiver = NotificationReceiver(bind_host=args.receiver_host)
    log(f"Embedded notification receiver listening at {receiver.url}")

    test_uid = None
    try:
        test_uid, ak, sk = ensure_test_user(prefix)

        test_concurrent_puts_aborts_and_deletes(endpoint, ak, sk, prefix, receiver)
        test_delayed_uploads_and_aged_reservations(
            endpoint, ak, sk, prefix, receiver, age_delay
        )

        log("ALL TESTS PASSED!")
        return 0
    finally:
        receiver.close()
        delete_user_best_effort(test_uid)


if __name__ == "__main__":
    sys.exit(main())
