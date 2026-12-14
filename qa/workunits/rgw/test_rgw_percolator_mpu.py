#!/usr/bin/env python3
"""
End-to-end live S3 / RADOS / Lifecycle / TSO-failover workunit verifying
Percolator-guarded Multipart Upload (MPU) completions in RGW
(`rgw_percolator_mpu_guard`), building on `librados-tso` (PR #75316) and
`cls_percolator` / `librados-percolator` (PR #75344).

Tests:
  T1: Normal MPU lifecycle + durable idempotent Complete retry even after
      target object overwrite and deletion (unversioned bucket).
  T2: Normal MPU Abort + post-abort Complete fencing.
  T3: Post-COMPLETED crash-before-.meta-delete protection (#80896 / #72098):
      restore .meta with xattrs/omap, invoke Abort + GC drain, verify 404
      NoSuchUpload and 100% intact GetObject payload & SHA-256.
  T4: Real post-head-write crash in COMPLETING (via
      rgw_percolator_mpu_inject_post_head_error) on BOTH unversioned and
      versioned buckets: Abort refused (503) with zero GC, then retried
      Complete recovers forward COMPLETING -> COMPLETED returning the exact
      same ETag and VersionId with strictly 1 object version.
  T5: Precondition failure (If-None-Match: *) safely reverts COMPLETING -> OPEN,
      allowing clean retry once conflicting key is removed.
  T6: Part re-upload (past_prefixes) racing with post-head COMPLETING crash:
      retried Complete recovers forward without deferred part-history GC or
      cleanup_orphaned_parts deleting the live head's original part prefix.
  T7: Concurrent CompleteMultipartUpload vs AbortMultipartUpload barrier stress
      race across N uploads + GC drain: strictly one winner per upload, zero
      corrupted/missing parts.
  T8: Lifecycle AbortIncompleteMultipartUpload (radosgw-admin lc process)
      protects COMPLETING and post-COMPLETED stale-.meta uploads while
      aborting genuinely expired OPEN uploads.
  T9: Live ceph-tso leader SIGKILL failover mid-MPU-workload (when --tso-asok /
      --tso-pids or --manage-tso is enabled).
"""

import argparse
import hashlib
import json
import os
import signal
import shutil
import subprocess
import threading
import time
import uuid

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def make_payload(seed: str, size: int) -> bytes:
    """Deterministic pseudo-random bytes of exact length `size`."""
    out = bytearray()
    counter = 0
    while len(out) < size:
        block = hashlib.sha256(f"{seed}:{counter}".encode("utf-8")).digest()
        out.extend(block)
        counter += 1
    return bytes(out[:size])


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class RadosAdminHelper:
    """Thin wrapper around `rados`, `radosgw-admin`, and `ceph` CLIs."""

    def __init__(self, rados_bin: str, rgw_admin_bin: str, ceph_bin: str,
                 ceph_conf: str, keyring: str, perc_pool: str,
                 rgw_asok: str = ""):
        self.rados_bin = shutil.which(rados_bin) if rados_bin else None
        self.rgw_admin_bin = shutil.which(rgw_admin_bin) if rgw_admin_bin else None
        self.ceph_bin = shutil.which(ceph_bin) if ceph_bin else None
        self.ceph_conf = ceph_conf
        self.keyring = keyring
        self.perc_pool = perc_pool
        self.rgw_asok = rgw_asok

    def _conf_args(self):
        args = []
        if self.ceph_conf:
            args += ["-c", self.ceph_conf]
        if self.keyring:
            args += ["-k", self.keyring]
        return args

    def run_rados(self, args, check=True, input_bytes=None):
        cmd = [self.rados_bin] + self._conf_args() + args
        return subprocess.run(
            cmd, input=input_bytes, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, check=check,
        )

    def run_rgw_admin(self, args, check=True):
        cmd = [self.rgw_admin_bin] + self._conf_args() + args
        return subprocess.run(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=check,
        )

    def run_ceph(self, args, check=True, use_conf=True):
        cmd = [self.ceph_bin]
        if use_conf:
            if self.ceph_conf:
                cmd += ["-c", self.ceph_conf]
            if self.keyring:
                cmd += ["--keyring", self.keyring]
        cmd += args
        return subprocess.run(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=check,
        )

    def set_rgw_config(self, key: str, value: str):
        assert self.rgw_asok, "--rgw-asok is required for dynamic fault-injection tests"
        res = self.run_ceph(
            ["--admin-daemon", self.rgw_asok, "config", "set", key, str(value)],
            check=False,
            use_conf=False,
        )
        if res.returncode != 0:
            raise RuntimeError(
                f"ceph admin-daemon config set {key}={value} failed ({res.returncode}): "
                f"stdout={res.stdout.decode('utf-8', errors='replace')} "
                f"stderr={res.stderr.decode('utf-8', errors='replace')}"
            )
        return res.stdout.decode("utf-8", errors="replace")

    def gc_drain(self):
        if self.rgw_admin_bin:
            self.run_rgw_admin(["gc", "process", "--include-all"], check=False)

    def lc_process_bucket(self, bucket: str):
        assert self.rgw_admin_bin, "radosgw-admin is required for LC test"
        res = self.run_rgw_admin(["lc", "process", f"--bucket={bucket}"], check=False)
        if res.returncode != 0:
            raise RuntimeError(
                f"radosgw-admin lc process failed ({res.returncode}): "
                f"{res.stderr.decode('utf-8', errors='replace')}"
            )

    def get_bucket_id(self, bucket: str) -> str:
        res = self.run_rgw_admin(["bucket", "stats", f"--bucket={bucket}"])
        info = json.loads(res.stdout.decode("utf-8"))
        return info["id"]

    def get_pool_names(self):
        """Return (control_pool, index_pool, data_pool, data_extra_pool) from zone params."""
        res = self.run_rgw_admin(["zone", "get"], check=False)
        if res.returncode != 0 or not res.stdout:
            return (
                "default.rgw.control",
                "default.rgw.buckets.index",
                "default.rgw.buckets.data",
                "default.rgw.buckets.non-ec",
            )
        zp = json.loads(res.stdout.decode("utf-8"))
        ctrl = zp.get("control_pool", "default.rgw.control")
        index_pool = "default.rgw.buckets.index"
        data_pool = "default.rgw.buckets.data"
        extra_pool = "default.rgw.buckets.non-ec"
        for p in zp.get("placement_pools", []):
            val = p.get("val", {})
            if val.get("index_pool"):
                index_pool = val["index_pool"]
            sc = val.get("storage_classes", {}).get("STANDARD", {})
            if sc.get("data_pool"):
                data_pool = sc["data_pool"]
            if val.get("data_extra_pool"):
                extra_pool = val["data_extra_pool"]
            break
        return ctrl, index_pool, data_pool, extra_pool

    def list_omap_keys(self, pool: str, oid: str):
        res = self.run_rados(["-p", pool, "listomapkeys", oid], check=False)
        if res.returncode != 0:
            return []
        return [ln for ln in res.stdout.decode("utf-8", errors="replace").splitlines() if ln]

    def get_percolator_mpu_state(self, bucket_id: str, upload_id: str):
        """Inspect newest committed W:<len>:state:<~ts> OMAP entry on perc.s3.mpu.*."""
        oid = f"perc.s3.mpu.{bucket_id}.{upload_id}"
        # Newest-first ~ts ordering: first W:00000005:state: entry holds the latest state
        # in short_value (all state strings OPEN/COMPLETING/COMPLETED/ABORTED are <= 10 B).
        keys = self.list_omap_keys(self.perc_pool, oid)
        state_wkeys = sorted(k for k in keys if k.startswith("W:00000005:state:"))
        if not state_wkeys:
            return None
        val_res = self.run_rados(["-p", self.perc_pool, "getomapval", oid, state_wkeys[0], "-"], check=False)
        if val_res.returncode != 0:
            return None
        raw = val_res.stdout
        for st in (b"COMPLETED", b"COMPLETING", b"ABORTED", b"OPEN"):
            if st in raw:
                return st.decode("ascii")
        return None

    def obj_marker_exists(self, bucket_id: str, obj_key: str) -> bool:
        oid = f"perc.s3.obj.{bucket_id}.{obj_key}"
        keys = self.list_omap_keys(self.perc_pool, oid)
        return any(k.startswith("W:") for k in keys)

    def find_meta_rados_oid(self, extra_pool: str, bucket_id: str, obj_key: str, upload_id: str):
        """Locate the multipart .meta RADOS object in data_extra_pool."""
        res = self.run_rados(["-p", extra_pool, "ls"], check=False)
        if res.returncode != 0:
            return None
        suffix = f"{upload_id}.meta"
        for line in res.stdout.decode("utf-8", errors="replace").splitlines():
            if line.endswith(suffix) and bucket_id in line:
                return line.strip()
        return None

    def snapshot_meta_obj(self, extra_pool: str, meta_oid: str,
                          index_pool: str = "", bucket_id: str = "", upload_id: str = ""):
        """Capture full body, xattrs, OMAP, and optional bucket index entry of .meta."""
        body = self.run_rados(["-p", extra_pool, "get", meta_oid, "-"]).stdout
        xattr_names = self.run_rados(
            ["-p", extra_pool, "listxattr", meta_oid]
        ).stdout.decode("utf-8", errors="replace").splitlines()
        xattrs = {}
        for xn in xattr_names:
            xn = xn.strip()
            if not xn or xn.startswith("lock."):
                continue
            xattrs[xn] = self.run_rados(
                ["-p", extra_pool, "getxattr", meta_oid, xn]
            ).stdout
        omap_keys = self.run_rados(
            ["-p", extra_pool, "listomapkeys", meta_oid]
        ).stdout.decode("utf-8", errors="replace").splitlines()
        omap = {}
        for ok in omap_keys:
            ok = ok.strip()
            if not ok:
                continue
            omap[ok] = self.run_rados(
                ["-p", extra_pool, "getomapval", meta_oid, ok, "-"]
            ).stdout

        bi_entries = []
        if index_pool and bucket_id and upload_id:
            bi_oids = [
                ln.strip() for ln in self.run_rados(
                    ["-p", index_pool, "ls"], check=False
                ).stdout.decode("utf-8", errors="replace").splitlines()
                if f".dir.{bucket_id}" in ln
            ]
            suffix = f"{upload_id}.meta"
            for bi_oid in bi_oids:
                bkeys = self.run_rados(
                    ["-p", index_pool, "listomapkeys", bi_oid], check=False
                ).stdout.decode("utf-8", errors="replace").splitlines()
                for bk in bkeys:
                    if bk.endswith(suffix):
                        val = self.run_rados(
                            ["-p", index_pool, "getomapval", bi_oid, bk, "-"]
                        ).stdout
                        bi_entries.append((bi_oid, bk, val))
        return {"body": body, "xattrs": xattrs, "omap": omap, "bi_entries": bi_entries}

    def restore_meta_obj(self, extra_pool: str, meta_oid: str, snap: dict,
                         index_pool: str = ""):
        """Restore a snapshotted .meta object (and optional bucket index entry)."""
        self.run_rados(
            ["-p", extra_pool, "put", meta_oid, "-"],
            input_bytes=snap["body"],
        )
        for xn, xv in snap["xattrs"].items():
            self.run_rados(
                ["-p", extra_pool, "setxattr", meta_oid, xn],
                input_bytes=xv,
            )
        for ok, ov in snap["omap"].items():
            self.run_rados(
                ["-p", extra_pool, "setomapval", meta_oid, ok],
                input_bytes=ov,
            )
        if index_pool:
            for bi_oid, bk, bv in snap.get("bi_entries", []):
                self.run_rados(
                    ["-p", index_pool, "setomapval", bi_oid, bk],
                    input_bytes=bv,
                )


def upload_3_parts(s3, bucket: str, key: str, upload_id: str, seed: str,
                   part_size: int = 5 * 1024 * 1024, last_size: int = 128 * 1024):
    p1 = make_payload(f"{seed}:p1", part_size)
    p2 = make_payload(f"{seed}:p2", part_size)
    p3 = make_payload(f"{seed}:p3", last_size)
    parts = []
    for idx, data in enumerate((p1, p2, p3), start=1):
        resp = s3.upload_part(
            Bucket=bucket, Key=key, UploadId=upload_id,
            PartNumber=idx, Body=data,
        )
        parts.append({"PartNumber": idx, "ETag": resp["ETag"]})
    full = p1 + p2 + p3
    return parts, full, sha256_hex(full)


def assert_get_exact(s3, bucket: str, key: str, expected_len: int,
                     expected_sha: str, version_id: str = None):
    kwargs = {"Bucket": bucket, "Key": key}
    if version_id:
        kwargs["VersionId"] = version_id
    resp = s3.get_object(**kwargs)
    body = resp["Body"].read()
    assert len(body) == expected_len, f"Size mismatch for {key}: {len(body)} != {expected_len}"
    actual_sha = sha256_hex(body)
    assert actual_sha == expected_sha, f"SHA-256 mismatch for {key}: {actual_sha} != {expected_sha}"
    return resp


def test_1_normal_lifecycle_and_durable_idempotency(s3, helper, bucket, bucket_id):
    print("[T1] Normal MPU lifecycle + durable idempotent Complete retry after overwrite & delete...")
    key = f"t1-normal-{uuid.uuid4().hex[:8]}"
    uid = s3.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]

    st = helper.get_percolator_mpu_state(bucket_id, uid)
    assert st == "OPEN", f"Expected Percolator state OPEN after init, got {st}"

    parts, full, expected_sha = upload_3_parts(s3, bucket, key, uid, "t1")
    comp = s3.complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=uid,
        MultipartUpload={"Parts": parts},
    )
    etag = comp["ETag"]
    assert_get_exact(s3, bucket, key, len(full), expected_sha)

    st = helper.get_percolator_mpu_state(bucket_id, uid)
    assert st == "COMPLETED", f"Expected COMPLETED after complete, got {st}"
    assert helper.obj_marker_exists(bucket_id, key), "Expected perc.s3.obj.* marker after complete"

    # Idempotent retry immediately
    retry1 = s3.complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=uid,
        MultipartUpload={"Parts": parts},
    )
    assert retry1["ETag"] == etag, f"Idempotent retry ETag mismatch: {retry1['ETag']} != {etag}"

    # Overwrite target object with a completely different PutObject, then retry Complete
    s3.put_object(Bucket=bucket, Key=key, Body=b"overwritten-payload")
    retry2 = s3.complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=uid,
        MultipartUpload={"Parts": parts},
    )
    assert retry2["ETag"] == etag, f"Post-overwrite retry ETag mismatch: {retry2['ETag']} != {etag}"

    # Delete target object completely, then retry Complete
    s3.delete_object(Bucket=bucket, Key=key)
    retry3 = s3.complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=uid,
        MultipartUpload={"Parts": parts},
    )
    assert retry3["ETag"] == etag, f"Post-delete retry ETag mismatch: {retry3['ETag']} != {etag}"

    # Wrong part ETag must return NoSuchUpload
    bad_parts = list(parts)
    bad_parts[0] = {"PartNumber": 1, "ETag": '"' + ("0" * 32) + '"'}
    try:
        s3.complete_multipart_upload(
            Bucket=bucket, Key=key, UploadId=uid,
            MultipartUpload={"Parts": bad_parts},
        )
        raise AssertionError("Complete with wrong ETag unexpectedly succeeded")
    except ClientError as e:
        assert e.response["Error"]["Code"] == "NoSuchUpload", f"Unexpected error: {e}"

    # Post-complete Abort must return NoSuchUpload
    try:
        s3.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=uid)
        raise AssertionError("Abort after Complete unexpectedly succeeded")
    except ClientError as e:
        assert e.response["Error"]["Code"] == "NoSuchUpload", f"Unexpected error: {e}"

    print("  PASS [T1]")


def test_2_normal_abort_and_fencing(s3, helper, bucket, bucket_id):
    print("[T2] Normal MPU Abort + post-abort Complete fencing...")
    key = f"t2-abort-{uuid.uuid4().hex[:8]}"
    uid = s3.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
    parts, _, _ = upload_3_parts(s3, bucket, key, uid, "t2", part_size=5 * 1024 * 1024, last_size=64 * 1024)

    s3.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=uid)
    st = helper.get_percolator_mpu_state(bucket_id, uid)
    assert st == "ABORTED", f"Expected ABORTED after abort, got {st}"

    # Complete after Abort must fail with NoSuchUpload and never expose object
    try:
        s3.complete_multipart_upload(
            Bucket=bucket, Key=key, UploadId=uid,
            MultipartUpload={"Parts": parts},
        )
        raise AssertionError("Complete after Abort unexpectedly succeeded")
    except ClientError as e:
        assert e.response["Error"]["Code"] == "NoSuchUpload", f"Unexpected error: {e}"

    try:
        s3.head_object(Bucket=bucket, Key=key)
        raise AssertionError("Object unexpectedly exists after aborted upload")
    except ClientError as e:
        assert e.response["ResponseMetadata"]["HTTPStatusCode"] == 404

    # Second Abort returns NoSuchUpload
    try:
        s3.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=uid)
        raise AssertionError("Second Abort unexpectedly succeeded")
    except ClientError as e:
        assert e.response["Error"]["Code"] == "NoSuchUpload", f"Unexpected error: {e}"

    print("  PASS [T2]")


def test_3_crash_before_meta_delete_protection(s3, helper, bucket, bucket_id, extra_pool):
    print("[T3] Post-COMPLETED crash-before-.meta-delete protection (#80896 / #72098)...")
    key = f"t3-crash-meta-{uuid.uuid4().hex[:8]}"
    uid = s3.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
    parts, full, expected_sha = upload_3_parts(s3, bucket, key, uid, "t3")

    meta_oid = helper.find_meta_rados_oid(extra_pool, bucket_id, key, uid)
    assert meta_oid, f"Could not find .meta RADOS object for {uid} in {extra_pool}"
    snap = helper.snapshot_meta_obj(extra_pool, meta_oid)

    s3.complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=uid,
        MultipartUpload={"Parts": parts},
    )
    assert_get_exact(s3, bucket, key, len(full), expected_sha)

    # Restore .meta to simulate crash right after COMPLETED before .meta deletion
    helper.restore_meta_obj(extra_pool, meta_oid, snap)

    try:
        s3.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=uid)
        raise AssertionError("Abort unexpectedly succeeded on COMPLETED upload with restored .meta!")
    except ClientError as e:
        assert e.response["Error"]["Code"] == "NoSuchUpload", f"Unexpected error: {e}"

    helper.gc_drain()
    assert_get_exact(s3, bucket, key, len(full), expected_sha)
    print("  PASS [T3]")


def test_4_post_head_completing_crash_and_forward_recovery(s3, helper, bucket, bucket_id, versioned: bool):
    mode = "versioned" if versioned else "unversioned"
    print(f"[T4-{mode}] Real post-head crash in COMPLETING + Abort block + forward recovery...")
    key = f"t4-completing-{mode}-{uuid.uuid4().hex[:8]}"
    uid = s3.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
    parts, full, expected_sha = upload_3_parts(s3, bucket, key, uid, f"t4-{mode}")

    # Inject error right after write_meta() while Percolator state is COMPLETING
    helper.set_rgw_config("rgw_percolator_mpu_inject_post_head_error", "-5")
    try:
        try:
            s3.complete_multipart_upload(
                Bucket=bucket, Key=key, UploadId=uid,
                MultipartUpload={"Parts": parts},
            )
            raise AssertionError("Expected injected post-head error from CompleteMultipartUpload")
        except ClientError as e:
            status_code = e.response["ResponseMetadata"]["HTTPStatusCode"]
            assert status_code >= 500, f"Expected 5xx injected failure, got {e}"
    finally:
        helper.set_rgw_config("rgw_percolator_mpu_inject_post_head_error", "0")

    # Verify Percolator is stuck in COMPLETING and head object is already live
    st = helper.get_percolator_mpu_state(bucket_id, uid)
    assert st == "COMPLETING", f"Expected COMPLETING after injected post-head failure, got {st}"
    head = s3.head_object(Bucket=bucket, Key=key)
    orig_etag = head["ETag"]
    orig_ver = head.get("VersionId")
    if versioned:
        assert orig_ver and orig_ver != "null", f"Expected version_id in versioned bucket, got {orig_ver}"
    assert_get_exact(s3, bucket, key, len(full), expected_sha, version_id=orig_ver)

    # Abort MUST be refused with 503 ServiceUnavailable and MUST NOT GC any parts
    try:
        s3.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=uid)
        raise AssertionError("Abort unexpectedly succeeded while upload is COMPLETING!")
    except ClientError as e:
        code = e.response["Error"]["Code"]
        status_code = e.response["ResponseMetadata"]["HTTPStatusCode"]
        assert status_code == 503 or code == "ServiceUnavailable", f"Expected 503 ServiceUnavailable, got {e}"

    helper.gc_drain()
    assert_get_exact(s3, bucket, key, len(full), expected_sha, version_id=orig_ver)

    # Retry CompleteMultipartUpload with same parts -> MUST recover forward COMPLETING -> COMPLETED
    rec = s3.complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=uid,
        MultipartUpload={"Parts": parts},
    )
    assert rec["ETag"] == orig_etag, f"Recovered ETag mismatch: {rec['ETag']} != {orig_etag}"
    if versioned:
        assert rec.get("VersionId") == orig_ver, (
            f"Recovered VersionId mismatch (duplicate version created?!): "
            f"{rec.get('VersionId')} != {orig_ver}"
        )
        vers = s3.list_object_versions(Bucket=bucket, Prefix=key).get("Versions", [])
        matching = [v for v in vers if v["Key"] == key]
        assert len(matching) == 1, f"Expected strictly 1 version after recovery, found {len(matching)}: {matching}"

    st = helper.get_percolator_mpu_state(bucket_id, uid)
    assert st == "COMPLETED", f"Expected COMPLETED after forward recovery, got {st}"
    assert helper.obj_marker_exists(bucket_id, key), "Expected perc.s3.obj.* marker after forward recovery"

    helper.gc_drain()
    assert_get_exact(s3, bucket, key, len(full), expected_sha, version_id=orig_ver)
    print(f"  PASS [T4-{mode}]")


def test_5_precondition_failure_reverts_completing_to_open(s3, helper, bucket, bucket_id):
    print("[T5] Precondition failure (If-None-Match: *) reverts COMPLETING -> OPEN...")
    key = f"t5-precond-{uuid.uuid4().hex[:8]}"
    s3.put_object(Bucket=bucket, Key=key, Body=b"existing-blocker")

    uid = s3.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
    parts, full, expected_sha = upload_3_parts(s3, bucket, key, uid, "t5")

    try:
        s3.complete_multipart_upload(
            Bucket=bucket, Key=key, UploadId=uid,
            MultipartUpload={"Parts": parts},
            IfNoneMatch="*",
        )
        raise AssertionError("Complete with If-None-Match: * unexpectedly succeeded over existing key")
    except ClientError as e:
        assert e.response["ResponseMetadata"]["HTTPStatusCode"] == 412, f"Expected 412, got {e}"

    # State MUST have reverted cleanly back to OPEN
    st = helper.get_percolator_mpu_state(bucket_id, uid)
    assert st == "OPEN", f"Expected COMPLETING -> OPEN revert on 412, got {st}"

    # Remove blocker and retry Complete with If-None-Match: * -> must succeed!
    s3.delete_object(Bucket=bucket, Key=key)
    s3.complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=uid,
        MultipartUpload={"Parts": parts},
        IfNoneMatch="*",
    )
    st = helper.get_percolator_mpu_state(bucket_id, uid)
    assert st == "COMPLETED", f"Expected COMPLETED after retry, got {st}"
    assert_get_exact(s3, bucket, key, len(full), expected_sha)
    print("  PASS [T5]")


def test_6_part_reupload_past_prefixes_and_recovery(s3, helper, bucket, bucket_id):
    print("[T6] Part re-upload (past_prefixes) + post-head COMPLETING crash + recovery...")
    key = f"t6-reupload-{uuid.uuid4().hex[:8]}"
    uid = s3.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
    parts, full, expected_sha = upload_3_parts(s3, bucket, key, uid, "t6")

    # Inject post-head error so head points to original Part 1 prefix while state is COMPLETING
    helper.set_rgw_config("rgw_percolator_mpu_inject_post_head_error", "-5")
    try:
        try:
            s3.complete_multipart_upload(
                Bucket=bucket, Key=key, UploadId=uid,
                MultipartUpload={"Parts": parts},
            )
            raise AssertionError("Expected injected post-head error")
        except ClientError as e:
            assert e.response["ResponseMetadata"]["HTTPStatusCode"] >= 500
    finally:
        helper.set_rgw_config("rgw_percolator_mpu_inject_post_head_error", "0")

    # Re-upload Part 1 with identical bytes (same ETag, NEW RADOS prefix -> old prefix moves to past_prefixes!)
    p1_reupload = make_payload("t6:p1", 5 * 1024 * 1024)
    r1 = s3.upload_part(Bucket=bucket, Key=key, UploadId=uid, PartNumber=1, Body=p1_reupload)
    assert r1["ETag"] == parts[0]["ETag"]

    # Retry Complete -> recovers forward COMPLETING -> COMPLETED, deletes .meta & cleans orphaned re-uploaded part
    # MUST NOT GC the live head's original Part 1 prefix (which is now in past_prefixes)!
    s3.complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=uid,
        MultipartUpload={"Parts": parts},
    )
    helper.gc_drain()
    assert_get_exact(s3, bucket, key, len(full), expected_sha)
    print("  PASS [T6]")


def test_7_concurrent_complete_vs_abort_stress(s3, helper, bucket, bucket_id, iterations: int):
    print(f"[T7] Concurrent Complete vs Abort barrier stress race ({iterations} iterations)...")
    complete_wins = 0
    abort_wins = 0

    for i in range(iterations):
        key = f"t7-race-{i}-{uuid.uuid4().hex[:6]}"
        uid = s3.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
        parts, full, expected_sha = upload_3_parts(
            s3, bucket, key, uid, f"t7-{i}",
            part_size=5 * 1024 * 1024, last_size=64 * 1024,
        )

        barrier = threading.Barrier(2)
        results = {}

        def do_complete():
            barrier.wait()
            try:
                resp = s3.complete_multipart_upload(
                    Bucket=bucket, Key=key, UploadId=uid,
                    MultipartUpload={"Parts": parts},
                )
                results["complete"] = ("OK", resp["ETag"])
            except ClientError as e:
                results["complete"] = ("ERR", e.response["Error"]["Code"])

        def do_abort():
            barrier.wait()
            try:
                s3.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=uid)
                results["abort"] = ("OK", None)
            except ClientError as e:
                results["abort"] = ("ERR", e.response["Error"]["Code"])

        t1 = threading.Thread(target=do_complete)
        t2 = threading.Thread(target=do_abort)
        t1.start()
        t2.start()
        t1.join()
        t2.join()

        c_ok = results["complete"][0] == "OK"
        a_ok = results["abort"][0] == "OK"
        assert not (c_ok and a_ok), f"Iteration {i}: BOTH Complete and Abort succeeded! {results}"

        # If Abort got 503 ServiceUnavailable because Complete was in flight, Complete must have won
        # (or if Complete got 500/503 due to lock contention while Abort won, Abort won).
        assert c_ok or a_ok, f"Iteration {i}: NEITHER Complete nor Abort won! {results}"

        helper.gc_drain()
        st = helper.get_percolator_mpu_state(bucket_id, uid)
        if c_ok:
            complete_wins += 1
            assert st == "COMPLETED", f"Iteration {i}: Complete won but state={st}"
            assert_get_exact(s3, bucket, key, len(full), expected_sha)
        else:
            abort_wins += 1
            assert st == "ABORTED", f"Iteration {i}: Abort won but state={st}"
            try:
                s3.head_object(Bucket=bucket, Key=key)
                raise AssertionError(f"Iteration {i}: Abort won but object exists!")
            except ClientError as e:
                assert e.response["ResponseMetadata"]["HTTPStatusCode"] == 404

    print(f"  PASS [T7] (complete_wins={complete_wins}, abort_wins={abort_wins})")


def test_8_lifecycle_abort_incomplete_protection(s3, helper, bucket, bucket_id, extra_pool, index_pool):
    print("[T8] Lifecycle AbortIncompleteMultipartUpload guards COMPLETING & COMPLETED stale .meta...")
    # Prepare MPU-A, MPU-B, and MPU-C BEFORE installing the 1-second LC rule so
    # background LC workers cannot race with upload setup.

    # MPU-A: stuck in COMPLETING after head write
    key_a = f"t8-lc-completing-{uuid.uuid4().hex[:6]}"
    uid_a = s3.create_multipart_upload(Bucket=bucket, Key=key_a)["UploadId"]
    parts_a, full_a, sha_a = upload_3_parts(s3, bucket, key_a, uid_a, "t8a")
    helper.set_rgw_config("rgw_percolator_mpu_inject_post_head_error", "-5")
    try:
        try:
            s3.complete_multipart_upload(
                Bucket=bucket, Key=key_a, UploadId=uid_a,
                MultipartUpload={"Parts": parts_a},
            )
        except ClientError:
            pass
    finally:
        helper.set_rgw_config("rgw_percolator_mpu_inject_post_head_error", "0")
    assert helper.get_percolator_mpu_state(bucket_id, uid_a) == "COMPLETING"

    # MPU-B: COMPLETED with restored stale .meta + bucket index entry
    key_b = f"t8-lc-completed-{uuid.uuid4().hex[:6]}"
    uid_b = s3.create_multipart_upload(Bucket=bucket, Key=key_b)["UploadId"]
    parts_b, full_b, sha_b = upload_3_parts(s3, bucket, key_b, uid_b, "t8b")
    meta_oid_b = helper.find_meta_rados_oid(extra_pool, bucket_id, key_b, uid_b)
    assert meta_oid_b
    snap_b = helper.snapshot_meta_obj(extra_pool, meta_oid_b, index_pool, bucket_id, uid_b)
    assert snap_b["bi_entries"], "Expected bucket index entry for .meta before complete"
    s3.complete_multipart_upload(
        Bucket=bucket, Key=key_b, UploadId=uid_b,
        MultipartUpload={"Parts": parts_b},
    )
    helper.restore_meta_obj(extra_pool, meta_oid_b, snap_b, index_pool)

    # MPU-C: genuinely expired OPEN upload (should be aborted by LC!)
    key_c = f"t8-lc-open-{uuid.uuid4().hex[:6]}"
    uid_c = s3.create_multipart_upload(Bucket=bucket, Key=key_c)["UploadId"]
    parts_c, _, _ = upload_3_parts(s3, bucket, key_c, uid_c, "t8c")

    # Now install the AbortIncompleteMultipartUpload LC rule
    s3.put_bucket_lifecycle_configuration(
        Bucket=bucket,
        LifecycleConfiguration={
            "Rules": [{
                "ID": "abort-mpu-1d",
                "Filter": {"Prefix": "t8-lc-"},
                "Status": "Enabled",
                "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1},
            }]
        },
    )

    # Wait > rgw_lc_debug_interval (1s) so DaysAfterInitiation=1 is expired
    time.sleep(2.5)
    helper.lc_process_bucket(bucket)
    helper.gc_drain()

    # MPU-A (COMPLETING) and MPU-B (COMPLETED + stale .meta) MUST be 100% intact!
    assert_get_exact(s3, bucket, key_a, len(full_a), sha_a)
    assert_get_exact(s3, bucket, key_b, len(full_b), sha_b)

    # MPU-B's stale .meta should have been cleanly removed by LC without touching parts
    assert helper.find_meta_rados_oid(extra_pool, bucket_id, key_b, uid_b) is None, (
        "Expected LC to remove stale .meta for COMPLETED upload (without touching parts)"
    )

    # MPU-C (OPEN) MUST have been aborted by LC!
    st_c = helper.get_percolator_mpu_state(bucket_id, uid_c)
    assert st_c == "ABORTED", f"Expected LC to abort expired OPEN upload, got state={st_c}"
    try:
        s3.complete_multipart_upload(
            Bucket=bucket, Key=key_c, UploadId=uid_c,
            MultipartUpload={"Parts": parts_c},
        )
        raise AssertionError("Complete unexpectedly succeeded on LC-aborted upload")
    except ClientError as e:
        assert e.response["Error"]["Code"] == "NoSuchUpload"

    print("  PASS [T8]")


def test_9_tso_leader_failover(s3, helper, bucket, bucket_id, tso_domain: str,
                               tso_pids: dict):
    print("[T9] Live ceph-tso leader SIGKILL failover mid-MPU-workload...")
    st_before = json.loads(
        helper.run_ceph(["tso", "status", tso_domain, "-f", "json"]).stdout.decode("utf-8")
    )
    old_leader = st_before["active_id"]
    old_epoch = int(st_before["epoch"])
    assert old_leader in tso_pids, f"Active TSO leader {old_leader} not in {tso_pids}"

    # Start upload before leader kill
    key = f"t9-failover-{uuid.uuid4().hex[:8]}"
    uid = s3.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
    parts, full, expected_sha = upload_3_parts(s3, bucket, key, uid, "t9")

    # Hard SIGKILL active ceph-tso leader
    os.kill(tso_pids[old_leader], signal.SIGKILL)
    print(f"  Killed active ceph-tso leader {old_leader} (pid={tso_pids[old_leader]}, epoch={old_epoch})")

    # Complete upload across live TSO failover!
    s3.complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=uid,
        MultipartUpload={"Parts": parts},
    )
    assert_get_exact(s3, bucket, key, len(full), expected_sha)
    assert helper.get_percolator_mpu_state(bucket_id, uid) == "COMPLETED"

    st_after = json.loads(
        helper.run_ceph(["tso", "status", tso_domain, "-f", "json"]).stdout.decode("utf-8")
    )
    assert st_after["active_id"] != old_leader and int(st_after["epoch"]) > old_epoch, (
        f"Expected TSO leader failover, got before={st_before}, after={st_after}"
    )
    print(f"  PASS [T9] (promoted leader={st_after['active_id']} epoch={st_after['epoch']})")


def main():
    parser = argparse.ArgumentParser(description="RGW Percolator-guarded MPU workunit")
    parser.add_argument("--endpoint", default="http://127.0.0.1:8000")
    parser.add_argument("--access-key", required=True)
    parser.add_argument("--secret-key", required=True)
    parser.add_argument("--ceph-conf", default="")
    parser.add_argument("--keyring", default="")
    parser.add_argument("--rados-bin", default="rados")
    parser.add_argument("--rgw-admin-bin", default="radosgw-admin")
    parser.add_argument("--ceph-bin", default="ceph")
    parser.add_argument("--rgw-asok", default="")
    parser.add_argument("--perc-pool", default="")
    parser.add_argument("--tso-domain", default="default")
    parser.add_argument("--tso-pids", default="", help="comma-separated member=pid pairs for T9 failover")
    parser.add_argument("--race-iterations", type=int, default=16)
    parser.add_argument("--skip-lc", action="store_true")
    args = parser.parse_args()

    s3 = boto3.client(
        "s3",
        endpoint_url=args.endpoint,
        aws_access_key_id=args.access_key,
        aws_secret_access_key=args.secret_key,
        region_name="default",
        config=Config(
            signature_version="s3v4",
            retries={"max_attempts": 0},
            s3={"addressing_style": "path"},
        ),
    )

    helper = RadosAdminHelper(
        args.rados_bin, args.rgw_admin_bin, args.ceph_bin,
        args.ceph_conf, args.keyring, args.perc_pool, args.rgw_asok,
    )
    ctrl_pool, index_pool, _data_pool, extra_pool = helper.get_pool_names()
    if not helper.perc_pool:
        helper.perc_pool = ctrl_pool

    bkt = f"perc-mpu-{uuid.uuid4().hex[:8]}"
    vbkt = f"perc-mpu-ver-{uuid.uuid4().hex[:8]}"
    s3.create_bucket(Bucket=bkt)
    s3.create_bucket(Bucket=vbkt)
    s3.put_bucket_versioning(Bucket=vbkt, VersioningConfiguration={"Status": "Enabled"})

    bkt_id = helper.get_bucket_id(bkt)
    vbkt_id = helper.get_bucket_id(vbkt)
    print(f"Using perc_pool={helper.perc_pool} extra_pool={extra_pool} bucket={bkt}({bkt_id}) ver_bucket={vbkt}({vbkt_id})")

    test_1_normal_lifecycle_and_durable_idempotency(s3, helper, bkt, bkt_id)
    test_2_normal_abort_and_fencing(s3, helper, bkt, bkt_id)
    test_3_crash_before_meta_delete_protection(s3, helper, bkt, bkt_id, extra_pool)
    if args.rgw_asok:
        test_4_post_head_completing_crash_and_forward_recovery(s3, helper, bkt, bkt_id, versioned=False)
        test_4_post_head_completing_crash_and_forward_recovery(s3, helper, vbkt, vbkt_id, versioned=True)
    test_5_precondition_failure_reverts_completing_to_open(s3, helper, bkt, bkt_id)
    if args.rgw_asok:
        test_6_part_reupload_past_prefixes_and_recovery(s3, helper, bkt, bkt_id)
    test_7_concurrent_complete_vs_abort_stress(s3, helper, bkt, bkt_id, args.race_iterations)
    if args.rgw_asok and not args.skip_lc:
        test_8_lifecycle_abort_incomplete_protection(s3, helper, bkt, bkt_id, extra_pool, index_pool)
    if args.tso_pids:
        pids = {}
        for item in args.tso_pids.split(","):
            if "=" in item:
                k, v = item.split("=", 1)
                pids[k.strip()] = int(v.strip())
        if len(pids) >= 2:
            test_9_tso_leader_failover(s3, helper, bkt, bkt_id, args.tso_domain, pids)

    print("ALL RGW PERCOLATOR MPU TESTS PASSED!")


if __name__ == "__main__":
    main()
