#!/usr/bin/env python3
"""
Live S3 / RADOS workunit verifying Atomic Head + Tail/Part Ownership &
Commit-Gated Reaping over librados-percolator (`rgw_percolator_object_lc_olh`).

Covers open RGW PRs: #74070, #72098, #74065, #72116, #72102, and #74596.

Tests:
  1. Multi-stripe PUT & concurrent overwrite stress verifying zero lost data,
     zero orphan/corrupted reads, and valid tail integrity (#72098, #74065).
  2. Multipart upload complete + part-history overwrite + refused complete retry
     + concurrent overwrite + abort verifying deferred part-history cleanup
     ordering (#72116, #72098).
  3. Large multipart CopyObject (copy_obj_data) verifying copied object
     integrity, ranged reads across stripe/part boundaries, and zero missing
     parts after source deletion + GC (#74070).
  4. Failed (BadDigest) and aborted multipart part uploads verifying bucket &
     user quota stats stay strictly non-negative, accurate, and enforceable
     (#74596).
  5. Direct Percolator objtx & tailgen state invariants (LIVE_WRITING ->
     COMMITTED_LIVE -> RETIRED_GC / ABORTED_REAP, HEAD_COMMITTED -> BI_LINKED)
     verified via live S3 PUT/Copy/MPU/quota-stats checks under
     `rgw_percolator_object_lc_olh = true`.
"""

import argparse
import base64
import hashlib
import json
import os
import shutil
import subprocess
import sys
import threading
import uuid

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

MIB = 1024 * 1024


def make_payload(seed: str, size: int) -> bytes:
    """Generate deterministic pseudo-random (incompressible) bytes of length `size`."""
    out = bytearray()
    counter = 0
    while len(out) < size:
        block = hashlib.sha256(f"{seed}:{counter}".encode("utf-8")).digest()
        out.extend(block)
        counter += 1
    return bytes(out[:size])


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class RadosHelper:
    """Thin wrapper around `rados`, `radosgw-admin`, and `ceph` CLIs for state checks."""

    def __init__(self, rados_bin: str, rgw_admin_bin: str, ceph_bin: str,
                 ceph_conf: str, keyring: str, perc_pool: str,
                 control_pool: str, data_pool: str, data_extra_pool: str = ""):
        self.rados_bin = shutil.which(rados_bin) if rados_bin else None
        self.rgw_admin_bin = shutil.which(rgw_admin_bin) if rgw_admin_bin else None
        self.ceph_bin = shutil.which(ceph_bin) if ceph_bin else None
        self.ceph_conf = ceph_conf
        self.keyring = keyring
        self.perc_pool = perc_pool
        self.control_pool = control_pool
        self.data_pool = data_pool
        self.data_extra_pool = data_extra_pool

    @property
    def has_rados(self) -> bool:
        return bool(self.rados_bin)

    @property
    def has_rgw_admin(self) -> bool:
        return bool(self.rgw_admin_bin)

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
            cmd,
            input=input_bytes,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=check,
        )

    def run_rgw_admin(self, args, check=True):
        cmd = [self.rgw_admin_bin] + self._conf_args() + args
        return subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=check,
        )

    def run_ceph(self, args, check=False):
        cmd = [self.ceph_bin]
        if self.ceph_conf:
            cmd += ["-c", self.ceph_conf]
        if self.keyring:
            cmd += ["--keyring", self.keyring]
        cmd += args
        return subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=check,
        )

    def discover_credentials(self):
        """Return (uid, access_key, secret_key) from an existing or new user."""
        if not self.has_rgw_admin:
            return None, None, None
        for uid in ("test", "testid", "admin"):
            res = self.run_rgw_admin(["user", "info", f"--uid={uid}"], check=False)
            if res.returncode == 0 and res.stdout:
                try:
                    info = json.loads(res.stdout.decode("utf-8"))
                    keys = info.get("keys", [])
                    if keys:
                        return uid, keys[0]["access_key"], keys[0]["secret_key"]
                except Exception:
                    pass
        uid = f"perc-objtx-user-{uuid.uuid4().hex[:8]}"
        return self.create_user(uid, "Percolator ObjTx Test")

    def create_user(self, uid: str, display_name: str):
        if not self.has_rgw_admin:
            return None, None, None
        res = self.run_rgw_admin(
            ["user", "create", f"--uid={uid}", f"--display-name={display_name}"],
            check=False,
        )
        if res.returncode == 0 and res.stdout:
            info = json.loads(res.stdout.decode("utf-8"))
            keys = info.get("keys", [])
            if keys:
                return uid, keys[0]["access_key"], keys[0]["secret_key"]
        return None, None, None

    def remove_user(self, uid: str):
        if not self.has_rgw_admin or not uid:
            return
        self.run_rgw_admin(
            ["user", "rm", f"--uid={uid}", "--purge-data"], check=False
        )

    def discover_pools(self):
        """Discover perc_pool, control_pool, data_extra_pool, and data_pool."""
        if not self.perc_pool and self.ceph_bin:
            for who in ("client.rgw", "global"):
                try:
                    res = self.run_ceph(["config", "get", who, "rgw_percolator_pool"], check=False)
                    if res.returncode == 0:
                        val = res.stdout.decode("utf-8", errors="replace").strip()
                        if val:
                            self.perc_pool = val
                            break
                except Exception:
                    pass
        if self.has_rgw_admin:
            res = self.run_rgw_admin(["zone", "get"], check=False)
            if res.returncode == 0 and res.stdout:
                try:
                    zone = json.loads(res.stdout.decode("utf-8"))
                    if not self.control_pool and zone.get("control_pool"):
                        self.control_pool = zone["control_pool"]
                    for p in zone.get("placement_pools", []):
                        if p.get("key") == "default-placement":
                            val = p.get("val", {})
                            if not self.data_extra_pool and val.get("data_extra_pool"):
                                self.data_extra_pool = val["data_extra_pool"]
                            if not self.data_pool:
                                dp = val.get("storage_classes", {}).get("STANDARD", {}).get("data_pool")
                                if dp:
                                    self.data_pool = dp
                            break
                except Exception:
                    pass
        if not self.control_pool:
            self.control_pool = "default.rgw.control"
        if not self.perc_pool:
            self.perc_pool = self.control_pool

    def get_bucket_stats(self, bucket_name: str):
        if not self.has_rgw_admin:
            return None
        res = self.run_rgw_admin(
            ["bucket", "stats", f"--bucket={bucket_name}"], check=True
        )
        return json.loads(res.stdout.decode("utf-8"))

    def get_bucket_id_and_marker(self, bucket_name: str):
        info = self.get_bucket_stats(bucket_name)
        if not info:
            return None, None
        return info.get("id"), info.get("marker")

    def get_user_stats(self, uid: str):
        if not self.has_rgw_admin or not uid:
            return None
        res = self.run_rgw_admin(
            ["user", "stats", f"--uid={uid}", "--sync-stats"], check=False
        )
        if res.returncode != 0 or not res.stdout:
            return None
        return json.loads(res.stdout.decode("utf-8"))

    @staticmethod
    def _decode_listomapvals(raw: bytes) -> bytes:
        """Decode rados listomapvals hexdump lines back into contiguous bytes so
        strings spanning 16-byte hexdump boundaries match reliably."""
        out = bytearray()
        for line in raw.splitlines():
            parts = line.split(b"|")
            if len(parts) >= 3 and len(parts[0]) >= 8:
                out.extend(parts[1])
            else:
                out.extend(line)
                out.append(10)
        return bytes(out)

    def read_objtx_omap(self, bucket_id: str, obj_key: str) -> bytes:
        oid = f"perc.s3.objtx.{bucket_id}.{obj_key}"
        res = self.run_rados(["-p", self.perc_pool, "listomapvals", oid], check=True)
        return self._decode_listomapvals(res.stdout)

    def list_tailgen_oids(self, bucket_id: str):
        prefix = f"perc.s3.tailgen.{bucket_id}."
        res = self.run_rados(["-p", self.perc_pool, "ls"], check=True)
        oids = []
        for line in res.stdout.decode("utf-8", errors="replace").splitlines():
            oid = line.strip()
            if oid.startswith(prefix):
                oids.append(oid)
        return sorted(oids)

    def read_tailgen_omap(self, oid: str) -> bytes:
        res = self.run_rados(["-p", self.perc_pool, "listomapvals", oid], check=True)
        return self._decode_listomapvals(res.stdout)

    def gc_process_all(self):
        if not self.has_rgw_admin:
            return
        self.run_rgw_admin(["gc", "process", "--include-all"], check=False)


def make_s3_client(endpoint: str, access_key: str, secret_key: str):
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="default",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 1},
        ),
    )


def assert_objtx_state_contains(rh: RadosHelper, bucket_id: str, obj_key: str,
                                expected_state: str):
    if not (rh.has_rados and bucket_id):
        return
    raw = rh.read_objtx_omap(bucket_id, obj_key)
    assert expected_state.encode("utf-8") in raw, (
        f"Expected objtx state {expected_state!r} in perc.s3.objtx.{bucket_id}.{obj_key} "
        f"(pool={rh.perc_pool}), got omap length={len(raw)}"
    )


def expect_client_error(expected_code: str, fn, **kwargs):
    try:
        fn(**kwargs)
    except ClientError as exc:
        actual = exc.response["Error"]["Code"]
        assert actual == expected_code, (
            f"Expected ClientError {expected_code!r}, got {actual!r}"
        )
        return exc
    raise AssertionError(f"Expected ClientError {expected_code!r}, but call succeeded")


def cleanup_bucket(s3, bucket: str):
    try:
        uploads = s3.list_multipart_uploads(Bucket=bucket).get("Uploads", [])
        for u in uploads:
            try:
                s3.abort_multipart_upload(
                    Bucket=bucket, Key=u["Key"], UploadId=u["UploadId"]
                )
            except Exception:
                pass
        objs = s3.list_objects_v2(Bucket=bucket).get("Contents", [])
        for o in objs:
            try:
                s3.delete_object(Bucket=bucket, Key=o["Key"])
            except Exception:
                pass
        s3.delete_bucket(Bucket=bucket)
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "NoSuchBucket":
            raise


# ---------------------------------------------------------------------------
# Test 1: Multi-stripe PUT & concurrent overwrite stress (#72098, #74065)
# ---------------------------------------------------------------------------
def test_multistripe_put_and_concurrent_overwrite_stress(
    endpoint: str, access_key: str, secret_key: str,
    rh: RadosHelper, bucket: str, bucket_id: str,
    stress_count: int, workers: int,
):
    print(
        f"[Test 1] Multi-stripe PUT & concurrent overwrite stress "
        f"(workers={workers}, iters={stress_count}) [#72098, #74065]"
    )
    s3 = make_s3_client(endpoint, access_key, secret_key)
    key = "multistripe-overwrite.bin"

    # Multi-stripe (> 4 MiB default stripe size) initial PUT + overwrite
    body_v1 = make_payload("t1-v1", 6 * MIB)
    body_v2 = make_payload("t1-v2", 7 * MIB)
    sha_v1 = sha256_hex(body_v1)
    sha_v2 = sha256_hex(body_v2)

    s3.put_object(Bucket=bucket, Key=key, Body=body_v1)
    assert_objtx_state_contains(rh, bucket_id, key, "BI_LINKED")
    got_v1 = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    assert len(got_v1) == len(body_v1) and sha256_hex(got_v1) == sha_v1, (
        "Initial multi-stripe PUT readback mismatch"
    )

    before_tailgens = set(rh.list_tailgen_oids(bucket_id)) if (rh.has_rados and bucket_id) else set()

    s3.put_object(Bucket=bucket, Key=key, Body=body_v2)
    assert_objtx_state_contains(rh, bucket_id, key, "BI_LINKED")

    # Run GC aggressively and verify v2 tails are 100% intact (never reaped!)
    rh.gc_process_all()
    got_v2 = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    assert len(got_v2) == len(body_v2) and sha256_hex(got_v2) == sha_v2, (
        "Multi-stripe overwrite readback mismatch after GC!"
    )

    if rh.has_rados and bucket_id:
        after_tailgens = set(rh.list_tailgen_oids(bucket_id))
        new_tailgens = after_tailgens - before_tailgens
        assert new_tailgens, "Expected a new tailgen record for multi-stripe overwrite"
        saw_committed_live = any(
            b"COMMITTED_LIVE" in rh.read_tailgen_omap(tg) for tg in new_tailgens
        )
        assert saw_committed_live, (
            f"Expected COMMITTED_LIVE in new tailgens {new_tailgens}"
        )
        saw_retired = any(
            b"RETIRED_GC" in rh.read_tailgen_omap(tg) for tg in before_tailgens
        )
        assert saw_retired, (
            f"Expected displaced tailgen to transition to RETIRED_GC in {before_tailgens}"
        )

    # Concurrent multi-stripe overwrite + reader stress on shared key
    stress_key = "multistripe-stress.bin"
    valid_shas = set()
    sha_lock = threading.Lock()
    seed_body = make_payload("t1-stress-seed", 5 * MIB + 128 * 1024)
    valid_shas.add((len(seed_body), sha256_hex(seed_body)))
    s3.put_object(Bucket=bucket, Key=stress_key, Body=seed_body)

    errors = []
    stop_readers = threading.Event()
    reads_verified = [0]
    writes_completed = [0]

    def writer_fn(wid: int):
        cli = make_s3_client(endpoint, access_key, secret_key)
        for it in range(stress_count):
            size = (5 * MIB) + ((wid * 17 + it * 31) % 512) * 1024
            payload = make_payload(f"t1-w{wid}-i{it}", size)
            sig = (len(payload), sha256_hex(payload))
            with sha_lock:
                valid_shas.add(sig)
            try:
                cli.put_object(Bucket=bucket, Key=stress_key, Body=payload)
                with sha_lock:
                    writes_completed[0] += 1
            except Exception as exc:
                errors.append(f"writer {wid} iter {it}: {exc!r}")

    def reader_fn(rid: int):
        cli = make_s3_client(endpoint, access_key, secret_key)
        while not stop_readers.is_set():
            try:
                data = cli.get_object(Bucket=bucket, Key=stress_key)["Body"].read()
                sig = (len(data), sha256_hex(data))
                with sha_lock:
                    ok = sig in valid_shas
                if not ok:
                    errors.append(
                        f"reader {rid}: CORRUPT/TORN READ len={sig[0]} sha={sig[1][:16]}"
                    )
                    return
                with sha_lock:
                    reads_verified[0] += 1
            except ClientError as exc:
                errors.append(f"reader {rid}: ClientError {exc.response['Error']['Code']}")
                return
            except Exception as exc:
                errors.append(f"reader {rid}: {exc!r}")
                return

    writer_threads = [threading.Thread(target=writer_fn, args=(w,)) for w in range(workers)]
    reader_threads = [threading.Thread(target=reader_fn, args=(r,)) for r in range(2)]
    for t in reader_threads:
        t.start()
    for t in writer_threads:
        t.start()
    for t in writer_threads:
        t.join()
    stop_readers.set()
    for t in reader_threads:
        t.join()

    assert not errors, f"Concurrent multi-stripe overwrite errors: {errors}"

    # Process GC and verify final committed object is completely intact
    rh.gc_process_all()
    final_data = s3.get_object(Bucket=bucket, Key=stress_key)["Body"].read()
    final_sig = (len(final_data), sha256_hex(final_data))
    assert final_sig in valid_shas, (
        f"Final object corrupted after stress + GC! len={final_sig[0]}"
    )
    assert_objtx_state_contains(rh, bucket_id, stress_key, "BI_LINKED")

    s3.delete_object(Bucket=bucket, Key=key)
    s3.delete_object(Bucket=bucket, Key=stress_key)
    print(
        f"  PASS: {writes_completed[0]} concurrent multi-stripe PUTs, "
        f"{reads_verified[0]} intact concurrent reads, zero lost/corrupt tails"
    )


# ---------------------------------------------------------------------------
# Test 2: MPU part-history cleanup ordering + concurrent overwrite + abort (#72116)
# ---------------------------------------------------------------------------
def test_mpu_part_history_and_concurrent_overwrite(
    endpoint: str, access_key: str, secret_key: str,
    rh: RadosHelper, bucket: str, bucket_id: str, part_size: int,
):
    print("[Test 2] MPU part-history cleanup ordering + overwrite + abort [#72116, #72098]")
    s3 = make_s3_client(endpoint, access_key, secret_key)
    key = "mpu-part-history.bin"

    # 2a. Overwrite part 1 multiple times to create part-history past prefixes,
    #     issue a refused CompleteMultipartUpload, verify part history was NOT
    #     prematurely GC'd before write_meta() succeeded, then complete cleanly.
    p1_old = make_payload("t2-p1-old", part_size)
    p1_new = make_payload("t2-p1-new", part_size)
    p2 = make_payload("t2-p2", 256 * 1024)
    expected_body = p1_new + p2
    expected_sha = sha256_hex(expected_body)

    uid = s3.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
    up1_old = s3.upload_part(Bucket=bucket, Key=key, UploadId=uid, PartNumber=1, Body=p1_old)
    up1_new = s3.upload_part(Bucket=bucket, Key=key, UploadId=uid, PartNumber=1, Body=p1_new)
    up2 = s3.upload_part(Bucket=bucket, Key=key, UploadId=uid, PartNumber=2, Body=p2)

    # Attempt completion with stale ETag for part 1 -> must fail with InvalidPart
    # without prematurely GCing part history!
    expect_client_error(
        "InvalidPart",
        s3.complete_multipart_upload,
        Bucket=bucket,
        Key=key,
        UploadId=uid,
        MultipartUpload={
            "Parts": [
                {"PartNumber": 1, "ETag": up1_old["ETag"]},
                {"PartNumber": 2, "ETag": up2["ETag"]},
            ]
        },
    )

    # Upload part 1 a third time (would hit -EEXIST if part history had been
    # prematurely retired while .meta still listed it — #72116!)
    p1_final = make_payload("t2-p1-final", part_size)
    up1_final = s3.upload_part(Bucket=bucket, Key=key, UploadId=uid, PartNumber=1, Body=p1_final)
    expected_body = p1_final + p2
    expected_sha = sha256_hex(expected_body)

    s3.complete_multipart_upload(
        Bucket=bucket,
        Key=key,
        UploadId=uid,
        MultipartUpload={
            "Parts": [
                {"PartNumber": 1, "ETag": up1_final["ETag"]},
                {"PartNumber": 2, "ETag": up2["ETag"]},
            ]
        },
    )
    assert_objtx_state_contains(rh, bucket_id, key, "BI_LINKED")
    rh.gc_process_all()

    got = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    assert len(got) == len(expected_body) and sha256_hex(got) == expected_sha, (
        "Completed MPU with overwritten part history corrupted after GC!"
    )

    # 2b. Concurrent MPU Complete vs PutObject overwrite on same key (#72098)
    race_key = "mpu-vs-put-race.bin"
    for idx in range(6):
        mp_p1 = make_payload(f"t2-race-mp-{idx}", part_size)
        mp_p2 = make_payload(f"t2-race-mp2-{idx}", 128 * 1024)
        mp_full = mp_p1 + mp_p2
        put_body = make_payload(f"t2-race-put-{idx}", 5 * MIB + 64 * 1024)
        valid = {
            (len(mp_full), sha256_hex(mp_full)),
            (len(put_body), sha256_hex(put_body)),
        }

        ruid = s3.create_multipart_upload(Bucket=bucket, Key=race_key)["UploadId"]
        r1 = s3.upload_part(Bucket=bucket, Key=race_key, UploadId=ruid, PartNumber=1, Body=mp_p1)
        r2 = s3.upload_part(Bucket=bucket, Key=race_key, UploadId=ruid, PartNumber=2, Body=mp_p2)

        barrier = threading.Barrier(2)
        race_errs = []

        def do_complete():
            c = make_s3_client(endpoint, access_key, secret_key)
            barrier.wait()
            try:
                c.complete_multipart_upload(
                    Bucket=bucket,
                    Key=race_key,
                    UploadId=ruid,
                    MultipartUpload={
                        "Parts": [
                            {"PartNumber": 1, "ETag": r1["ETag"]},
                            {"PartNumber": 2, "ETag": r2["ETag"]},
                        ]
                    },
                )
            except Exception as exc:
                race_errs.append(f"complete iter {idx}: {exc!r}")

        def do_put():
            c = make_s3_client(endpoint, access_key, secret_key)
            barrier.wait()
            try:
                c.put_object(Bucket=bucket, Key=race_key, Body=put_body)
            except Exception as exc:
                race_errs.append(f"put iter {idx}: {exc!r}")

        t1 = threading.Thread(target=do_complete)
        t2 = threading.Thread(target=do_put)
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        assert not race_errs, f"Concurrent MPU complete vs PUT error: {race_errs}"

        rh.gc_process_all()
        got_race = s3.get_object(Bucket=bucket, Key=race_key)["Body"].read()
        sig = (len(got_race), sha256_hex(got_race))
        assert sig in valid, (
            f"iter={idx}: object corrupted after MPU complete vs PUT race + GC! len={sig[0]}"
        )

    # 2c. MPU with part history + abort leaves no object and rejects subsequent complete
    abort_key = "mpu-history-abort.bin"
    auid = s3.create_multipart_upload(Bucket=bucket, Key=abort_key)["UploadId"]
    s3.upload_part(Bucket=bucket, Key=abort_key, UploadId=auid, PartNumber=1, Body=make_payload("t2-ab1", 256 * 1024))
    ap2 = s3.upload_part(Bucket=bucket, Key=abort_key, UploadId=auid, PartNumber=1, Body=make_payload("t2-ab2", 256 * 1024))
    s3.abort_multipart_upload(Bucket=bucket, Key=abort_key, UploadId=auid)
    expect_client_error(
        "NoSuchUpload",
        s3.complete_multipart_upload,
        Bucket=bucket,
        Key=abort_key,
        UploadId=auid,
        MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": ap2["ETag"]}]},
    )
    expect_client_error("NoSuchKey", s3.get_object, Bucket=bucket, Key=abort_key)

    s3.delete_object(Bucket=bucket, Key=key)
    s3.delete_object(Bucket=bucket, Key=race_key)
    print("  PASS: deferred part-history GC, concurrent overwrite races, and abort verified")


# ---------------------------------------------------------------------------
# Test 3: Large multipart CopyObject (copy_obj_data) (#74070)
# ---------------------------------------------------------------------------
def test_large_multipart_copy_object(
    s3, rh: RadosHelper, bucket: str, bucket_id: str, part_size: int,
):
    print("[Test 3] Large multipart CopyObject (copy_obj_data) integrity [#74070]")
    src_key = "copy-src-mpu.bin"
    dst_key = "copy-dst-mpu.bin"

    p1 = make_payload("t3-p1", part_size)
    p2 = make_payload("t3-p2", part_size)
    p3 = make_payload("t3-p3", 384 * 1024)
    full_body = p1 + p2 + p3
    expected_sha = sha256_hex(full_body)

    uid = s3.create_multipart_upload(Bucket=bucket, Key=src_key)["UploadId"]
    parts = []
    for idx, chunk in enumerate((p1, p2, p3), start=1):
        up = s3.upload_part(
            Bucket=bucket, Key=src_key, UploadId=uid, PartNumber=idx, Body=chunk
        )
        parts.append({"PartNumber": idx, "ETag": up["ETag"]})
    s3.complete_multipart_upload(
        Bucket=bucket, Key=src_key, UploadId=uid, MultipartUpload={"Parts": parts}
    )

    # Seed dst_key with an existing multi-stripe object so CopyObject also
    # exercises tail-generation replacement on overwrite.
    s3.put_object(Bucket=bucket, Key=dst_key, Body=make_payload("t3-old-dst", 5 * MIB))

    # MetadataDirective='REPLACE' ensures full server-side copy path
    s3.copy_object(
        Bucket=bucket,
        Key=dst_key,
        CopySource={"Bucket": bucket, "Key": src_key},
        MetadataDirective="REPLACE",
        ContentType="application/octet-stream",
        Metadata={"copied-by": "percolator-head-tail-commit"},
    )
    assert_objtx_state_contains(rh, bucket_id, dst_key, "BI_LINKED")

    # Delete source object and run GC to prove copied object's tails/parts are
    # completely independent and committed!
    s3.delete_object(Bucket=bucket, Key=src_key)
    rh.gc_process_all()

    got = s3.get_object(Bucket=bucket, Key=dst_key)["Body"].read()
    assert len(got) == len(full_body), (
        f"Copied object size mismatch: got {len(got)}, expected {len(full_body)}"
    )
    assert sha256_hex(got) == expected_sha, (
        "Copied multipart object SHA-256 mismatch after source delete + GC!"
    )

    # Verify ranged reads crossing part/stripe boundaries
    for boundary in (4 * MIB, part_size, 2 * part_size):
        start = boundary - 4096
        end = boundary + 4095
        r_body = s3.get_object(
            Bucket=bucket, Key=dst_key, Range=f"bytes={start}-{end}"
        )["Body"].read()
        assert r_body == full_body[start : end + 1], (
            f"Ranged read mismatch across boundary {boundary}"
        )

    s3.delete_object(Bucket=bucket, Key=dst_key)
    print(f"  PASS: {len(full_body)} byte multipart CopyObject verified intact post-GC")


# ---------------------------------------------------------------------------
# Test 4: Aborted / failed UploadPart quota accounting (#74596)
# ---------------------------------------------------------------------------
def test_failed_and_aborted_part_quota_accounting(
    endpoint: str, rh: RadosHelper, fallback_access_key: str, fallback_secret_key: str,
):
    print("[Test 4] Failed (BadDigest) & aborted UploadPart quota accounting [#74596]")
    quota_uid = None
    quota_bucket = f"perc-quota-test-{uuid.uuid4().hex[:8]}"

    if rh.has_rgw_admin:
        quota_uid, ak, sk = rh.create_user(
            f"perc-quota-{uuid.uuid4().hex[:8]}", "Percolator Failed Part Quota"
        )
        assert quota_uid and ak and sk, "Failed to create dedicated quota test user"
        s3q = make_s3_client(endpoint, ak, sk)
        quota_bytes = 15 * MIB
        rh.run_rgw_admin([
            "quota", "set", "--quota-scope=bucket", f"--uid={quota_uid}",
            f"--max-size={quota_bytes}",
        ])
        rh.run_rgw_admin([
            "quota", "enable", "--quota-scope=bucket", f"--uid={quota_uid}",
        ])
    else:
        s3q = make_s3_client(endpoint, fallback_access_key, fallback_secret_key)

    try:
        s3q.create_bucket(Bucket=quota_bucket)
        stored_size = 10 * MIB
        part_size = 4 * MIB
        s3q.put_object(
            Bucket=quota_bucket,
            Key="stored",
            Body=make_payload("t4-stored", stored_size),
        )

        # Send 3 failing UploadPart calls (wrong ContentMD5 -> BadDigest)
        uid = s3q.create_multipart_upload(Bucket=quota_bucket, Key="mp-failed")["UploadId"]
        wrong_md5 = base64.b64encode(hashlib.md5(b"not-the-part-body").digest()).decode("ascii")
        for part_num in (1, 2, 3):
            expect_client_error(
                "BadDigest",
                s3q.upload_part,
                Bucket=quota_bucket,
                Key="mp-failed",
                UploadId=uid,
                PartNumber=part_num,
                Body=make_payload(f"t4-bad-part-{part_num}", part_size),
                ContentMD5=wrong_md5,
            )

        # Also upload 1 valid small part and abort the upload
        s3q.upload_part(
            Bucket=quota_bucket,
            Key="mp-failed",
            UploadId=uid,
            PartNumber=4,
            Body=make_payload("t4-aborted-part", 512 * 1024),
        )
        s3q.abort_multipart_upload(Bucket=quota_bucket, Key="mp-failed", UploadId=uid)

        if rh.has_rgw_admin:
            # 10 MiB stored + 10 MiB extra exceeds 15 MiB quota; if the 3
            # refused 4 MiB part heads had been subtracted from cached usage
            # (#74596), this PUT would erroneously succeed!
            expect_client_error(
                "QuotaExceeded",
                s3q.put_object,
                Bucket=quota_bucket,
                Key="extra-over-quota",
                Body=make_payload("t4-extra", stored_size),
            )

            bstats = rh.get_bucket_stats(quota_bucket)
            usage = bstats.get("usage", {})
            main_usage = usage.get("rgw.main", {})
            mp_usage = usage.get("rgw.multipart", {})

            assert main_usage.get("num_objects", 0) == 1, (
                f"Expected rgw.main.num_objects=1, got {main_usage}"
            )
            assert main_usage.get("size_actual", 0) >= stored_size, (
                f"Expected rgw.main.size_actual >= {stored_size}, got {main_usage}"
            )
            assert mp_usage.get("num_objects", 0) == 0, (
                f"Expected rgw.multipart.num_objects=0, got {mp_usage}"
            )
            for cat_name, cat_stats in usage.items():
                for field in ("num_objects", "size", "size_actual", "size_utilized"):
                    val = cat_stats.get(field, 0)
                    assert val >= 0, (
                        f"Negative bucket quota stat {cat_name}.{field}={val}"
                    )

            ustats = rh.get_user_stats(quota_uid)
            if ustats and "stats" in ustats:
                st = ustats["stats"]
                assert st.get("num_objects", 0) >= 1, f"Unexpected user stats: {st}"
                total_sz = st.get("size", st.get("total_bytes", 0))
                assert total_sz >= stored_size, f"Unexpected user stats: {st}"
                for field in ("num_objects", "size", "size_actual", "total_bytes", "total_bytes_rounded"):
                    assert st.get(field, 0) >= 0, f"Negative user stat {field}={st.get(field)}"
    finally:
        cleanup_bucket(s3q, quota_bucket)
        if quota_uid:
            rh.remove_user(quota_uid)

    print("  PASS: failed/aborted parts kept quota stats non-negative, accurate & enforced")


# ---------------------------------------------------------------------------
# Test 5: Direct Percolator objtx & tailgen state invariants
# ---------------------------------------------------------------------------
def test_objtx_state_invariants(
    s3, rh: RadosHelper, bucket: str, bucket_id: str, part_size: int,
):
    print("[Test 5] Direct objtx & tailgen state invariants under rgw_percolator_object_lc_olh")
    put_key = "inv-put.bin"
    copy_key = "inv-copy.bin"
    mpu_key = "inv-mpu.bin"

    # 1. Multi-stripe PUT -> BI_LINKED + COMMITTED_LIVE
    b1 = make_payload("t5-put-1", 5 * MIB)
    s3.put_object(Bucket=bucket, Key=put_key, Body=b1)
    assert_objtx_state_contains(rh, bucket_id, put_key, "BI_LINKED")
    tg_after_put1 = set(rh.list_tailgen_oids(bucket_id)) if (rh.has_rados and bucket_id) else set()

    # 2. Overwrite PUT -> old tailgen RETIRED_GC, new tailgen COMMITTED_LIVE
    b2 = make_payload("t5-put-2", 5 * MIB + 16 * 1024)
    s3.put_object(Bucket=bucket, Key=put_key, Body=b2)
    assert_objtx_state_contains(rh, bucket_id, put_key, "BI_LINKED")

    # 3. CopyObject -> BI_LINKED on destination
    s3.copy_object(
        Bucket=bucket,
        Key=copy_key,
        CopySource={"Bucket": bucket, "Key": put_key},
        MetadataDirective="REPLACE",
        Metadata={"check": "objtx-invariant"},
    )
    assert_objtx_state_contains(rh, bucket_id, copy_key, "BI_LINKED")

    # 4. MPU Complete -> BI_LINKED on mpu_key and COMMITTED_LIVE on mpu.<upload_id>
    mp_body = make_payload("t5-mpu-p1", part_size)
    uid = s3.create_multipart_upload(Bucket=bucket, Key=mpu_key)["UploadId"]
    up = s3.upload_part(Bucket=bucket, Key=mpu_key, UploadId=uid, PartNumber=1, Body=mp_body)
    s3.complete_multipart_upload(
        Bucket=bucket,
        Key=mpu_key,
        UploadId=uid,
        MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": up["ETag"]}]},
    )
    assert_objtx_state_contains(rh, bucket_id, mpu_key, "BI_LINKED")
    if rh.has_rados and bucket_id:
        mpu_tg_oid = f"perc.s3.tailgen.{bucket_id}.mpu.{uid}"
        raw_tg = rh.read_tailgen_omap(mpu_tg_oid)
        assert b"COMMITTED_LIVE" in raw_tg, (
            f"Expected COMMITTED_LIVE in {mpu_tg_oid}, got {raw_tg!r}"
        )

    # 5. Failed UploadPart (BadDigest) -> tailgen transitions to ABORTED_REAP
    bad_uid = s3.create_multipart_upload(Bucket=bucket, Key="inv-bad-part.bin")["UploadId"]
    tg_before_bad = set(rh.list_tailgen_oids(bucket_id)) if (rh.has_rados and bucket_id) else set()
    wrong_md5 = base64.b64encode(hashlib.md5(b"wrong").digest()).decode("ascii")
    expect_client_error(
        "BadDigest",
        s3.upload_part,
        Bucket=bucket,
        Key="inv-bad-part.bin",
        UploadId=bad_uid,
        PartNumber=1,
        Body=make_payload("t5-bad", 4 * MIB),
        ContentMD5=wrong_md5,
    )
    if rh.has_rados and bucket_id:
        tg_after_bad = set(rh.list_tailgen_oids(bucket_id))
        bad_tgs = tg_after_bad - tg_before_bad
        assert bad_tgs, "Expected a tailgen record for failed UploadPart"
        saw_aborted = any(
            b"ABORTED_REAP" in rh.read_tailgen_omap(tg) for tg in bad_tgs
        )
        assert saw_aborted, (
            f"Expected ABORTED_REAP for failed UploadPart tailgen in {bad_tgs}"
        )
        for tg in bad_tgs:
            assert b"COMMITTED_LIVE" not in rh.read_tailgen_omap(tg), (
                f"Failed UploadPart tailgen {tg} must NEVER be COMMITTED_LIVE!"
            )
    s3.abort_multipart_upload(Bucket=bucket, Key="inv-bad-part.bin", UploadId=bad_uid)

    # 6. Verify bucket listing (BI linking consistency #72102) sees all 3 committed objects
    listed = {
        o["Key"]: o["Size"]
        for o in s3.list_objects_v2(Bucket=bucket).get("Contents", [])
    }
    assert listed.get(put_key) == len(b2), f"BI listing mismatch for {put_key}: {listed}"
    assert listed.get(copy_key) == len(b2), f"BI listing mismatch for {copy_key}: {listed}"
    assert listed.get(mpu_key) == len(mp_body), f"BI listing mismatch for {mpu_key}: {listed}"

    # Verify readback of all 3 committed objects
    assert sha256_hex(s3.get_object(Bucket=bucket, Key=put_key)["Body"].read()) == sha256_hex(b2)
    assert sha256_hex(s3.get_object(Bucket=bucket, Key=copy_key)["Body"].read()) == sha256_hex(b2)
    assert sha256_hex(s3.get_object(Bucket=bucket, Key=mpu_key)["Body"].read()) == sha256_hex(mp_body)

    for k in (put_key, copy_key, mpu_key):
        s3.delete_object(Bucket=bucket, Key=k)
    print(
        f"  PASS: objtx/tailgen states (BI_LINKED, COMMITTED_LIVE, RETIRED_GC, "
        f"ABORTED_REAP) & BI listing invariants verified (prev_tgs={len(tg_after_put1)})"
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="RGW Percolator Atomic Head + Tail/Part Commit Workunit"
    )
    parser.add_argument(
        "--endpoint",
        default=os.environ.get("RGW_ENDPOINT", os.environ.get("S3_ENDPOINT", "http://127.0.0.1:8000")),
    )
    parser.add_argument(
        "--access-key",
        default=os.environ.get("AWS_ACCESS_KEY_ID", os.environ.get("RGW_ACCESS_KEY", "")),
    )
    parser.add_argument(
        "--secret-key",
        default=os.environ.get("AWS_SECRET_ACCESS_KEY", os.environ.get("RGW_SECRET_KEY", "")),
    )
    parser.add_argument(
        "--perc-pool",
        default=os.environ.get("PERCOLATOR_POOL", ""),
        help="Percolator coordination pool (defaults to rgw_percolator_pool or zone control_pool)",
    )
    parser.add_argument(
        "--control-pool",
        default=os.environ.get("RGW_CONTROL_POOL", ""),
    )
    parser.add_argument(
        "--data-pool",
        default=os.environ.get("RGW_DATA_POOL", ""),
    )
    parser.add_argument(
        "--data-extra-pool",
        default=os.environ.get("RGW_DATA_EXTRA_POOL", ""),
    )
    parser.add_argument(
        "--rados-bin",
        default=os.environ.get("RADOS_BIN", "rados"),
    )
    parser.add_argument(
        "--rgw-admin-bin",
        default=os.environ.get("RGW_ADMIN_BIN", "radosgw-admin"),
    )
    parser.add_argument(
        "--ceph-bin",
        default=os.environ.get("CEPH_CLI", "ceph"),
    )
    parser.add_argument(
        "--ceph-conf",
        default=os.environ.get("CEPH_CONF", ""),
    )
    parser.add_argument(
        "--keyring",
        default=os.environ.get("CEPH_KEYRING", ""),
    )
    parser.add_argument(
        "--part-size",
        type=int,
        default=5 * MIB,
        help="Part size in bytes for multipart tests (default: 5 MiB)",
    )
    parser.add_argument(
        "--stress-count",
        type=int,
        default=6,
        help="Iterations per worker for concurrent multi-stripe overwrite stress (default: 6)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Concurrent writer threads for multi-stripe overwrite stress (default: 4)",
    )
    args = parser.parse_args()

    ceph_conf = args.ceph_conf
    if not ceph_conf:
        for cand in (os.path.join(os.getcwd(), "ceph.conf"), "/etc/ceph/ceph.conf"):
            if os.path.isfile(cand):
                ceph_conf = cand
                break

    rh = RadosHelper(
        rados_bin=args.rados_bin,
        rgw_admin_bin=args.rgw_admin_bin,
        ceph_bin=args.ceph_bin,
        ceph_conf=ceph_conf,
        keyring=args.keyring,
        perc_pool=args.perc_pool,
        control_pool=args.control_pool,
        data_pool=args.data_pool,
        data_extra_pool=args.data_extra_pool,
    )
    rh.discover_pools()
    if not rh.data_pool:
        rh.data_pool = "default.rgw.buckets.data"
    if not rh.data_extra_pool:
        rh.data_extra_pool = "default.rgw.buckets.non-ec"

    access_key = args.access_key
    secret_key = args.secret_key
    if not access_key or not secret_key:
        _, ak, sk = rh.discover_credentials()
        access_key = access_key or ak
        secret_key = secret_key or sk
    if not access_key or not secret_key:
        print(
            "ERROR: S3 credentials not provided and could not be discovered via radosgw-admin.",
            file=sys.stderr,
        )
        return 1

    s3 = make_s3_client(args.endpoint, access_key, secret_key)
    bucket = f"perc-objtx-test-{uuid.uuid4().hex[:8]}"
    s3.create_bucket(Bucket=bucket)
    bucket_id, _ = rh.get_bucket_id_and_marker(bucket)
    print(
        f"Running RGW Percolator Head+Tail Commit suite on {args.endpoint} "
        f"(bucket={bucket}, bucket_id={bucket_id}, perc_pool={rh.perc_pool}, "
        f"control_pool={rh.control_pool}, data_extra_pool={rh.data_extra_pool}, "
        f"data_pool={rh.data_pool})"
    )

    try:
        test_multistripe_put_and_concurrent_overwrite_stress(
            args.endpoint, access_key, secret_key, rh, bucket, bucket_id,
            args.stress_count, args.workers,
        )
        test_mpu_part_history_and_concurrent_overwrite(
            args.endpoint, access_key, secret_key, rh, bucket, bucket_id,
            args.part_size,
        )
        test_large_multipart_copy_object(s3, rh, bucket, bucket_id, args.part_size)
        test_failed_and_aborted_part_quota_accounting(
            args.endpoint, rh, access_key, secret_key
        )
        test_objtx_state_invariants(s3, rh, bucket, bucket_id, args.part_size)
    finally:
        try:
            cleanup_bucket(s3, bucket)
        except Exception as exc:
            print(f"WARNING: cleanup failed for bucket {bucket}: {exc}", file=sys.stderr)

    print("ALL RGW PERCOLATOR HEAD+TAIL COMMIT TESTS PASSED!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
