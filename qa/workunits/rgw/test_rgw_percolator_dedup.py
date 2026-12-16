#!/usr/bin/env python3
"""
Live S3 / RADOS workunit verifying Percolator Dedup Slab Lifecycle &
Tail-Share Refcount coordination over librados-percolator and librados-tso
(`rgw_percolator_dedup = true`).

Covers three open RGW PRs:
  - #74945: Dedup must NEVER delete the dedup/shared RADOS pool even while
            concurrent non-slab objects exist in the pool.
  - #75114: Stale dedup slabs (from prior/aborted/expired scans) must be
            deterministically reaped without leaking SLB.* objects or
            clobbering active non-slab objects.
  - #72579: Concurrent duplicate objects + overwrite + copy / self-copy +
            delete during dedup (followed by immediate GC) must preserve
            exact intact bytes & SHA-256 on every surviving copy.
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import uuid

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

SLAB_OID_RE = re.compile(r"^SLB\.[0-9A-F]{3}\.[0-9A-F]{2}\.[0-9A-F]{4}$")


def make_payload(seed: str, size: int) -> bytes:
    """Generate deterministic pseudo-random bytes of exact length `size`."""
    out = bytearray()
    counter = 0
    while len(out) < size:
        block = hashlib.sha256(f"{seed}:{counter}".encode("utf-8")).digest()
        out.extend(block)
        counter += 1
    return bytes(out[:size])


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def split_pool_and_ns(pool_spec: str):
    """Split an RGW pool spec like 'pool:ns' into (pool, ns)."""
    if not pool_spec:
        return "", ""
    if ":" in pool_spec:
        pool, ns = pool_spec.split(":", 1)
        return pool, ns
    return pool_spec, ""


class RadosHelper:
    """Thin wrapper around `rados` and `radosgw-admin` CLI."""

    def __init__(self, rados_bin: str, rgw_admin_bin: str, ceph_conf: str,
                 keyring: str, control_pool: str, perc_pool: str,
                 dedup_pool: str, data_pool: str):
        self.rados_bin = self._resolve_bin(rados_bin)
        self.rgw_admin_bin = self._resolve_bin(rgw_admin_bin)
        self.ceph_conf = ceph_conf or self._discover_ceph_conf()
        self.keyring = keyring
        self.control_pool = control_pool
        self.perc_pool = perc_pool
        self.dedup_pool, self.dedup_ns = split_pool_and_ns(dedup_pool)
        self.data_pool = data_pool

    @staticmethod
    def _resolve_bin(name: str):
        if not name:
            return None
        if os.path.isfile(name) and os.access(name, os.X_OK):
            return name
        found = shutil.which(name)
        if found:
            return found
        for candidate_dir in (
            os.environ.get("CEPH_BIN", ""),
            os.path.join(os.environ.get("CEPH_BUILD_DIR", ""), "bin"),
            "./bin",
        ):
            if candidate_dir:
                p = os.path.join(candidate_dir, name)
                if os.path.isfile(p) and os.access(p, os.X_OK):
                    return p
        return None

    @staticmethod
    def _discover_ceph_conf() -> str:
        for candidate in (
            os.environ.get("CEPH_CONF", ""),
            os.path.join(os.getcwd(), "ceph.conf"),
            "/etc/ceph/ceph.conf",
        ):
            if candidate and os.path.isfile(candidate):
                return candidate
        return ""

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

    def discover_pools(self):
        """Discover control_pool, dedup_pool (and ns), and data_pool from zone params."""
        if not self.has_rgw_admin:
            return
        res = self.run_rgw_admin(["zone", "get"], check=False)
        if res.returncode != 0 or not res.stdout:
            return
        try:
            zone = json.loads(res.stdout.decode("utf-8"))
            if not self.control_pool and zone.get("control_pool"):
                self.control_pool, _ = split_pool_and_ns(zone["control_pool"])
            if not self.dedup_pool and zone.get("dedup_pool"):
                self.dedup_pool, self.dedup_ns = split_pool_and_ns(zone["dedup_pool"])
            for p in zone.get("placement_pools", []):
                if p.get("key") == "default-placement":
                    val = p.get("val", {})
                    if not self.data_pool:
                        dp = val.get("storage_classes", {}).get("STANDARD", {}).get("data_pool")
                        if dp:
                            self.data_pool, _ = split_pool_and_ns(dp)
                    break
        except Exception:
            pass

    def discover_credentials(self):
        """Obtain S3 access/secret keys from an existing vstart user or create one."""
        if not self.has_rgw_admin:
            return None, None
        for uid in ("test", "testid", "admin"):
            res = self.run_rgw_admin(["user", "info", f"--uid={uid}"], check=False)
            if res.returncode == 0 and res.stdout:
                try:
                    info = json.loads(res.stdout.decode("utf-8"))
                    keys = info.get("keys", [])
                    if keys:
                        return keys[0]["access_key"], keys[0]["secret_key"]
                except Exception:
                    pass
        uid = f"perc-dedup-user-{uuid.uuid4().hex[:8]}"
        res = self.run_rgw_admin(
            ["user", "create", f"--uid={uid}", "--display-name=Percolator Dedup Test"],
            check=False,
        )
        if res.returncode == 0 and res.stdout:
            info = json.loads(res.stdout.decode("utf-8"))
            keys = info.get("keys", [])
            if keys:
                return keys[0]["access_key"], keys[0]["secret_key"]
        return None, None

    def get_bucket_id(self, bucket_name: str):
        if not self.has_rgw_admin:
            return None
        res = self.run_rgw_admin(["bucket", "stats", f"--bucket={bucket_name}"], check=True)
        info = json.loads(res.stdout.decode("utf-8"))
        return info.get("id")

    def list_pools(self):
        res = self.run_rados(["lspools"], check=True)
        return [line.strip() for line in res.stdout.decode("utf-8").splitlines() if line.strip()]

    def pool_exists(self, pool: str) -> bool:
        return pool in self.list_pools()

    def _ns_args(self, ns: str):
        return ["-N", ns] if ns else []

    def put_rados_obj(self, pool: str, oid: str, data: bytes, ns: str = ""):
        self.run_rados(
            ["-p", pool] + self._ns_args(ns) + ["put", oid, "-"],
            check=True,
            input_bytes=data,
        )

    def get_rados_obj(self, pool: str, oid: str, ns: str = "") -> bytes:
        res = self.run_rados(
            ["-p", pool] + self._ns_args(ns) + ["get", oid, "-"],
            check=True,
        )
        return res.stdout

    def rm_rados_obj(self, pool: str, oid: str, ns: str = ""):
        self.run_rados(
            ["-p", pool] + self._ns_args(ns) + ["rm", oid],
            check=False,
        )

    def list_rados_objs(self, pool: str, ns: str = ""):
        res = self.run_rados(
            ["-p", pool] + self._ns_args(ns) + ["ls"],
            check=True,
        )
        return [line.strip() for line in res.stdout.decode("utf-8").splitlines() if line.strip()]

    def rados_obj_exists(self, pool: str, oid: str, ns: str = "") -> bool:
        res = self.run_rados(
            ["-p", pool] + self._ns_args(ns) + ["stat", oid],
            check=False,
        )
        return res.returncode == 0

    @staticmethod
    def _stats_stamp(stats):
        if not isinstance(stats, dict):
            return None
        t1 = (stats.get("worker_stats") or {}).get("time", {}).get("All shards time", {}).get("end time")
        t2 = (stats.get("md5_stats") or {}).get("time", {}).get("All shards time", {}).get("end time")
        return (t1, t2)

    def _read_dedup_stats(self):
        res = self.run_rgw_admin(["dedup", "stats"], check=False)
        if res.returncode == 0 and res.stdout:
            try:
                return json.loads(res.stdout.decode("utf-8"))
            except Exception:
                return None
        return None

    def trigger_dedup(self, mode: str = "exec", timeout_sec: int = 120):
        """Start a dedup scan via radosgw-admin and wait for a fresh completion."""
        if not self.has_rgw_admin:
            raise RuntimeError("radosgw-admin binary not found")
        prev_stats = self._read_dedup_stats()
        prev_stamp = self._stats_stamp(prev_stats)
        cmd = ["dedup", mode]
        if mode == "exec":
            cmd.append("--yes-i-really-mean-it")
        # dedup_restart_scan() performs a CAS swap_epoch() that can transiently
        # return -ECANCELED (125) if the prior background scan is finishing its
        # final epoch update right after dedup stats flips completed=true.
        res = None
        for attempt in range(10):
            res = self.run_rgw_admin(cmd, check=False)
            if res.returncode == 0:
                break
            if res.returncode == 125 and attempt < 9:
                time.sleep(0.5)
                continue
            break
        if res.returncode != 0:
            raise RuntimeError(
                f"radosgw-admin {' '.join(cmd)} failed (rc={res.returncode}): "
                f"stdout={res.stdout.decode('utf-8', 'replace')} "
                f"stderr={res.stderr.decode('utf-8', 'replace')}"
            )
        return self.wait_dedup_complete(timeout_sec=timeout_sec, prev_stamp=prev_stamp)

    def wait_dedup_complete(self, timeout_sec: int = 120, prev_stamp=None):
        """Poll `radosgw-admin dedup stats` until completed=true for a new run."""
        deadline = time.monotonic() + timeout_sec
        last_stats = None
        while time.monotonic() < deadline:
            stats = self._read_dedup_stats()
            if stats is not None:
                last_stats = stats
                stamp = self._stats_stamp(stats)
                if stats.get("completed") is True and stamp != (None, None) and stamp != prev_stamp:
                    return stats
            time.sleep(1.0)
        raise TimeoutError(
            f"Timed out after {timeout_sec}s waiting for dedup completion; "
            f"last_stats={last_stats}"
        )

    def gc_process_all(self):
        if not self.has_rgw_admin:
            return
        self.run_rgw_admin(["gc", "process", "--include-all"], check=False)


def make_s3_client(endpoint: str, access_key: str, secret_key: str):
    session = boto3.session.Session()
    return session.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="default",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 2},
        ),
    )


def cleanup_bucket(s3, bucket: str):
    try:
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket):
            for obj in page.get("Contents", []):
                try:
                    s3.delete_object(Bucket=bucket, Key=obj["Key"])
                except Exception:
                    pass
        s3.delete_bucket(Bucket=bucket)
    except Exception as exc:
        print(f"WARNING: cleanup failed for bucket {bucket}: {exc}", file=sys.stderr)


# ---------------------------------------------------------------------------
# Test 1 (#74945): Dedup NEVER deletes the dedup / shared RADOS pool
# ---------------------------------------------------------------------------

def test_pool_preservation_74945(s3, rh: RadosHelper, obj_size: int, timeout_sec: int):
    print("[Test 1] #74945: Dedup preserves dedup/shared RADOS pool & concurrent non-slab objects")
    bucket = f"perc-dedup-pool-{uuid.uuid4().hex[:8]}"
    sentinel_oid = f"perc-dedup-sentinel-{uuid.uuid4().hex[:8]}"
    sentinel_data = make_payload("sentinel-74945", 8192)
    sentinel_sha = sha256_hex(sentinel_data)

    s3.create_bucket(Bucket=bucket)
    try:
        # Upload duplicate objects large enough for dedup (>= 64 KiB default)
        dup_payload = make_payload("test1-dup-74945", obj_size)
        dup_sha = sha256_hex(dup_payload)
        for key in ("dup-a.bin", "dup-b.bin", "dup-c.bin"):
            s3.put_object(Bucket=bucket, Key=key, Body=dup_payload)

        # Ensure the dedup pool exists before placing the sentinel object
        if not rh.pool_exists(rh.dedup_pool):
            rh.trigger_dedup(mode="estimate", timeout_sec=timeout_sec)
            for _ in range(10):
                if rh.pool_exists(rh.dedup_pool):
                    break
                time.sleep(0.5)
            if not rh.pool_exists(rh.dedup_pool):
                # On a freshly initialized cluster where estimate found no slabs yet,
                # run exec once so sentinel placement tests #74945.
                rh.trigger_dedup(mode="exec", timeout_sec=timeout_sec)
                for _ in range(10):
                    if rh.pool_exists(rh.dedup_pool):
                        break
                    time.sleep(0.5)
            assert rh.pool_exists(rh.dedup_pool), (
                f"Dedup pool {rh.dedup_pool!r} does not exist after estimate/exec run"
            )

        # Place non-slab sentinel object in the dedup pool (and dedup_ns if set)
        rh.put_rados_obj(rh.dedup_pool, sentinel_oid, sentinel_data, ns=rh.dedup_ns)
        if rh.dedup_ns:
            rh.put_rados_obj(rh.dedup_pool, sentinel_oid, sentinel_data, ns="")

        # Execute full dedup scan while sentinel object lives in dedup_pool
        stats = rh.trigger_dedup(mode="exec", timeout_sec=timeout_sec)
        assert stats.get("completed") is True, f"Dedup exec did not complete: {stats}"

        # Verify pool was NEVER deleted!
        assert rh.pool_exists(rh.dedup_pool), (
            f"REGRESSION #74945: dedup deleted RADOS pool {rh.dedup_pool!r}!"
        )

        # Verify sentinel object survived completely intact
        got_sentinel = rh.get_rados_obj(rh.dedup_pool, sentinel_oid, ns=rh.dedup_ns)
        assert sha256_hex(got_sentinel) == sentinel_sha, (
            "REGRESSION #74945: sentinel object in dedup pool was corrupted or lost!"
        )
        if rh.dedup_ns:
            got_default_ns = rh.get_rados_obj(rh.dedup_pool, sentinel_oid, ns="")
            assert sha256_hex(got_default_ns) == sentinel_sha, (
                "REGRESSION #74945: default-ns sentinel object in shared pool was lost!"
            )

        # Verify Percolator cluster registry object exists in perc_pool
        if rh.perc_pool:
            assert rh.rados_obj_exists(rh.perc_pool, "perc.dedup.cluster"), (
                f"Expected perc.dedup.cluster in Percolator pool {rh.perc_pool!r} "
                "(is radosgw running with rgw_percolator_dedup = true?)"
            )

        # Verify all deduplicated S3 objects read back intact
        for key in ("dup-a.bin", "dup-b.bin", "dup-c.bin"):
            body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
            assert len(body) == len(dup_payload) and sha256_hex(body) == dup_sha, (
                f"Data mismatch on {key} after dedup"
            )

        # Wait for Test 1's post-barrier remove_stale_slabs() sweep to drain so
        # subsequent tests do not race with Test 1's background slab cleanup.
        drain_deadline = time.monotonic() + 10.0
        while time.monotonic() < drain_deadline:
            slabs_left = [
                o for o in rh.list_rados_objs(rh.dedup_pool, ns=rh.dedup_ns)
                if o.startswith("SLB.")
            ]
            if not slabs_left:
                break
            time.sleep(0.25)

        print(
            f"  PASS: pool {rh.dedup_pool!r} preserved, sentinel intact, "
            "perc.dedup.cluster active, 3/3 duplicates verified"
        )
    finally:
        rh.rm_rados_obj(rh.dedup_pool, sentinel_oid, ns=rh.dedup_ns)
        if rh.dedup_ns:
            rh.rm_rados_obj(rh.dedup_pool, sentinel_oid, ns="")
        cleanup_bucket(s3, bucket)


# ---------------------------------------------------------------------------
# Test 2 (#75114): Stale dedup slab cleanup without leaking or clobbering
# ---------------------------------------------------------------------------

def test_stale_slab_cleanup_75114(s3, rh: RadosHelper, obj_size: int, timeout_sec: int):
    print("[Test 2] #75114: Stale dedup SLB.* slabs reaped cleanly; non-slab objects untouched")
    bucket = f"perc-dedup-slabs-{uuid.uuid4().hex[:8]}"
    keep_oid = f"active-nonslab-{uuid.uuid4().hex[:8]}"
    keep_data = make_payload("keep-75114", 4096)
    keep_sha = sha256_hex(keep_data)
    stale_slabs = [
        "SLB.000.00.0000",
        "SLB.001.00.0001",
        "SLB.002.00.0002",
        "SLB.003.01.0007",
    ]

    s3.create_bucket(Bucket=bucket)
    try:
        dup_payload = make_payload("test2-dup-75114", obj_size)
        for key in ("slab-dup-1.bin", "slab-dup-2.bin"):
            s3.put_object(Bucket=bucket, Key=key, Body=dup_payload)

        # Ensure dedup pool exists
        if not rh.pool_exists(rh.dedup_pool):
            rh.trigger_dedup(mode="estimate", timeout_sec=timeout_sec)

        # Seed synthetic stale slab objects (simulating a crashed/aborted prior scan)
        # alongside an unrelated non-slab object in the same pool/namespace.
        rh.put_rados_obj(rh.dedup_pool, keep_oid, keep_data, ns=rh.dedup_ns)
        stale_blob = b"STALE_SLAB_BYTES_FROM_CRASHED_PRIOR_SCAN"
        for slab_oid in stale_slabs:
            rh.put_rados_obj(rh.dedup_pool, slab_oid, stale_blob, ns=rh.dedup_ns)

        pre_objs = set(rh.list_rados_objs(rh.dedup_pool, ns=rh.dedup_ns))
        for slab_oid in stale_slabs:
            assert slab_oid in pre_objs, f"Failed to seed stale slab {slab_oid}"
        assert keep_oid in pre_objs, f"Failed to seed non-slab object {keep_oid}"

        # Run full dedup scan: startup stale-slab reap + completion cleanup must
        # delete all dead SLB.* slabs (seeded AND newly created) without touching keep_oid.
        stats = rh.trigger_dedup(mode="exec", timeout_sec=timeout_sec)
        assert stats.get("completed") is True, f"Dedup exec did not complete: {stats}"

        assert rh.pool_exists(rh.dedup_pool), (
            f"Dedup pool {rh.dedup_pool!r} disappeared during stale-slab cleanup!"
        )

        # Wait briefly for post-barrier slab cleanup (Background::run removes
        # scan slabs right after md5_shards_barrier sets completed=true).
        remaining_slabs = []
        cleanup_deadline = time.monotonic() + 10.0
        while True:
            post_objs = rh.list_rados_objs(rh.dedup_pool, ns=rh.dedup_ns)
            remaining_slabs = [o for o in post_objs if SLAB_OID_RE.match(o)]
            if not remaining_slabs or time.monotonic() >= cleanup_deadline:
                break
            time.sleep(0.25)
        assert not remaining_slabs, (
            f"REGRESSION #75114: leaked SLB.* slabs left in {rh.dedup_pool!r}: {remaining_slabs}"
        )

        # Non-slab object MUST remain completely untouched
        got_keep = rh.get_rados_obj(rh.dedup_pool, keep_oid, ns=rh.dedup_ns)
        assert sha256_hex(got_keep) == keep_sha, (
            "REGRESSION #75114: non-slab object in dedup pool was clobbered!"
        )

        print(
            f"  PASS: {len(stale_slabs)} seeded stale slabs + all scan slabs cleaned "
            f"(0 leaked), non-slab object {keep_oid!r} preserved intact"
        )
    finally:
        for slab_oid in stale_slabs:
            rh.rm_rados_obj(rh.dedup_pool, slab_oid, ns=rh.dedup_ns)
        rh.rm_rados_obj(rh.dedup_pool, keep_oid, ns=rh.dedup_ns)
        cleanup_bucket(s3, bucket)


# ---------------------------------------------------------------------------
# Test 3 (#72579): Concurrent dedup + overwrite + copy / self-copy + delete
# ---------------------------------------------------------------------------

def test_concurrent_dedup_overwrite_copy_delete_72579(
    endpoint: str,
    access_key: str,
    secret_key: str,
    s3,
    rh: RadosHelper,
    obj_size: int,
    large_size: int,
    timeout_sec: int,
):
    print(
        "[Test 3] #72579: Concurrent dedup + overwrite + copy/self-copy + delete "
        "+ immediate GC preserves surviving copies"
    )
    bucket = f"perc-dedup-race-{uuid.uuid4().hex[:8]}"
    s3.create_bucket(Bucket=bucket)

    try:
        num_groups = 6
        # Track all valid SHA-256 digests per key (original + any committed overwrite)
        valid_digests = {}
        digests_lock = threading.Lock()
        created_copies = []
        copies_lock = threading.Lock()
        deleted_keys = set()
        deleted_lock = threading.Lock()
        errors = []
        errors_lock = threading.Lock()
        stop_evt = threading.Event()

        def record_err(msg: str):
            with errors_lock:
                errors.append(msg)

        # 1. Seed 6 duplicate groups (each with 3 identical objects) + 1 large
        #    multi-stripe (>4 MiB) duplicate pair to exercise both split-head
        #    and multi-tail sharing paths.
        for g in range(num_groups):
            payload = make_payload(f"race-72579-grp-{g}", obj_size)
            digest = sha256_hex(payload)
            for role in ("src", "dup1", "dup2"):
                key = f"grp-{g}-{role}.bin"
                s3.put_object(Bucket=bucket, Key=key, Body=payload)
                valid_digests[key] = {digest}

        large_keys = []
        if large_size > 0:
            large_payload = make_payload("race-72579-large-multistripe", large_size)
            large_digest = sha256_hex(large_payload)
            for role in ("src", "dup1", "dup2"):
                key = f"large-{role}.bin"
                s3.put_object(Bucket=bucket, Key=key, Body=large_payload)
                valid_digests[key] = {large_digest}
                large_keys.append(key)

        # Run an initial dedup pass so shared manifests & perc.dedup.tail.* exist
        # BEFORE the concurrent overwrite/copy/delete storm, then run a second
        # dedup pass DURING the concurrent storm!
        stats1 = rh.trigger_dedup(mode="exec", timeout_sec=timeout_sec)
        assert stats1.get("completed") is True, f"Initial dedup failed: {stats1}"

        # Seed fresh un-deduped duplicates right before launching concurrent workers
        # so the second dedup pass actively races with copy/overwrite/delete!
        for g in range(num_groups):
            payload = make_payload(f"race-72579-fresh-{g}", obj_size)
            digest = sha256_hex(payload)
            for role in ("fsrc", "fdup1", "fdup2"):
                key = f"grp-{g}-{role}.bin"
                s3.put_object(Bucket=bucket, Key=key, Body=payload)
                valid_digests[key] = {digest}

        # Worker A: trigger dedup exec while concurrent S3 ops are running
        def dedup_worker():
            try:
                stats2 = rh.trigger_dedup(mode="exec", timeout_sec=timeout_sec)
                if stats2.get("completed") is not True:
                    record_err(f"Concurrent dedup did not complete: {stats2}")
            except Exception as exc:
                record_err(f"dedup_worker failed: {exc}")
            finally:
                stop_evt.set()

        # Worker B: cross-key copy AND zero-copy metadata-replace self-copy (#72579!)
        def copy_worker():
            cli = make_s3_client(endpoint, access_key, secret_key)
            step = 0
            copy_targets = [
                "grp-0-dup2.bin",
                "grp-1-dup2.bin",
                "grp-2-dup2.bin",
                "grp-3-dup1.bin",
                "grp-4-dup2.bin",
                "grp-5-dup2.bin",
                "grp-0-fdup1.bin",
                "grp-1-fdup1.bin",
                "grp-2-fdup2.bin",
            ]
            if large_keys:
                copy_targets.append("large-dup1.bin")

            while not stop_evt.is_set() and step < 18:
                src_k = copy_targets[step % len(copy_targets)]
                dst_k = f"copy-{step}-{src_k}"
                try:
                    # Cross-key copy
                    cli.copy_object(
                        Bucket=bucket,
                        Key=dst_k,
                        CopySource={"Bucket": bucket, "Key": src_k},
                    )
                    with digests_lock:
                        valid_digests[dst_k] = set(valid_digests[src_k])
                    with copies_lock:
                        created_copies.append(dst_k)

                    # Zero-copy self-copy with metadata replacement (reproduces #72579!)
                    cli.copy_object(
                        Bucket=bucket,
                        Key=src_k,
                        CopySource={"Bucket": bucket, "Key": src_k},
                        MetadataDirective="REPLACE",
                        Metadata={"self-copy-step": str(step)},
                    )

                    # Read back copy immediately and verify integrity
                    got = cli.get_object(Bucket=bucket, Key=dst_k)["Body"].read()
                    got_sha = sha256_hex(got)
                    with digests_lock:
                        expected_set = set(valid_digests[dst_k])
                    if got_sha not in expected_set:
                        record_err(
                            f"copy_worker: corrupt read on {dst_k}: sha={got_sha} "
                            f"not in {expected_set}"
                        )
                except ClientError as exc:
                    code = exc.response["Error"]["Code"]
                    if code not in ("NoSuchKey", "OperationAborted", "PreconditionFailed", "404"):
                        record_err(f"copy_worker step={step} src={src_k}: {exc}")
                except Exception as exc:
                    record_err(f"copy_worker step={step} src={src_k}: {exc}")
                step += 1

        # Worker C: concurrent overwrites on selected keys (both src and dup1)
        def overwrite_worker():
            cli = make_s3_client(endpoint, access_key, secret_key)
            overwrite_keys = [
                "grp-0-src.bin",
                "grp-1-dup1.bin",
                "grp-2-src.bin",
                "grp-0-fsrc.bin",
                "grp-1-fsrc.bin",
            ]
            step = 0
            while not stop_evt.is_set() and step < 15:
                k = overwrite_keys[step % len(overwrite_keys)]
                new_body = make_payload(f"overwrite-{k}-{step}", obj_size + (step % 3) * 4096)
                new_sha = sha256_hex(new_body)
                with digests_lock:
                    valid_digests[k].add(new_sha)
                try:
                    cli.put_object(Bucket=bucket, Key=k, Body=new_body)
                except Exception as exc:
                    record_err(f"overwrite_worker step={step} key={k}: {exc}")
                step += 1

        # Worker D: delete one copy from groups 3, 4, 5 (and large-src) while
        # surviving copies MUST keep their data intact!
        def delete_worker():
            cli = make_s3_client(endpoint, access_key, secret_key)
            to_delete = [
                "grp-3-src.bin",
                "grp-4-src.bin",
                "grp-5-dup1.bin",
                "grp-3-fsrc.bin",
                "grp-4-fsrc.bin",
                "grp-5-fdup1.bin",
            ]
            if large_keys:
                to_delete.append("large-src.bin")
            # Stagger deletes slightly across the dedup window
            for k in to_delete:
                try:
                    cli.delete_object(Bucket=bucket, Key=k)
                    with deleted_lock:
                        deleted_keys.add(k)
                except Exception as exc:
                    record_err(f"delete_worker key={k}: {exc}")
                time.sleep(0.15)

        threads = [
            threading.Thread(target=dedup_worker),
            threading.Thread(target=copy_worker),
            threading.Thread(target=overwrite_worker),
            threading.Thread(target=delete_worker),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"Concurrent dedup/copy/overwrite/delete errors: {errors[:5]}"

        # Force immediate GC processing so any prematurely unreferenced tail
        # object would be deleted right now and fail verification below!
        rh.gc_process_all()

        # Verify EVERY surviving object reads back with exact intact SHA-256!
        surviving_keys = [
            k for k in sorted(valid_digests.keys()) if k not in deleted_keys
        ]
        assert surviving_keys, "No surviving keys to verify!"
        for k in surviving_keys:
            got = s3.get_object(Bucket=bucket, Key=k)["Body"].read()
            got_sha = sha256_hex(got)
            assert got_sha in valid_digests[k], (
                f"REGRESSION #72579: surviving object {k!r} has corrupt/unexpected "
                f"SHA-256 {got_sha} (expected one of {valid_digests[k]})"
            )

        # Verify deleted keys are actually gone
        for k in sorted(deleted_keys):
            try:
                s3.get_object(Bucket=bucket, Key=k)
                raise AssertionError(f"Deleted key {k!r} unexpectedly still readable!")
            except ClientError as exc:
                assert exc.response["Error"]["Code"] in ("NoSuchKey", "404"), (
                    f"Unexpected error for deleted key {k!r}: {exc}"
                )

        # Verify Percolator tail-share coordination objects were created in perc_pool
        tail_perc_count = 0
        if rh.perc_pool:
            ctl_objs = rh.list_rados_objs(rh.perc_pool)
            tail_perc_count = sum(1 for o in ctl_objs if o.startswith("perc.dedup.tail."))
            assert tail_perc_count > 0, (
                f"Expected perc.dedup.tail.* objects in Percolator pool {rh.perc_pool!r} "
                "(is radosgw running with rgw_percolator_dedup = true?)"
            )

        print(
            f"  PASS: {len(surviving_keys)}/{len(surviving_keys)} surviving copies "
            f"(including {len(created_copies)} concurrent copies & post-GC readback) "
            f"verified intact; {len(deleted_keys)} deleted cleanly; "
            f"perc.dedup.tail.* objects={tail_perc_count}"
        )
    finally:
        cleanup_bucket(s3, bucket)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="RGW Percolator Dedup Slab Lifecycle & Tail-Share Refcount Workunit"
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
        "--control-pool",
        default=os.environ.get("RGW_CONTROL_POOL", ""),
    )
    parser.add_argument(
        "--perc-pool",
        default="",
        help="RADOS pool storing Percolator coordination objects (default: zone control_pool)",
    )
    parser.add_argument(
        "--dedup-pool",
        default=os.environ.get("RGW_DEDUP_POOL", ""),
    )
    parser.add_argument(
        "--data-pool",
        default=os.environ.get("RGW_DATA_POOL", ""),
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
        "--ceph-conf",
        default=os.environ.get("CEPH_CONF", ""),
    )
    parser.add_argument(
        "--keyring",
        default="",
    )
    parser.add_argument(
        "--obj-size",
        type=int,
        default=256 * 1024,
        help="Object size in bytes for standard duplicate tests (default: 256 KiB)",
    )
    parser.add_argument(
        "--large-size",
        type=int,
        default=5 * 1024 * 1024,
        help="Multi-stripe object size in bytes for tail-sharing race test (default: 5 MiB; 0 to disable)",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=120,
        help="Timeout in seconds for each dedup scan completion (default: 120)",
    )
    args = parser.parse_args()

    rh = RadosHelper(
        rados_bin=args.rados_bin,
        rgw_admin_bin=args.rgw_admin_bin,
        ceph_conf=args.ceph_conf,
        keyring=args.keyring,
        control_pool=args.control_pool,
        perc_pool=args.perc_pool,
        dedup_pool=args.dedup_pool,
        data_pool=args.data_pool,
    )
    rh.discover_pools()
    if not rh.control_pool:
        rh.control_pool = "default.rgw.control"
    if not rh.perc_pool:
        rh.perc_pool = rh.control_pool
    if not rh.dedup_pool:
        rh.dedup_pool = "default.rgw.dedup"
    if not rh.data_pool:
        rh.data_pool = "default.rgw.buckets.data"

    if not rh.has_rados or not rh.has_rgw_admin:
        print(
            f"ERROR: rados ({rh.rados_bin}) and radosgw-admin ({rh.rgw_admin_bin}) are required.",
            file=sys.stderr,
        )
        return 1

    access_key = args.access_key
    secret_key = args.secret_key
    if not access_key or not secret_key:
        ak, sk = rh.discover_credentials()
        access_key = access_key or ak
        secret_key = secret_key or sk
    if not access_key or not secret_key:
        print(
            "ERROR: S3 credentials not provided and could not be discovered via radosgw-admin.",
            file=sys.stderr,
        )
        return 1

    s3 = make_s3_client(args.endpoint, access_key, secret_key)
    dedup_pool_disp = f"{rh.dedup_pool}:{rh.dedup_ns}" if rh.dedup_ns else rh.dedup_pool
    print(
        f"Running RGW Percolator Dedup suite on {args.endpoint} "
        f"(control_pool={rh.control_pool}, perc_pool={rh.perc_pool}, "
        f"dedup_pool={dedup_pool_disp}, data_pool={rh.data_pool})"
    )

    test_pool_preservation_74945(s3, rh, args.obj_size, args.timeout)
    test_stale_slab_cleanup_75114(s3, rh, args.obj_size, args.timeout)
    test_concurrent_dedup_overwrite_copy_delete_72579(
        args.endpoint,
        access_key,
        secret_key,
        s3,
        rh,
        args.obj_size,
        args.large_size,
        args.timeout,
    )

    print("ALL RGW PERCOLATOR DEDUP TESTS PASSED!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
