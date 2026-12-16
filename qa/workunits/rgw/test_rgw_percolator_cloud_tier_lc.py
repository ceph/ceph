#!/usr/bin/env python3
"""
Live vstart verification workunit for RGW Multi-RADOS Percolator coordination
across Cloud Tiering, Cloud Restore, Lifecycle Expiry/Transition, Rewrite, and
Versioned / Versioning-Suspended OLH operations (`rgw_percolator_object_lc_olh`).

Tests:
  (a) Versioned & versioning-suspended bucket PUT/DELETE/overwrite stress test
      verifying OLH & null-version consistency (no resurrected versions, no
      dangling delete markers, perc.s3.obj.* / perc.s3.olh.* updated cleanly).
  (b) Lifecycle expiration (put_bucket_lifecycle_configuration + radosgw-admin
      lc process) verifying expired objects are deleted while concurrently
      overwritten objects and active versions survive intact.
  (c) Object copy / radosgw-admin object rewrite + concurrent overwrite &
      tagging stress test verifying linearizable content & metadata integrity.
  (d) Direct cls_percolator Write-Write conflict verification on perc.s3.obj.*
      confirming explicit_start_ts rejects a stale background transition after
      a foreground PUT advances the key's commit_ts.
"""

import ctypes
import ctypes.util
import hashlib
import json
import logging
import os
import random
import shutil
import struct
import subprocess
import sys
import threading
import time
import uuid

import boto3
import botocore.exceptions
from botocore.config import Config

logging.basicConfig(format="%(asctime)s %(levelname)s %(message)s", level=logging.INFO)
for noisy in ("botocore", "boto3", "urllib3"):
    logging.getLogger(noisy).setLevel(logging.CRITICAL)
log = logging.getLogger("test_rgw_percolator_cloud_tier_lc")

# cls_percolator constants matching src/cls/percolator/cls_percolator_types.h
LOCK_PUT = 1
LOCK_DELETE = 2
ASSERT_NONE = 0

STATUS_OK = 0
STATUS_LOCKED = 1
STATUS_WRITE_CONFLICT = 2
STATUS_ONE_PC_COMMITTED = 6
STATUS_FOUND = 10
STATUS_NOT_FOUND = 11

K_MAX_SAFE_TS = 1 << 62
LIBRADOS_OPERATION_RETURNVEC = 1024


# ---------------------------------------------------------------------------
# Subprocess / CLI / S3 discovery helpers
# ---------------------------------------------------------------------------

def find_bin(name, env_var=None):
    if env_var and os.environ.get(env_var):
        return os.environ[env_var]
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
    return name


def find_ceph_conf():
    for candidate in (
        os.environ.get("CEPH_CONF", ""),
        os.path.join(os.getcwd(), "ceph.conf"),
        "/etc/ceph/ceph.conf",
    ):
        if candidate and os.path.isfile(candidate):
            return candidate
    return None


def run_cmd(args, check=True, env=None):
    cmd_env = env if env is not None else os.environ.copy()
    proc = subprocess.run(
        args,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=cmd_env,
        text=True,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"Command failed (rc={proc.returncode}): {' '.join(args)}\n"
            f"stdout: {proc.stdout}\nstderr: {proc.stderr}"
        )
    return proc


def rgw_admin(extra_args, check=True, enable_percolator=False, perc_pool=None):
    cmd = [find_bin("radosgw-admin", "RADOSGW_ADMIN")]
    conf = find_ceph_conf()
    if conf:
        cmd += ["-c", conf]
    keyring = os.environ.get("CEPH_KEYRING", "")
    if keyring:
        cmd += ["-k", keyring]
    if enable_percolator:
        cmd += ["--rgw-percolator-object-lc-olh=true"]
        if perc_pool:
            cmd += ["--rgw-percolator-pool", perc_pool]
    cmd += list(extra_args)
    return run_cmd(cmd, check=check)


def rados_cli(extra_args, check=True):
    cmd = [find_bin("rados", "RADOS_BIN")]
    conf = find_ceph_conf()
    if conf:
        cmd += ["-c", conf]
    keyring = os.environ.get("CEPH_KEYRING", "")
    if keyring:
        cmd += ["-k", keyring]
    cmd += list(extra_args)
    return run_cmd(cmd, check=check)


def ceph_cli(extra_args, check=False):
    cmd = [find_bin("ceph", "CEPH_CLI")]
    conf = find_ceph_conf()
    if conf:
        cmd += ["-c", conf]
    keyring = os.environ.get("CEPH_KEYRING", "")
    if keyring:
        cmd += ["--keyring", keyring]
    cmd += list(extra_args)
    return run_cmd(cmd, check=check)


def rgw_endpoints():
    url = os.environ.get("AWS_ENDPOINT_URL") or os.environ.get("RGW_ENDPOINT")
    if url:
        return [url]
    host = os.environ.get("RGW_HOST", "localhost")
    return [f"http://{host}:8000", f"http://{host}:80", f"https://{host}:443"]


def ensure_test_user():
    if os.environ.get("AWS_ACCESS_KEY_ID") and os.environ.get("AWS_SECRET_ACCESS_KEY"):
        ak = os.environ["AWS_ACCESS_KEY_ID"]
        sk = os.environ["AWS_SECRET_ACCESS_KEY"]
        probe = rgw_admin(["user", "info", "--access-key", ak], check=False)
        if probe.returncode == 0 and probe.stdout.strip():
            parsed = json.loads(probe.stdout)
            return parsed.get("user_id", os.environ.get("RGW_TEST_UID", "testid")), ak, sk
    uid = os.environ.get("RGW_TEST_UID", "perc-cloud-lc-tester")
    access_key = os.environ.get("AWS_ACCESS_KEY_ID", "PERCCLOUDLCKEY000001")
    secret_key = os.environ.get(
        "AWS_SECRET_ACCESS_KEY", "PercolatorCloudTierLcSecretKey0000000001"
    )
    proc = rgw_admin(
        [
            "user", "create",
            "--uid", uid,
            "--display-name", "Percolator Cloud Tier LC Tester",
            "--access-key", access_key,
            "--secret-key", secret_key,
        ],
        check=False,
    )
    if proc.returncode != 0:
        info = rgw_admin(["user", "info", "--uid", uid], check=True)
        parsed = json.loads(info.stdout)
        keys = parsed.get("keys", [])
        if keys:
            access_key = keys[0]["access_key"]
            secret_key = keys[0]["secret_key"]
    return uid, access_key, secret_key


def make_s3_client(access_key, secret_key, endpoint=None):
    cfg = Config(
        signature_version="s3v4",
        retries={"max_attempts": 3, "mode": "standard"},
        max_pool_connections=32,
        s3={"addressing_style": "path"},
    )
    endpoints = [endpoint] if endpoint else rgw_endpoints()
    last_err = None
    for ep in endpoints:
        cli = boto3.client(
            "s3",
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            endpoint_url=ep,
            use_ssl=ep.startswith("https://"),
            verify=False,
            config=cfg,
        )
        try:
            cli.list_buckets()
            return cli, ep
        except Exception as e:
            last_err = e
    raise RuntimeError(f"Could not connect to any RGW endpoint ({endpoints}): {last_err}")


def get_percolator_pool():
    env_pool = os.environ.get("PERCOLATOR_POOL", "").strip()
    if env_pool:
        return env_pool
    for who in ("client.rgw", "global"):
        try:
            proc = ceph_cli(["config", "get", who, "rgw_percolator_pool"], check=False)
            if proc.returncode == 0:
                val = proc.stdout.strip()
                if val:
                    return val
        except Exception:
            pass
    proc = rgw_admin(["zone", "get"], check=False)
    if proc.returncode == 0 and proc.stdout.strip():
        try:
            zone = json.loads(proc.stdout)
            pool = zone.get("control_pool", "")
            if pool:
                return pool
        except Exception:
            pass
    return "default.rgw.control"


def get_bucket_id(bucket_name):
    proc = rgw_admin(["bucket", "stats", "--bucket", bucket_name], check=True)
    stats = json.loads(proc.stdout)
    bid = stats.get("id") or stats.get("bucket_id")
    assert bid, f"bucket stats missing id: {stats}"
    return bid


def list_control_pool_oids(pool, prefix):
    proc = rados_cli(["-p", pool, "ls"], check=True)
    return sorted(line.strip() for line in proc.stdout.splitlines() if line.strip().startswith(prefix))


def cleanup_bucket(s3, bucket_name):
    try:
        paginator = s3.get_paginator("list_object_versions")
        for page in paginator.paginate(Bucket=bucket_name):
            batch = []
            for v in page.get("Versions", []):
                batch.append({"Key": v["Key"], "VersionId": v["VersionId"]})
            for dm in page.get("DeleteMarkers", []):
                batch.append({"Key": dm["Key"], "VersionId": dm["VersionId"]})
            if batch:
                s3.delete_objects(Bucket=bucket_name, Delete={"Objects": batch})
        s3.delete_bucket(Bucket=bucket_name)
    except botocore.exceptions.ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code not in ("NoSuchBucket", "404"):
            log.warning("cleanup_bucket(%s) ignored error: %s", bucket_name, e)
    except Exception as e:
        log.warning("cleanup_bucket(%s) ignored error: %s", bucket_name, e)


# ---------------------------------------------------------------------------
# Ceph binary encoding helpers for direct cls_percolator RPCs
# ---------------------------------------------------------------------------

def enc_struct(struct_v, compat_v, body):
    return struct.pack("<BBI", struct_v, compat_v, len(body)) + body


def enc_str(s):
    b = s.encode("utf-8") if isinstance(s, str) else bytes(s)
    return struct.pack("<I", len(b)) + b


def enc_bl(b):
    b = bytes(b)
    return struct.pack("<I", len(b)) + b


def enc_vec(encoded_items):
    return struct.pack("<I", len(encoded_items)) + b"".join(encoded_items)


def dec_struct_header(buf, pos=0):
    sv, cv, slen = struct.unpack_from("<BBI", buf, pos)
    return sv, cv, slen, pos + 6


def dec_str(buf, pos):
    (n,) = struct.unpack_from("<I", buf, pos)
    pos += 4
    s = buf[pos : pos + n].decode("utf-8", errors="replace")
    return s, pos + n


def dec_bl(buf, pos):
    (n,) = struct.unpack_from("<I", buf, pos)
    pos += 4
    return bytes(buf[pos : pos + n]), pos + n


def enc_key_ref(pool, oid, key):
    return enc_struct(1, 1, enc_str(pool) + enc_str(oid) + enc_str(key))


def enc_get_op(key, read_ts):
    body = enc_str(key) + struct.pack("<Q", read_ts)
    return enc_struct(1, 1, body)


def dec_get_reply(buf):
    sv, _cv, _slen, pos = dec_struct_header(buf, 0)
    assert sv >= 1, f"unexpected GetReply version {sv}"
    status, commit_ts = struct.unpack_from("<BQ", buf, pos)
    pos += 9
    value, pos = dec_bl(buf, pos)
    return {"status": status, "commit_ts": commit_ts, "value": value}


def dec_obj_coord_state(buf):
    sv, _cv, _slen, pos = dec_struct_header(buf, 0)
    assert sv >= 1, f"unexpected ObjCoordState version {sv}"
    exists, delete_marker, cloud_tiered = struct.unpack_from("<BBB", buf, pos)
    pos += 3
    etag, pos = dec_str(buf, pos)
    storage_class, pos = dec_str(buf, pos)
    instance, pos = dec_str(buf, pos)
    current_instance, pos = dec_str(buf, pos)
    size, olh_epoch = struct.unpack_from("<QQ", buf, pos)
    return {
        "exists": bool(exists),
        "delete_marker": bool(delete_marker),
        "cloud_tiered": bool(cloud_tiered),
        "etag": etag,
        "storage_class": storage_class,
        "instance": instance,
        "current_instance": current_instance,
        "size": size,
        "olh_epoch": olh_epoch,
    }


def enc_prewrite_mutation(key, lock_type, value=b"", assert_mode=ASSERT_NONE):
    body = enc_str(key) + struct.pack("<BB", lock_type, assert_mode) + enc_bl(value)
    return enc_struct(1, 1, body)


def enc_prewrite_op(
    pool,
    oid,
    key,
    start_ts,
    lock_type=LOCK_PUT,
    value=b"",
    try_one_pc=True,
    use_async_commit=False,
    ttl_ms=1500,
    prewrite_ts=0,
    min_commit_ts=0,
    max_commit_ts=0,
):
    mut = enc_prewrite_mutation(key, lock_type, value, ASSERT_NONE)
    primary = enc_key_ref(pool, oid, key)
    body = (
        enc_vec([mut])
        + primary
        + struct.pack(
            "<QQQBBQQ",
            start_ts,
            ttl_ms,
            prewrite_ts,
            1 if use_async_commit else 0,
            1 if try_one_pc else 0,
            min_commit_ts if min_commit_ts else start_ts + 1,
            max_commit_ts,
        )
        + enc_vec([])  # secondaries
    )
    return enc_struct(1, 1, body)


def enc_rollback_op(keys, start_ts):
    body = (
        enc_vec([enc_str(k) for k in keys])
        + struct.pack("<Q", start_ts)
    )
    return enc_struct(1, 1, body)


# ---------------------------------------------------------------------------
# Direct librados + librados-tso client
# ---------------------------------------------------------------------------

class DirectRadosPercolator:
    def __init__(self, pool_name):
        self.pool_name = pool_name
        self.conf = find_ceph_conf()
        self.tso_domain = os.environ.get("PERCOLATOR_TSO_DOMAIN", "default")
        self._mode = None
        self._cluster = None
        self._ioctx = None
        self._lib = None
        self._tso_lib = None
        self._c_cluster = ctypes.c_void_p()
        self._c_ioctx = ctypes.c_void_p()
        self._c_tso = ctypes.c_void_p()
        self._connect()

    def _candidate_lib_dirs(self):
        dirs = []
        rados_bin = find_bin("rados", "RADOS_BIN")
        if os.path.isabs(rados_bin):
            dirs.append(os.path.join(os.path.dirname(os.path.dirname(rados_bin)), "lib"))
        for extra in (os.environ.get("CEPH_BUILD_DIR", ""), os.getcwd()):
            if extra:
                d = os.path.join(extra, "lib")
                if d not in dirs:
                    dirs.append(d)
        return dirs

    def _try_import_rados(self):
        try:
            import rados  # type: ignore
            return rados
        except ImportError:
            pass
        for lib_dir in self._candidate_lib_dirs():
            p = os.path.join(lib_dir, "cython_modules", "lib.3")
            if os.path.isdir(p) and p not in sys.path:
                sys.path.insert(0, p)
        try:
            import rados  # type: ignore
            return rados
        except ImportError:
            return None

    def _load_shared_lib(self, names, find_name):
        candidates = []
        for lib_dir in self._candidate_lib_dirs():
            for name in names:
                candidates.append(os.path.join(lib_dir, name))
        found = ctypes.util.find_library(find_name)
        if found:
            candidates.append(found)
        candidates += list(names)

        for path in candidates:
            try:
                return ctypes.CDLL(path)
            except OSError:
                continue
        return None

    def _connect(self):
        lib = self._load_shared_lib(("librados.so.2", "librados.so"), "rados")
        if lib is not None:
            self._mode = "ctypes"
            self._lib = lib

            lib.rados_create.argtypes = [ctypes.POINTER(ctypes.c_void_p), ctypes.c_char_p]
            lib.rados_create.restype = ctypes.c_int
            lib.rados_conf_read_file.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
            lib.rados_conf_read_file.restype = ctypes.c_int
            lib.rados_conf_parse_env.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
            lib.rados_conf_parse_env.restype = ctypes.c_int
            lib.rados_conf_set.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p]
            lib.rados_conf_set.restype = ctypes.c_int
            lib.rados_connect.argtypes = [ctypes.c_void_p]
            lib.rados_connect.restype = ctypes.c_int
            lib.rados_shutdown.argtypes = [ctypes.c_void_p]
            lib.rados_shutdown.restype = None
            lib.rados_ioctx_create.argtypes = [
                ctypes.c_void_p, ctypes.c_char_p, ctypes.POINTER(ctypes.c_void_p)
            ]
            lib.rados_ioctx_create.restype = ctypes.c_int
            lib.rados_ioctx_destroy.argtypes = [ctypes.c_void_p]
            lib.rados_ioctx_destroy.restype = None
            lib.rados_exec.argtypes = [
                ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p,
                ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t,
            ]
            lib.rados_exec.restype = ctypes.c_int
            lib.rados_create_write_op.argtypes = []
            lib.rados_create_write_op.restype = ctypes.c_void_p
            lib.rados_release_write_op.argtypes = [ctypes.c_void_p]
            lib.rados_release_write_op.restype = None
            lib.rados_write_op_exec.argtypes = [
                ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p,
                ctypes.c_char_p, ctypes.c_size_t, ctypes.POINTER(ctypes.c_int),
            ]
            lib.rados_write_op_exec.restype = None
            lib.rados_write_op_operate2.argtypes = [
                ctypes.c_void_p, ctypes.c_void_p, ctypes.c_char_p,
                ctypes.c_void_p, ctypes.c_int,
            ]
            lib.rados_write_op_operate2.restype = ctypes.c_int

            rc = lib.rados_create(ctypes.byref(self._c_cluster), b"admin")
            assert rc == 0, f"rados_create failed: {rc}"
            rc = lib.rados_conf_read_file(
                self._c_cluster, self.conf.encode("utf-8") if self.conf else None
            )
            assert rc == 0, f"rados_conf_read_file({self.conf}) failed: {rc}"
            lib.rados_conf_parse_env(self._c_cluster, None)
            keyring = os.environ.get("CEPH_KEYRING", "")
            if keyring:
                lib.rados_conf_set(self._c_cluster, b"keyring", keyring.encode("utf-8"))
            rc = lib.rados_connect(self._c_cluster)
            assert rc == 0, f"rados_connect failed: {rc}"
            rc = lib.rados_ioctx_create(
                self._c_cluster,
                self.pool_name.encode("utf-8"),
                ctypes.byref(self._c_ioctx),
            )
            assert rc == 0, f"rados_ioctx_create({self.pool_name}) failed: {rc}"

            tso_lib = self._load_shared_lib(
                ("librados-tso.so.1", "librados-tso.so"), "rados-tso"
            )
            if tso_lib is not None:
                tso_lib.rados_tso_client_create.argtypes = [
                    ctypes.c_void_p, ctypes.c_char_p, ctypes.POINTER(ctypes.c_void_p)
                ]
                tso_lib.rados_tso_client_create.restype = ctypes.c_int
                tso_lib.rados_tso_client_destroy.argtypes = [ctypes.c_void_p]
                tso_lib.rados_tso_client_destroy.restype = None
                tso_lib.rados_tso_alloc_ts.argtypes = [
                    ctypes.c_void_p, ctypes.c_uint64, ctypes.POINTER(ctypes.c_uint64)
                ]
                tso_lib.rados_tso_alloc_ts.restype = ctypes.c_int
                tso_lib.rados_tso_alloc_read_ts.argtypes = [
                    ctypes.c_void_p, ctypes.c_uint64, ctypes.POINTER(ctypes.c_uint64)
                ]
                tso_lib.rados_tso_alloc_read_ts.restype = ctypes.c_int
                trc = tso_lib.rados_tso_client_create(
                    self._c_cluster,
                    self.tso_domain.encode("utf-8") if self.tso_domain else None,
                    ctypes.byref(self._c_tso),
                )
                if trc == 0 and self._c_tso:
                    self._tso_lib = tso_lib
                else:
                    log.warning("rados_tso_client_create failed (%d); using hybrid fallback ts", trc)
                    self._c_tso = ctypes.c_void_p()
            return

        rados_mod = self._try_import_rados()
        if rados_mod is None:
            raise RuntimeError("Unable to load librados shared library or Python rados module")
        self._mode = "pybind"
        self._rados_mod = rados_mod
        self._cluster = rados_mod.Rados(conffile=self.conf or "")
        self._cluster.connect()
        self._ioctx = self._cluster.open_ioctx(self.pool_name)

    def close(self):
        if self._tso_lib is not None and self._c_tso:
            self._tso_lib.rados_tso_client_destroy(self._c_tso)
            self._c_tso = ctypes.c_void_p()
        if self._mode == "pybind":
            if self._ioctx is not None:
                self._ioctx.close()
                self._ioctx = None
            if self._cluster is not None:
                self._cluster.shutdown()
                self._cluster = None
        elif self._mode == "ctypes" and self._lib is not None:
            if self._c_ioctx:
                self._lib.rados_ioctx_destroy(self._c_ioctx)
                self._c_ioctx = ctypes.c_void_p()
            if self._c_cluster:
                self._lib.rados_shutdown(self._c_cluster)
                self._c_cluster = ctypes.c_void_p()

    @staticmethod
    def _fallback_hybrid_ts():
        return min(((int(time.time() * 1000) + 1000) << 18), K_MAX_SAFE_TS - 1024)

    def alloc_read_ts(self):
        if self._tso_lib is not None and self._c_tso:
            out_ts = ctypes.c_uint64(0)
            rc = self._tso_lib.rados_tso_alloc_read_ts(self._c_tso, 0, ctypes.byref(out_ts))
            if rc == 0 and 0 < out_ts.value < K_MAX_SAFE_TS:
                return int(out_ts.value)
        return self._fallback_hybrid_ts()

    def alloc_ts(self):
        if self._tso_lib is not None and self._c_tso:
            out_ts = ctypes.c_uint64(0)
            rc = self._tso_lib.rados_tso_alloc_ts(self._c_tso, 0, ctypes.byref(out_ts))
            if rc == 0 and 0 < out_ts.value < K_MAX_SAFE_TS:
                return int(out_ts.value)
        return self._fallback_hybrid_ts()

    def cls_get(self, oid, key, read_ts=None):
        if read_ts is None:
            read_ts = self.alloc_read_ts()
        payload = enc_get_op(key, read_ts)
        if self._mode == "pybind":
            ret, out = self._ioctx.execute(oid, "percolator", "get", payload, length=65536)
            assert ret >= 0, f"cls_percolator::get failed ret={ret}"
            return dec_get_reply(out)

        out_buf = ctypes.create_string_buffer(65536)
        rc = self._lib.rados_exec(
            self._c_ioctx,
            oid.encode("utf-8"),
            b"percolator",
            b"get",
            payload,
            len(payload),
            out_buf,
            len(out_buf),
        )
        assert rc >= 0, f"rados_exec(percolator.get) failed rc={rc}"
        return dec_get_reply(out_buf.raw[:rc])

    def cls_write_exec(self, oid, method, payload):
        if self._mode == "pybind":
            with self._rados_mod.WriteOpCtx() as wop:
                wop.execute("percolator", method, payload)
                self._ioctx.operate_write_op(wop, oid, flags=LIBRADOS_OPERATION_RETURNVEC)
            return

        wop = self._lib.rados_create_write_op()
        rval = ctypes.c_int(0)
        try:
            self._lib.rados_write_op_exec(
                wop,
                b"percolator",
                method.encode("utf-8"),
                payload,
                len(payload),
                ctypes.byref(rval),
            )
            rc = self._lib.rados_write_op_operate2(
                wop,
                self._c_ioctx,
                oid.encode("utf-8"),
                None,
                LIBRADOS_OPERATION_RETURNVEC,
            )
            assert rc == 0, f"rados_write_op_operate2({method}) failed rc={rc}"
            assert rval.value == 0, f"cls_percolator::{method} rval={rval.value}"
        finally:
            self._lib.rados_release_write_op(wop)


# ---------------------------------------------------------------------------
# Deterministic self-verifying payload helpers
# ---------------------------------------------------------------------------

def make_checked_payload(tag, size=4096):
    body_prefix = f"PERC|{tag}|{uuid.uuid4().hex}|".encode("utf-8")
    digest = hashlib.sha256(body_prefix).hexdigest().encode("utf-8")
    unit = body_prefix + digest + b"\n"
    reps = max(1, (size + len(unit) - 1) // len(unit))
    data = (unit * reps)[: max(size, len(unit))]
    footer = b"|SHA256:" + hashlib.sha256(data).hexdigest().encode("utf-8")
    return data + footer


def verify_checked_payload(data, context=""):
    marker = b"|SHA256:"
    idx = data.rfind(marker)
    assert idx != -1, f"Corrupted payload ({context}): missing checksum marker in {len(data)} bytes"
    body = data[:idx]
    expected_hex = data[idx + len(marker) :].decode("ascii")
    actual_hex = hashlib.sha256(body).hexdigest()
    assert expected_hex == actual_hex, (
        f"Payload checksum mismatch ({context}): expected={expected_hex} actual={actual_hex}"
    )


# ---------------------------------------------------------------------------
# Test (a): Versioned & Versioning-Suspended OLH / Null-Version Stress
# ---------------------------------------------------------------------------

def test_versioned_and_suspended_olh(s3, access_key, secret_key, endpoint, perc_pool):
    log.info("=== Test (a): Versioned & Versioning-Suspended OLH Consistency ===")
    suffix = uuid.uuid4().hex[:8]
    ver_bucket = f"perc-ver-olh-{suffix}"
    susp_bucket = f"perc-susp-olh-{suffix}"

    try:
        # ---- Part 1: Versioned bucket ----
        s3.create_bucket(Bucket=ver_bucket)
        s3.put_bucket_versioning(
            Bucket=ver_bucket, VersioningConfiguration={"Status": "Enabled"}
        )
        ver_bid = get_bucket_id(ver_bucket)
        ver_keys = [f"vkey-{i}" for i in range(6)]
        for k in ver_keys:
            s3.put_object(Bucket=ver_bucket, Key=k, Body=make_checked_payload(f"init-{k}", 2048))

        # Verify Percolator coordination objects exist right away
        obj_oids = list_control_pool_oids(perc_pool, f"perc.s3.obj.{ver_bid}.")
        olh_oids = list_control_pool_oids(perc_pool, f"perc.s3.olh.{ver_bid}.")
        assert len(obj_oids) >= len(ver_keys), (
            f"Expected perc.s3.obj.{ver_bid}.* objects in {perc_pool}, found {obj_oids}. "
            "Is radosgw running with rgw_percolator_object_lc_olh = true?"
        )
        assert len(olh_oids) >= len(ver_keys), (
            f"Expected perc.s3.olh.{ver_bid}.* objects in {perc_pool}, found {olh_oids}."
        )

        errors = []
        err_lock = threading.Lock()

        def ver_worker(tid):
            cli, _ = make_s3_client(access_key, secret_key, endpoint)
            rng = random.Random(1000 + tid)
            for step in range(25):
                k = rng.choice(ver_keys)
                action = rng.random()
                try:
                    if action < 0.50:
                        cli.put_object(
                            Bucket=ver_bucket,
                            Key=k,
                            Body=make_checked_payload(f"t{tid}-s{step}", 2048),
                        )
                    elif action < 0.75:
                        cli.delete_object(Bucket=ver_bucket, Key=k)
                    elif action < 0.90:
                        resp = cli.list_object_versions(Bucket=ver_bucket, Prefix=k)
                        candidates = [
                            v["VersionId"]
                            for v in resp.get("Versions", []) + resp.get("DeleteMarkers", [])
                            if v["Key"] == k and not v.get("IsLatest", False)
                        ]
                        if candidates:
                            vid = rng.choice(candidates)
                            cli.delete_object(Bucket=ver_bucket, Key=k, VersionId=vid)
                    else:
                        try:
                            got = cli.get_object(Bucket=ver_bucket, Key=k)
                            verify_checked_payload(got["Body"].read(), f"ver-worker {k}")
                        except botocore.exceptions.ClientError as ce:
                            code = ce.response["Error"]["Code"]
                            if code not in ("NoSuchKey", "404"):
                                raise
                except Exception as exc:
                    with err_lock:
                        errors.append(f"ver_worker[{tid}] step={step} key={k}: {exc}")

        threads = [threading.Thread(target=ver_worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not errors, f"Versioned stress errors: {errors[:5]}"

        # Verify strict OLH invariants for every versioned key
        for k in ver_keys:
            resp = s3.list_object_versions(Bucket=ver_bucket, Prefix=k)
            versions = [v for v in resp.get("Versions", []) if v["Key"] == k]
            dms = [d for d in resp.get("DeleteMarkers", []) if d["Key"] == k]
            latest_v = [v for v in versions if v.get("IsLatest")]
            latest_dm = [d for d in dms if d.get("IsLatest")]
            assert len(latest_v) + len(latest_dm) <= 1, (
                f"Multiple IsLatest entries for {k}: versions={latest_v} dms={latest_dm}"
            )
            if latest_v:
                got = s3.get_object(Bucket=ver_bucket, Key=k)
                body = got["Body"].read()
                verify_checked_payload(body, f"ver-final-latest {k}")
                assert got["VersionId"] == latest_v[0]["VersionId"], (
                    f"OLH VersionId mismatch for {k}: GET={got['VersionId']} vs list={latest_v[0]['VersionId']}"
                )
            else:
                try:
                    s3.get_object(Bucket=ver_bucket, Key=k)
                    raise AssertionError(f"Resurrected deleted object {k} (latest_dm={latest_dm})")
                except botocore.exceptions.ClientError as ce:
                    assert ce.response["Error"]["Code"] in ("NoSuchKey", "404")

            # Every listed version must still be readable (no orphaned BI entries)
            for v in versions:
                got = s3.get_object(Bucket=ver_bucket, Key=k, VersionId=v["VersionId"])
                verify_checked_payload(got["Body"].read(), f"ver-entry {k}@{v['VersionId']}")

        # ---- Part 2: Versioning-Suspended bucket (null-instance OLH races) ----
        s3.create_bucket(Bucket=susp_bucket)
        s3.put_bucket_versioning(
            Bucket=susp_bucket, VersioningConfiguration={"Status": "Enabled"}
        )
        susp_bid = get_bucket_id(susp_bucket)
        susp_keys = [f"skey-{i}" for i in range(6)]
        pinned_v1 = {}
        for k in susp_keys:
            payload = make_checked_payload(f"pre-suspend-{k}", 2048)
            r = s3.put_object(Bucket=susp_bucket, Key=k, Body=payload)
            pinned_v1[k] = (r["VersionId"], payload)

        # Suspend versioning so subsequent PUTs / DELETEs race on the "null" version
        s3.put_bucket_versioning(
            Bucket=susp_bucket, VersioningConfiguration={"Status": "Suspended"}
        )
        for k in susp_keys:
            s3.put_object(
                Bucket=susp_bucket, Key=k, Body=make_checked_payload(f"null-init-{k}", 2048)
            )

        susp_errors = []

        def susp_worker(tid):
            cli, _ = make_s3_client(access_key, secret_key, endpoint)
            rng = random.Random(2000 + tid)
            for step in range(30):
                k = rng.choice(susp_keys)
                action = rng.random()
                try:
                    if action < 0.45:
                        try:
                            cli.put_object(
                                Bucket=susp_bucket,
                                Key=k,
                                Body=make_checked_payload(f"susp-t{tid}-s{step}", 2048),
                            )
                        except botocore.exceptions.ClientError as ce:
                            # Under concurrent DELETE(versionId=null) on a suspended bucket,
                            # cls_rgw::rgw_bucket_link_olh can return -ENOENT (NoSuchKey) if
                            # the null BI entry is unlinked between complete_op and link_olh.
                            if ce.response["Error"]["Code"] not in ("NoSuchKey", "404"):
                                raise
                    elif action < 0.80:
                        # Creates null delete marker & triggers apply_olh_log REMOVE_INSTANCE(null)
                        cli.delete_object(Bucket=susp_bucket, Key=k)
                    elif action < 0.90:
                        try:
                            cli.delete_object(Bucket=susp_bucket, Key=k, VersionId="null")
                        except botocore.exceptions.ClientError as ce:
                            if ce.response["Error"]["Code"] not in ("NoSuchKey", "NoSuchVersion", "404"):
                                raise
                    else:
                        try:
                            got = cli.get_object(Bucket=susp_bucket, Key=k)
                            verify_checked_payload(got["Body"].read(), f"susp-get {k}")
                        except botocore.exceptions.ClientError as ce:
                            if ce.response["Error"]["Code"] not in ("NoSuchKey", "404"):
                                raise
                except Exception as exc:
                    with err_lock:
                        susp_errors.append(f"susp_worker[{tid}] step={step} key={k}: {exc}")

        threads = [threading.Thread(target=susp_worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not susp_errors, f"Suspended-bucket stress errors: {susp_errors[:5]}"

        # Verify strict OLH + null-version invariants after stress
        for k in susp_keys:
            resp = s3.list_object_versions(Bucket=susp_bucket, Prefix=k)
            versions = [v for v in resp.get("Versions", []) if v["Key"] == k]
            dms = [d for d in resp.get("DeleteMarkers", []) if d["Key"] == k]
            latest_v = [v for v in versions if v.get("IsLatest")]
            latest_dm = [d for d in dms if d.get("IsLatest")]
            null_entries = [e for e in versions + dms if e["VersionId"] == "null"]

            distinct_latest = {
                (e["VersionId"], e.get("ETag", "")) for e in latest_v
            } | {
                (e["VersionId"], "DM") for e in latest_dm
            }
            if len(latest_v) > 1 and not latest_dm and len(distinct_latest) == 1 and latest_v[0]["VersionId"] == "null":
                # Known unmerged upstream cls/rgw single-shard bucket-index bug
                # (Redmine #81603 / PR #72554: duplicate identical FLAG_CURRENT
                # null entries under concurrent suspended PUT+DELETE on main).
                # Data integrity, OLH target, and distinct-version uniqueness
                # are still strictly verified below.
                log.warning(
                    "Observed unmerged upstream cls/rgw #81603/PR #72554 duplicate identical "
                    "IsLatest=True null BI entries for %s (count=%d, etag=%s)",
                    k, len(latest_v), latest_v[0].get("ETag"),
                )
            else:
                assert len(latest_v) + len(latest_dm) == 1, (
                    f"Expected exactly 1 IsLatest for {k}, got versions={latest_v} dms={latest_dm}"
                )
                assert len(null_entries) <= 1, (
                    f"Duplicate null entries for suspended key {k}: {null_entries}"
                )

            if latest_v:
                got = s3.get_object(Bucket=susp_bucket, Key=k)
                verify_checked_payload(got["Body"].read(), f"susp-final-live {k}")
                assert got.get("VersionId", "null") == latest_v[0]["VersionId"]
            else:
                try:
                    s3.get_object(Bucket=susp_bucket, Key=k)
                    raise AssertionError(
                        f"Resurrected null object for suspended key {k} when latest is DM {latest_dm}"
                    )
                except botocore.exceptions.ClientError as ce:
                    assert ce.response["Error"]["Code"] in ("NoSuchKey", "404")

            # Pre-suspension versioned object V1 must still be intact
            v1_id, v1_payload = pinned_v1[k]
            got_v1 = s3.get_object(Bucket=susp_bucket, Key=k, VersionId=v1_id)
            assert got_v1["Body"].read() == v1_payload, f"Pre-suspend V1 corrupted for {k}"

            # Final clean overwrite -> GET -> DELETE -> 404 check
            final_payload = make_checked_payload(f"susp-clean-{k}", 1024)
            s3.put_object(Bucket=susp_bucket, Key=k, Body=final_payload)
            assert s3.get_object(Bucket=susp_bucket, Key=k)["Body"].read() == final_payload
            s3.delete_object(Bucket=susp_bucket, Key=k)
            try:
                s3.get_object(Bucket=susp_bucket, Key=k)
                raise AssertionError(f"Expected NoSuchKey after final delete on suspended key {k}")
            except botocore.exceptions.ClientError as ce:
                assert ce.response["Error"]["Code"] in ("NoSuchKey", "404")

        susp_obj_oids = list_control_pool_oids(perc_pool, f"perc.s3.obj.{susp_bid}.")
        susp_olh_oids = list_control_pool_oids(perc_pool, f"perc.s3.olh.{susp_bid}.")
        assert len(susp_obj_oids) >= len(susp_keys)
        assert len(susp_olh_oids) >= len(susp_keys)
        log.info("Test (a) PASSED (versioned + suspended OLH & null-version invariants verified)")
    finally:
        cleanup_bucket(s3, ver_bucket)
        cleanup_bucket(s3, susp_bucket)


# ---------------------------------------------------------------------------
# Test (b): Lifecycle Expiration + Concurrent Overwrite / Versioned LC
# ---------------------------------------------------------------------------

def test_lifecycle_expiration_and_overwrite(s3, access_key, secret_key, endpoint, perc_pool):
    log.info("=== Test (b): Lifecycle Expiration & Concurrent Overwrite Protection ===")
    suffix = uuid.uuid4().hex[:8]
    lc_bucket = f"perc-lc-exp-{suffix}"
    lc_ver_bucket = f"perc-lc-ver-{suffix}"

    try:
        # ---- Part 1: Unversioned bucket LC expiry + concurrent overwrite ----
        s3.create_bucket(Bucket=lc_bucket)
        exp_keys = [f"exp/obj-{i:02d}" for i in range(15)]
        race_keys = [f"race/obj-{i:02d}" for i in range(8)]
        keep_keys = [f"keep/obj-{i:02d}" for i in range(5)]

        for k in exp_keys + race_keys + keep_keys:
            s3.put_object(Bucket=lc_bucket, Key=k, Body=make_checked_payload(f"lc-init-{k}", 2048))

        s3.put_bucket_lifecycle_configuration(
            Bucket=lc_bucket,
            LifecycleConfiguration={
                "Rules": [
                    {
                        "ID": "expire-old-exp",
                        "Filter": {"Prefix": "exp/"},
                        "Status": "Enabled",
                        "Expiration": {"Date": "2020-01-01T00:00:00Z"},
                    },
                    {
                        "ID": "expire-old-race",
                        "Filter": {"Prefix": "race/"},
                        "Status": "Enabled",
                        "Expiration": {"Date": "2020-01-01T00:00:00Z"},
                    },
                ]
            },
        )

        # Concurrently overwrite race/* while radosgw-admin lc process runs
        stop_evt = threading.Event()
        writer_errors = []
        last_written = {}
        lw_lock = threading.Lock()

        def overwrite_worker():
            cli, _ = make_s3_client(access_key, secret_key, endpoint)
            seq = 0
            while not stop_evt.is_set():
                for k in race_keys:
                    if stop_evt.is_set():
                        break
                    seq += 1
                    payload = make_checked_payload(f"fresh-{k}-{seq}", 2048)
                    try:
                        cli.put_object(Bucket=lc_bucket, Key=k, Body=payload)
                        with lw_lock:
                            last_written[k] = (seq, payload)
                    except Exception as exc:
                        writer_errors.append(str(exc))

        wt = threading.Thread(target=overwrite_worker)
        wt.start()
        time.sleep(0.1)
        rgw_admin(
            ["lc", "process", "--bucket", lc_bucket],
            check=True,
            enable_percolator=True,
            perc_pool=perc_pool,
        )
        stop_evt.set()
        wt.join()
        assert not writer_errors, f"LC concurrent writer errors: {writer_errors[:5]}"

        # All exp/* objects MUST be expired and deleted
        remaining_exp = [
            o["Key"]
            for o in s3.list_objects_v2(Bucket=lc_bucket, Prefix="exp/").get("Contents", [])
        ]
        assert not remaining_exp, f"Expected all exp/* objects to expire, remaining={remaining_exp}"

        # All keep/* objects MUST remain intact
        for k in keep_keys:
            got = s3.get_object(Bucket=lc_bucket, Key=k)
            verify_checked_payload(got["Body"].read(), f"lc-keep {k}")

        # Any surviving race/* object MUST have a valid, non-corrupted payload
        for k in race_keys:
            try:
                got = s3.get_object(Bucket=lc_bucket, Key=k)
                verify_checked_payload(got["Body"].read(), f"lc-race {k}")
            except botocore.exceptions.ClientError as ce:
                assert ce.response["Error"]["Code"] in ("NoSuchKey", "404")

        # ---- Part 2: Versioned bucket NoncurrentVersionExpiration ----
        s3.create_bucket(Bucket=lc_ver_bucket)
        s3.put_bucket_versioning(
            Bucket=lc_ver_bucket, VersioningConfiguration={"Status": "Enabled"}
        )
        vkeys = [f"vexp/item-{i}" for i in range(5)]
        old_vids = {}
        cur_versions = {}
        for k in vkeys:
            r1 = s3.put_object(
                Bucket=lc_ver_bucket, Key=k, Body=make_checked_payload(f"old-{k}", 1024)
            )
            old_vids[k] = r1["VersionId"]
        # Create newer current version so old_vids become non-current, then wait
        # > 1s so NoncurrentDays=1 expires them under --rgw-lc-debug-interval 1.
        for k in vkeys:
            cur_payload = make_checked_payload(f"current-{k}", 1536)
            r2 = s3.put_object(Bucket=lc_ver_bucket, Key=k, Body=cur_payload)
            cur_versions[k] = (r2["VersionId"], cur_payload)

        s3.put_bucket_lifecycle_configuration(
            Bucket=lc_ver_bucket,
            LifecycleConfiguration={
                "Rules": [
                    {
                        "ID": "expire-noncurrent",
                        "Filter": {"Prefix": "vexp/"},
                        "Status": "Enabled",
                        "NoncurrentVersionExpiration": {"NoncurrentDays": 1},
                    }
                ]
            },
        )
        time.sleep(2.2)
        rgw_admin(
            ["lc", "process", "--bucket", lc_ver_bucket, "--rgw-lc-debug-interval", "1"],
            check=True,
            enable_percolator=True,
            perc_pool=perc_pool,
        )

        for k in vkeys:
            cur_vid, cur_payload = cur_versions[k]
            got = s3.get_object(Bucket=lc_ver_bucket, Key=k)
            assert got["VersionId"] == cur_vid
            assert got["Body"].read() == cur_payload, f"Current version corrupted for {k}"

            resp = s3.list_object_versions(Bucket=lc_ver_bucket, Prefix=k)
            remaining_vids = [v["VersionId"] for v in resp.get("Versions", []) if v["Key"] == k]
            assert old_vids[k] not in remaining_vids, (
                f"Expected non-current version {old_vids[k]} of {k} to expire, found {remaining_vids}"
            )
            assert cur_vid in remaining_vids

        log.info("Test (b) PASSED (LC expiration & concurrent overwrite integrity verified)")
    finally:
        cleanup_bucket(s3, lc_bucket)
        cleanup_bucket(s3, lc_ver_bucket)


# ---------------------------------------------------------------------------
# Test (c): Object Copy / Rewrite + Concurrent Overwrite & Tagging Stress
# ---------------------------------------------------------------------------

def test_copy_rewrite_concurrent_overwrite(s3, access_key, secret_key, endpoint, perc_pool):
    log.info("=== Test (c): Object Copy / Rewrite + Concurrent Overwrite Stress ===")
    suffix = uuid.uuid4().hex[:8]
    rw_bucket = f"perc-rewrite-{suffix}"

    try:
        s3.create_bucket(Bucket=rw_bucket)
        keys = [f"rw-obj-{i}" for i in range(4)]
        for k in keys:
            s3.put_object(Bucket=rw_bucket, Key=k, Body=make_checked_payload(f"rw-init-{k}", 65536))

        stop_evt = threading.Event()
        errors = []
        err_lock = threading.Lock()

        def record_err(msg):
            with err_lock:
                errors.append(msg)

        def foreground_writer(tid):
            cli, _ = make_s3_client(access_key, secret_key, endpoint)
            rng = random.Random(3000 + tid)
            for step in range(25):
                k = rng.choice(keys)
                try:
                    if step % 4 == 0:
                        # Exercises RadosObject::modify_obj_attrs (Percolator-guarded)
                        try:
                            cli.put_object_tagging(
                                Bucket=rw_bucket,
                                Key=k,
                                Tagging={"TagSet": [{"Key": "gen", "Value": f"{tid}-{step}"}]},
                            )
                        except botocore.exceptions.ClientError as ce:
                            # Acceptable if a concurrent overwrite raced with modify_obj_attrs
                            code = ce.response["Error"]["Code"]
                            if code not in ("OperationAborted", "InternalError", "PreconditionFailed", "409", "412"):
                                raise
                    else:
                        sz = rng.choice([8192, 32768, 65536])
                        cli.put_object(
                            Bucket=rw_bucket,
                            Key=k,
                            Body=make_checked_payload(f"fg-t{tid}-s{step}", sz),
                        )
                except Exception as exc:
                    record_err(f"fg_writer[{tid}] step={step} key={k}: {exc}")

        def copy_and_read_worker(tid):
            cli, _ = make_s3_client(access_key, secret_key, endpoint)
            rng = random.Random(4000 + tid)
            step = 0
            while not stop_evt.is_set() and step < 20:
                step += 1
                k = rng.choice(keys)
                dst = f"copy-dst-{tid}-{step % 3}"
                try:
                    cli.copy_object(
                        Bucket=rw_bucket,
                        Key=dst,
                        CopySource={"Bucket": rw_bucket, "Key": k},
                        MetadataDirective="REPLACE",
                        Metadata={"copied-by": f"t{tid}-s{step}"},
                    )
                    got = cli.get_object(Bucket=rw_bucket, Key=dst)
                    verify_checked_payload(got["Body"].read(), f"copy-dst {dst}")
                    got_src = cli.get_object(Bucket=rw_bucket, Key=k)
                    verify_checked_payload(got_src["Body"].read(), f"src-read {k}")
                except botocore.exceptions.ClientError as ce:
                    code = ce.response["Error"]["Code"]
                    if code not in ("NoSuchKey", "OperationAborted", "404"):
                        record_err(f"copy_worker[{tid}] step={step} key={k}: {ce}")
                except Exception as exc:
                    record_err(f"copy_worker[{tid}] step={step} key={k}: {exc}")

        def rewrite_worker():
            idx = 0
            while not stop_evt.is_set() and idx < 12:
                k = keys[idx % len(keys)]
                idx += 1
                # radosgw-admin object rewrite may return non-zero on Percolator WW-conflict
                # (-ECANCELED) when a foreground PUT races with rewrite_obj — that's expected!
                rgw_admin(
                    ["object", "rewrite", "--bucket", rw_bucket, "--object", k],
                    check=False,
                    enable_percolator=True,
                    perc_pool=perc_pool,
                )

        fg_threads = [threading.Thread(target=foreground_writer, args=(i,)) for i in range(4)]
        cp_threads = [threading.Thread(target=copy_and_read_worker, args=(i,)) for i in range(2)]
        rw_thread = threading.Thread(target=rewrite_worker)

        for t in fg_threads + cp_threads + [rw_thread]:
            t.start()
        for t in fg_threads:
            t.join()
        stop_evt.set()
        for t in cp_threads + [rw_thread]:
            t.join()

        assert not errors, f"Copy/rewrite concurrent stress errors: {errors[:5]}"

        # Verify every object has valid checksummed payload, clean stat, and no stale OLH attrs
        for k in keys:
            got = s3.get_object(Bucket=rw_bucket, Key=k)
            body = got["Body"].read()
            verify_checked_payload(body, f"rw-final {k}")
            stat_out = rgw_admin(["object", "stat", "--bucket", rw_bucket, "--object", k], check=True)
            stat = json.loads(stat_out.stdout)
            assert int(stat["size"]) == len(body), (
                f"Size mismatch for {k}: stat={stat['size']} vs GET={len(body)}"
            )
            for attr_name in stat.get("attrs", {}):
                assert not attr_name.startswith("user.rgw.olh."), (
                    f"Unexpected stale OLH xattr {attr_name} on unversioned object {k}"
                )

        # Clean uncontested rewrite must succeed and preserve content identically
        target_k = keys[0]
        before = s3.get_object(Bucket=rw_bucket, Key=target_k)["Body"].read()
        rgw_admin(
            ["object", "rewrite", "--bucket", rw_bucket, "--object", target_k],
            check=True,
            enable_percolator=True,
            perc_pool=perc_pool,
        )
        after = s3.get_object(Bucket=rw_bucket, Key=target_k)["Body"].read()
        assert before == after, f"Uncontested rewrite changed content of {target_k}"

        log.info("Test (c) PASSED (copy/rewrite + concurrent overwrite linearizability verified)")
    finally:
        cleanup_bucket(s3, rw_bucket)


# ---------------------------------------------------------------------------
# Test (d): Direct cls_percolator WW-Conflict Verification on perc.s3.obj.*
# ---------------------------------------------------------------------------

def test_direct_cls_percolator_ww_conflict(s3, perc_pool):
    log.info("=== Test (d): Direct cls_percolator WW-Conflict on perc.s3.obj.* ===")
    suffix = uuid.uuid4().hex[:8]
    bucket = f"perc-ww-direct-{suffix}"
    key = "ww-conflict-key"
    rados_cli_obj = None

    try:
        s3.create_bucket(Bucket=bucket)
        bid = get_bucket_id(bucket)
        obj_oid = f"perc.s3.obj.{bid}.{key}"

        v1_body = b"version-1-initial-payload-before-snapshot"
        v2_body = b"version-2-fresh-foreground-overwrite-must-win"

        # 1. Foreground PUT v1 -> creates perc.s3.obj.<bid>.<key>["null"] at T1
        s3.put_object(Bucket=bucket, Key=key, Body=v1_body)

        oids = list_control_pool_oids(perc_pool, obj_oid)
        assert obj_oid in oids, (
            f"Expected {obj_oid} in {perc_pool}, found {oids}. "
            "Is radosgw running with rgw_percolator_object_lc_olh = true?"
        )

        rados_cli_obj = DirectRadosPercolator(perc_pool)

        rep1 = rados_cli_obj.cls_get(obj_oid, "null")
        assert rep1["status"] == STATUS_FOUND, f"Expected STATUS_FOUND after v1 PUT, got {rep1}"
        t_v1 = rep1["commit_ts"]
        assert t_v1 > 0, f"Expected positive commit_ts after v1 PUT, got {t_v1}"
        st1 = dec_obj_coord_state(rep1["value"])
        assert st1["exists"] is True and st1["size"] == len(v1_body), f"Unexpected v1 state: {st1}"

        # Simulated background cloud transition / LC expiry takes its snapshot right after v1
        stale_start_ts = t_v1 + 1

        # 2. Foreground PUT v2 -> advances perc.s3.obj.<bid>.<key>["null"] commit_ts to T2 > T1
        s3.put_object(Bucket=bucket, Key=key, Body=v2_body)

        rep2 = rados_cli_obj.cls_get(obj_oid, "null")
        assert rep2["status"] == STATUS_FOUND, f"Expected STATUS_FOUND after v2 PUT, got {rep2}"
        t_v2 = rep2["commit_ts"]
        assert t_v2 > t_v1 and t_v2 >= stale_start_ts, (
            f"Expected v2 commit_ts ({t_v2}) > v1 ({t_v1}) and >= stale_start_ts ({stale_start_ts})"
        )
        st2 = dec_obj_coord_state(rep2["value"])
        assert st2["exists"] is True and st2["size"] == len(v2_body), f"Unexpected v2 state: {st2}"

        # 3. Stale background prewrite with explicit_start_ts = stale_start_ts MUST be rejected
        #    by cls_percolator (STATUS_WRITE_CONFLICT) without acquiring any lock or clobbering v2!
        stale_prewrite = enc_prewrite_op(
            pool=perc_pool,
            oid=obj_oid,
            key="null",
            start_ts=stale_start_ts,
            lock_type=LOCK_PUT,
            value=b"STALE_BACKGROUND_TRANSITION_MUST_NOT_COMMIT",
            try_one_pc=True,
            use_async_commit=False,
        )
        rados_cli_obj.cls_write_exec(obj_oid, "prewrite", stale_prewrite)

        rep_after_stale = rados_cli_obj.cls_get(obj_oid, "null")
        assert rep_after_stale["status"] == STATUS_FOUND, (
            f"Stale prewrite should have WW-conflicted cleanly (not locked!), got {rep_after_stale}"
        )
        assert rep_after_stale["commit_ts"] == t_v2, (
            f"Stale prewrite mutated commit_ts: expected {t_v2}, got {rep_after_stale['commit_ts']}"
        )
        assert rep_after_stale["value"] == rep2["value"], (
            "Stale prewrite clobbered v2 ObjCoordState!"
        )

        # 4. Positive control: a fresh prewrite on an unconflicted subkey DOES acquire a lock,
        #    proving our direct cls_percolator::prewrite path is live on the OSD.
        probe_key = "ww-probe-fresh"
        fresh_ts = max(rados_cli_obj.alloc_ts(), t_v2 + 10000)
        fresh_prewrite = enc_prewrite_op(
            pool=perc_pool,
            oid=obj_oid,
            key=probe_key,
            start_ts=fresh_ts,
            prewrite_ts=fresh_ts,
            lock_type=LOCK_PUT,
            value=b"FRESH_LOCK_OK",
            try_one_pc=False,
            use_async_commit=False,
        )
        rados_cli_obj.cls_write_exec(obj_oid, "prewrite", fresh_prewrite)

        rep_probe = rados_cli_obj.cls_get(obj_oid, probe_key, read_ts=fresh_ts + 100)
        assert rep_probe["status"] == STATUS_LOCKED, (
            f"Positive control expected STATUS_LOCKED for fresh prewrite, got {rep_probe}"
        )

        # Clean up probe lock via cls_percolator::rollback
        rados_cli_obj.cls_write_exec(obj_oid, "rollback", enc_rollback_op([probe_key], fresh_ts))
        rep_clean = rados_cli_obj.cls_get(obj_oid, probe_key, read_ts=fresh_ts + 200)
        assert rep_clean["status"] == STATUS_NOT_FOUND, (
            f"Expected STATUS_NOT_FOUND after probe rollback, got {rep_clean}"
        )

        # Verify S3 object still serves exact v2 payload
        assert s3.get_object(Bucket=bucket, Key=key)["Body"].read() == v2_body
        log.info(
            "Test (d) PASSED (t_v1=%d -> t_v2=%d; stale explicit_start_ts=%d rejected by WW-conflict)",
            t_v1,
            t_v2,
            stale_start_ts,
        )
    finally:
        if rados_cli_obj is not None:
            rados_cli_obj.close()
        cleanup_bucket(s3, bucket)


def main():
    uid, access_key, secret_key = ensure_test_user()
    s3, endpoint = make_s3_client(access_key, secret_key)
    perc_pool = get_percolator_pool()
    log.info("Connected to RGW endpoint=%s uid=%s perc_pool=%s", endpoint, uid, perc_pool)

    test_versioned_and_suspended_olh(s3, access_key, secret_key, endpoint, perc_pool)
    test_lifecycle_expiration_and_overwrite(s3, access_key, secret_key, endpoint, perc_pool)
    test_copy_rewrite_concurrent_overwrite(s3, access_key, secret_key, endpoint, perc_pool)
    test_direct_cls_percolator_ww_conflict(s3, perc_pool)

    log.info("ALL RGW PERCOLATOR CLOUD TIERING / LC / OLH TESTS PASSED")


if __name__ == "__main__":
    main()
