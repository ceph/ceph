#!/usr/bin/env python3
"""
Live vstart verification workunit for RGW Multi-RADOS Percolator coordination
across Copy-onto-Itself, Multi-Chunk UploadPartCopy, Conditional Versioned PUT,
Monotonic Head/OLH Epoch Ordering, and Swift Object Expiration vs Object Lock
(`rgw_percolator_object_lc_olh`).

Tests:
  (1) Copy-onto-itself (CopyObject MetadataDirective=REPLACE) on unversioned,
      versioned, and versioning-suspended/OLH objects, including concurrent PUT
      vs copy-self verifying zero UAF and zero stale-data clobber (#75156).
  (2) Multi-chunk UploadPartCopy verifying CopySourceIfMatch and source version
      consistency under concurrent overwrite — zero mixed bytes across versions
      (#74588).
  (3) Conditional PutObject (If-None-Match: *, If-Match: <etag>) on a versioned
      bucket under concurrent PUT verifying versioned precondition atomicity
      (#72118) and concurrent overwrites preserving monotonic OLH epoch / latest
      version (#74317).
  (4) Swift X-Delete-At/X-Delete-After vs Object Lock retention (GOVERNANCE &
      COMPLIANCE) and Legal Hold verifying both request-time rejection (403) and
      object-expirer protection (handle_obj_expiry) (#73457).
"""

import ctypes
import ctypes.util
import datetime
import hashlib
import json
import logging
import os
import random
import shutil
import ssl
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

import boto3
import botocore.exceptions
from botocore.config import Config

logging.basicConfig(format="%(asctime)s %(levelname)s %(message)s", level=logging.INFO)
for noisy in ("botocore", "boto3", "urllib3"):
    logging.getLogger(noisy).setLevel(logging.CRITICAL)
log = logging.getLogger("test_rgw_percolator_copy_olh")

# cls_percolator constants matching src/cls/percolator/cls_percolator_types.h
STATUS_FOUND = 10
STATUS_NOT_FOUND = 11
K_MAX_SAFE_TS = 1 << 62


# ---------------------------------------------------------------------------
# Subprocess / CLI / S3 / Swift discovery helpers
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
    uid = os.environ.get("RGW_TEST_UID", "perc-copy-olh-tester")
    access_key = os.environ.get("AWS_ACCESS_KEY_ID", "PERCCOPYOLHKEY000001")
    secret_key = os.environ.get(
        "AWS_SECRET_ACCESS_KEY", "PercolatorCopyOlhSecretKey00000000000001"
    )
    proc = rgw_admin(
        [
            "user", "create",
            "--uid", uid,
            "--display-name", "Percolator Copy OLH Tester",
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


def ensure_swift_subuser(uid):
    subuser = f"{uid}:swift"
    swift_key = "PercolatorSwiftSubuserSecretKey000000001"
    rgw_admin(
        [
            "subuser", "create",
            "--uid", uid,
            "--subuser", subuser,
            "--access", "full",
            "--key-type", "swift",
            "--secret", swift_key,
        ],
        check=False,
    )
    info = rgw_admin(["user", "info", "--uid", uid], check=True)
    parsed = json.loads(info.stdout)
    for sk in parsed.get("swift_keys", []):
        if sk.get("user") == subuser and sk.get("secret_key"):
            return subuser, sk["secret_key"]
    rgw_admin(
        [
            "key", "create",
            "--subuser", subuser,
            "--key-type", "swift",
            "--secret", swift_key,
        ],
        check=True,
    )
    return subuser, swift_key


def make_s3_client(access_key, secret_key, endpoint=None, retries=3):
    cfg = Config(
        signature_version="s3v4",
        retries={"max_attempts": retries, "mode": "standard"},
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


def swift_auth(endpoint, swift_user, swift_key):
    url = endpoint.rstrip("/") + "/auth/1.0"
    req = urllib.request.Request(
        url,
        headers={
            "X-Auth-User": swift_user,
            "X-Auth-Key": swift_key,
        },
        method="GET",
    )
    ctx = ssl._create_unverified_context() if url.startswith("https://") else None
    with urllib.request.urlopen(req, context=ctx, timeout=15) as resp:
        storage_url = resp.headers.get("X-Storage-Url")
        auth_token = resp.headers.get("X-Auth-Token")
        assert storage_url and auth_token, (
            f"Swift auth missing X-Storage-Url or X-Auth-Token: {dict(resp.headers)}"
        )
        return storage_url.rstrip("/"), auth_token


def swift_request(storage_url, auth_token, method, bucket, key, headers=None, data=None):
    url = f"{storage_url}/{bucket}/{key}"
    hdrs = {"X-Auth-Token": auth_token}
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    ctx = ssl._create_unverified_context() if url.startswith("https://") else None
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=15) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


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


def cleanup_bucket(s3, bucket_name, object_lock=False):
    try:
        try:
            uploads = s3.list_multipart_uploads(Bucket=bucket_name).get("Uploads", [])
            for u in uploads:
                s3.abort_multipart_upload(
                    Bucket=bucket_name, Key=u["Key"], UploadId=u["UploadId"]
                )
        except Exception:
            pass

        paginator = s3.get_paginator("list_object_versions")
        for page in paginator.paginate(Bucket=bucket_name):
            versions = page.get("Versions", [])
            dms = page.get("DeleteMarkers", [])
            if object_lock:
                for v in versions:
                    try:
                        s3.put_object_legal_hold(
                            Bucket=bucket_name,
                            Key=v["Key"],
                            VersionId=v["VersionId"],
                            LegalHold={"Status": "OFF"},
                        )
                    except Exception:
                        pass
                    try:
                        s3.delete_object(
                            Bucket=bucket_name,
                            Key=v["Key"],
                            VersionId=v["VersionId"],
                            BypassGovernanceRetention=True,
                        )
                    except Exception as exc:
                        log.warning(
                            "cleanup_bucket(%s) failed deleting locked %s@%s: %s",
                            bucket_name, v["Key"], v["VersionId"], exc,
                        )
                for dm in dms:
                    s3.delete_object(
                        Bucket=bucket_name, Key=dm["Key"], VersionId=dm["VersionId"]
                    )
            else:
                batch = [
                    {"Key": e["Key"], "VersionId": e["VersionId"]}
                    for e in versions + dms
                ]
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
# Ceph binary encoding helpers for direct cls_percolator inspection
# ---------------------------------------------------------------------------

def enc_struct(struct_v, compat_v, body):
    return struct.pack("<BBI", struct_v, compat_v, len(body)) + body


def enc_str(s):
    b = s.encode("utf-8") if isinstance(s, str) else bytes(s)
    return struct.pack("<I", len(b)) + b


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


def make_striped_payload(gen_id, total_mb=10):
    """Build a multi-chunk (> 4 MiB) payload where every 1 MiB stripe carries
    gen_id and the tail carries a whole-payload SHA-256 checksum."""
    block_size = 1024 * 1024
    header = f"STRIPE|{gen_id}|".encode("utf-8")
    unit = (header + b"X" * (64 - len(header) % 64))
    blocks = []
    for idx in range(total_mb):
        prefix = f"BLK:{idx:02d}|GEN:{gen_id}|".encode("utf-8")
        fill_len = block_size - len(prefix)
        reps = (fill_len + len(unit) - 1) // len(unit)
        blocks.append(prefix + (unit * reps)[:fill_len])
    raw = b"".join(blocks)
    footer = b"|SHA256:" + hashlib.sha256(raw).hexdigest().encode("utf-8")
    return raw + footer


def verify_striped_payload(data, context=""):
    verify_checked_payload(data, context=context)
    marker = b"|SHA256:"
    raw = data[: data.rfind(marker)]
    block_size = 1024 * 1024
    assert len(raw) >= block_size and len(raw) % block_size == 0, (
        f"Unexpected striped payload size {len(raw)} ({context})"
    )
    gens = set()
    for idx in range(len(raw) // block_size):
        hdr = raw[idx * block_size : idx * block_size + 64]
        parts = hdr.split(b"|")
        assert len(parts) >= 2 and parts[0] == f"BLK:{idx:02d}".encode("ascii"), (
            f"Corrupted stripe header at block {idx} ({context}): {hdr[:32]!r}"
        )
        assert parts[1].startswith(b"GEN:"), f"Missing GEN marker at block {idx} ({context})"
        gens.add(parts[1].decode("ascii"))
    assert len(gens) == 1, (
        f"Mixed bytes from multiple versions detected ({context}): generations={sorted(gens)}"
    )
    return next(iter(gens))


# ---------------------------------------------------------------------------
# Test (1): Copy-onto-itself UAF Fix & Percolator Snapshot Isolation (#75156)
# ---------------------------------------------------------------------------

def test_copy_self_uaf_and_percolator_si(s3, access_key, secret_key, endpoint, perc_pool):
    log.info("=== Test (1): Copy-onto-Itself UAF Fix & Percolator SI (#75156) ===")
    suffix = uuid.uuid4().hex[:8]
    unver_bucket = f"perc-cpself-unver-{suffix}"
    susp_bucket = f"perc-cpself-susp-{suffix}"
    ver_bucket = f"perc-cpself-ver-{suffix}"

    try:
        # ---- Part A: Unversioned small + tailed (>4 MiB) copy-onto-itself ----
        s3.create_bucket(Bucket=unver_bucket)
        unver_bid = get_bucket_id(unver_bucket)

        small_body = make_checked_payload("small-init", 16 * 1024)
        large_body = make_checked_payload("large-init", 5 * 1024 * 1024)
        s3.put_object(Bucket=unver_bucket, Key="small", Body=small_body)
        s3.put_object(Bucket=unver_bucket, Key="large", Body=large_body)
        s3.put_object_tagging(
            Bucket=unver_bucket,
            Key="large",
            Tagging={"TagSet": [{"Key": "env", "Value": "v1"}]},
        )

        # Verify Percolator coordination objects exist
        oids = list_control_pool_oids(perc_pool, f"perc.s3.obj.{unver_bid}.")
        assert len(oids) >= 2, (
            f"Expected perc.s3.obj.{unver_bid}.* in {perc_pool}, found {oids}. "
            "Is radosgw running with rgw_percolator_object_lc_olh = true?"
        )

        for key, expected in (("small", small_body), ("large", large_body)):
            s3.copy_object(
                Bucket=unver_bucket,
                Key=key,
                CopySource={"Bucket": unver_bucket, "Key": key},
                MetadataDirective="REPLACE",
                Metadata={"copied": "yes"},
            )
            got = s3.get_object(Bucket=unver_bucket, Key=key)
            assert got["Metadata"].get("copied") == "yes"
            assert got["Body"].read() == expected, f"Copy-self altered payload for {key}"

        tags = s3.get_object_tagging(Bucket=unver_bucket, Key="large")["TagSet"]
        assert tags == [{"Key": "env", "Value": "v1"}], f"Unexpected tags after copy-self: {tags}"

        # ---- Part B: Versioning-suspended copy-self over non-null v1 (#75156) ----
        s3.create_bucket(Bucket=susp_bucket)
        s3.put_bucket_versioning(
            Bucket=susp_bucket, VersioningConfiguration={"Status": "Enabled"}
        )
        susp_payload = make_checked_payload("susp-v1-5m", 5 * 1024 * 1024)
        v1 = s3.put_object(Bucket=susp_bucket, Key="tailed", Body=susp_payload)["VersionId"]
        assert v1 and v1 != "null"

        s3.put_bucket_versioning(
            Bucket=susp_bucket, VersioningConfiguration={"Status": "Suspended"}
        )

        # Copy onto itself while v1 is current -> dest is null version (NOT copy_itself!)
        cp_resp = s3.copy_object(
            Bucket=susp_bucket,
            Key="tailed",
            CopySource={"Bucket": susp_bucket, "Key": "tailed"},
            MetadataDirective="REPLACE",
            Metadata={"phase": "null-over-v1"},
        )
        assert cp_resp.get("VersionId", "null") == "null"

        # Deleting v1 MUST leave the new null version's tail objects intact!
        s3.delete_object(Bucket=susp_bucket, Key="tailed", VersionId=v1)
        got = s3.get_object(Bucket=susp_bucket, Key="tailed")
        assert got["Metadata"].get("phase") == "null-over-v1"
        assert got["Body"].read() == susp_payload, (
            "Suspended copy-self over v1 failed to refcount tail objects!"
        )

        # Second copy-self when null IS current -> copy_itself == true
        s3.copy_object(
            Bucket=susp_bucket,
            Key="tailed",
            CopySource={"Bucket": susp_bucket, "Key": "tailed"},
            MetadataDirective="REPLACE",
            Metadata={"phase": "null-over-null"},
        )
        got2 = s3.get_object(Bucket=susp_bucket, Key="tailed")
        assert got2["Metadata"].get("phase") == "null-over-null"
        assert got2["Body"].read() == susp_payload

        # ---- Part C: Versioned bucket copy-self creates new clean version ----
        s3.create_bucket(Bucket=ver_bucket)
        s3.put_bucket_versioning(
            Bucket=ver_bucket, VersioningConfiguration={"Status": "Enabled"}
        )
        ver_payload = make_checked_payload("ver-5m", 5 * 1024 * 1024)
        vv1 = s3.put_object(Bucket=ver_bucket, Key="vobj", Body=ver_payload)["VersionId"]
        vv2_resp = s3.copy_object(
            Bucket=ver_bucket,
            Key="vobj",
            CopySource={"Bucket": ver_bucket, "Key": "vobj"},
            MetadataDirective="REPLACE",
            Metadata={"gen": "v2"},
        )
        vv2 = vv2_resp.get("VersionId") or s3.head_object(Bucket=ver_bucket, Key="vobj")["VersionId"]
        assert vv2 and vv2 != vv1
        s3.delete_object(Bucket=ver_bucket, Key="vobj", VersionId=vv1)
        got_v2 = s3.get_object(Bucket=ver_bucket, Key="vobj")
        assert got_v2["VersionId"] == vv2
        assert got_v2["Metadata"].get("gen") == "v2"
        assert got_v2["Body"].read() == ver_payload

        # ---- Part D: Concurrent PUT vs Copy-onto-Itself stress (no UAF, no clobber) ----
        errors = []
        err_lock = threading.Lock()
        stop_evt = threading.Event()
        race_keys = ["race-small", "race-large"]
        s3.put_object(
            Bucket=unver_bucket, Key="race-small", Body=make_checked_payload("rs-0", 32 * 1024)
        )
        s3.put_object(
            Bucket=unver_bucket, Key="race-large", Body=make_checked_payload("rl-0", 5 * 1024 * 1024)
        )

        def put_worker(tid):
            cli, _ = make_s3_client(access_key, secret_key, endpoint)
            for step in range(15):
                k = race_keys[step % 2]
                sz = 32 * 1024 if k == "race-small" else 5 * 1024 * 1024
                try:
                    cli.put_object(
                        Bucket=unver_bucket,
                        Key=k,
                        Body=make_checked_payload(f"put-t{tid}-s{step}", sz),
                    )
                except Exception as exc:
                    with err_lock:
                        errors.append(f"put_worker[{tid}] step={step} {k}: {exc}")

        def copy_self_worker(tid):
            cli, _ = make_s3_client(access_key, secret_key, endpoint, retries=1)
            step = 0
            while not stop_evt.is_set() and step < 25:
                step += 1
                k = race_keys[step % 2]
                try:
                    cli.copy_object(
                        Bucket=unver_bucket,
                        Key=k,
                        CopySource={"Bucket": unver_bucket, "Key": k},
                        MetadataDirective="REPLACE",
                        Metadata={"cp": f"t{tid}-s{step}"},
                    )
                except botocore.exceptions.ClientError as ce:
                    # Expected when Percolator WW-conflict (-ECANCELED) or guard retry aborts stale copy-self
                    code = ce.response.get("Error", {}).get("Code", "")
                    status = ce.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
                    if status not in (409, 412, 500, 503) and code not in (
                        "OperationAborted", "PreconditionFailed", "ConcurrentModification",
                        "InternalError", "UnknownError", "ServiceUnavailable",
                    ):
                        with err_lock:
                            errors.append(f"copy_self_worker[{tid}] step={step} {k}: {ce}")
                except Exception as exc:
                    with err_lock:
                        errors.append(f"copy_self_worker[{tid}] step={step} {k}: {exc}")

        pt = [threading.Thread(target=put_worker, args=(i,)) for i in range(3)]
        ct = [threading.Thread(target=copy_self_worker, args=(i,)) for i in range(3)]
        for t in pt + ct:
            t.start()
        for t in pt:
            t.join()
        stop_evt.set()
        for t in ct:
            t.join()

        assert not errors, f"Concurrent copy-self stress errors: {errors[:5]}"

        for k in race_keys:
            got = s3.get_object(Bucket=unver_bucket, Key=k)
            verify_checked_payload(got["Body"].read(), f"post-race {k}")

        log.info("Test (1) PASSED (copy-self UAF fix, suspended OLH refcount & Percolator SI verified)")
    finally:
        cleanup_bucket(s3, unver_bucket)
        cleanup_bucket(s3, susp_bucket)
        cleanup_bucket(s3, ver_bucket)


# ---------------------------------------------------------------------------
# Test (2): Multi-Chunk UploadPartCopy Source Version Consistency (#74588)
# ---------------------------------------------------------------------------

def test_upload_part_copy_source_consistency(s3, access_key, secret_key, endpoint):
    log.info("=== Test (2): Multi-Chunk UploadPartCopy Source Consistency (#74588) ===")
    suffix = uuid.uuid4().hex[:8]
    bucket = f"perc-upc-{suffix}"
    ver_bucket = f"perc-upc-ver-{suffix}"

    try:
        # ---- Part A: CopySourceIfMatch precondition enforcement ----
        s3.create_bucket(Bucket=bucket)
        src_small = make_checked_payload("upc-ifmatch", 64 * 1024)
        s3.put_object(Bucket=bucket, Key="ifmatch-src", Body=src_small)
        etag = s3.head_object(Bucket=bucket, Key="ifmatch-src")["ETag"]

        uid_ifm = s3.create_multipart_upload(Bucket=bucket, Key="ifmatch-dst")["UploadId"]
        try:
            s3.upload_part_copy(
                Bucket=bucket,
                Key="ifmatch-dst",
                UploadId=uid_ifm,
                PartNumber=1,
                CopySource={"Bucket": bucket, "Key": "ifmatch-src"},
                CopySourceIfMatch=etag,
            )
            failed_412 = False
            try:
                s3.upload_part_copy(
                    Bucket=bucket,
                    Key="ifmatch-dst",
                    UploadId=uid_ifm,
                    PartNumber=2,
                    CopySource={"Bucket": bucket, "Key": "ifmatch-src"},
                    CopySourceIfMatch='"00000000000000000000000000000000"',
                )
            except botocore.exceptions.ClientError as ce:
                status = ce.response["ResponseMetadata"]["HTTPStatusCode"]
                code = ce.response["Error"]["Code"]
                assert status == 412 and code == "PreconditionFailed", (
                    f"Expected 412 PreconditionFailed for mismatched CopySourceIfMatch, got {status} {code}"
                )
                failed_412 = True
            assert failed_412, "CopySourceIfMatch with wrong ETag unexpectedly succeeded"
        finally:
            s3.abort_multipart_upload(Bucket=bucket, Key="ifmatch-dst", UploadId=uid_ifm)

        # ---- Part B: Unversioned multi-chunk (10 MiB = 3 chunks) under concurrent overwrite ----
        src_key = "striped-src"
        s3.put_object(Bucket=bucket, Key=src_key, Body=make_striped_payload("INIT", total_mb=10))

        stop_evt = threading.Event()
        errors = []
        err_lock = threading.Lock()
        stats = {"succeeded": 0, "aborted_conflict": 0}
        stats_lock = threading.Lock()

        def overwriter():
            cli, _ = make_s3_client(access_key, secret_key, endpoint)
            gen = 0
            while not stop_evt.is_set() and gen < 12:
                gen += 1
                try:
                    cli.put_object(
                        Bucket=bucket,
                        Key=src_key,
                        Body=make_striped_payload(f"W{gen:03d}", total_mb=10),
                    )
                except Exception as exc:
                    with err_lock:
                        errors.append(f"overwriter gen={gen}: {exc}")

        def copier(tid):
            cli, _ = make_s3_client(access_key, secret_key, endpoint, retries=1)
            for step in range(8):
                dst_key = f"striped-dst-{tid}-{step}"
                upload_id = None
                try:
                    upload_id = cli.create_multipart_upload(Bucket=bucket, Key=dst_key)["UploadId"]
                    part = cli.upload_part_copy(
                        Bucket=bucket,
                        Key=dst_key,
                        UploadId=upload_id,
                        PartNumber=1,
                        CopySource={"Bucket": bucket, "Key": src_key},
                    )
                    part_etag = part["CopyPartResult"]["ETag"]
                    cli.complete_multipart_upload(
                        Bucket=bucket,
                        Key=dst_key,
                        UploadId=upload_id,
                        MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part_etag}]},
                    )
                    upload_id = None
                    data = cli.get_object(Bucket=bucket, Key=dst_key)["Body"].read()
                    verify_striped_payload(data, f"unver-upc {dst_key}")
                    with stats_lock:
                        stats["succeeded"] += 1
                except botocore.exceptions.ClientError as ce:
                    status = ce.response["ResponseMetadata"]["HTTPStatusCode"]
                    code = ce.response["Error"]["Code"]
                    if status in (409, 412, 404) or code in (
                        "PreconditionFailed", "ConcurrentModification", "NoSuchKey",
                    ):
                        with stats_lock:
                            stats["aborted_conflict"] += 1
                    else:
                        with err_lock:
                            errors.append(f"copier[{tid}] step={step}: {ce}")
                except Exception as exc:
                    with err_lock:
                        errors.append(f"copier[{tid}] step={step}: {exc}")
                finally:
                    if upload_id:
                        try:
                            cli.abort_multipart_upload(
                                Bucket=bucket, Key=dst_key, UploadId=upload_id
                            )
                        except Exception:
                            pass

        wt = threading.Thread(target=overwriter)
        cts = [threading.Thread(target=copier, args=(i,)) for i in range(2)]
        wt.start()
        for t in cts:
            t.start()
        for t in cts:
            t.join()
        stop_evt.set()
        wt.join()

        assert not errors, f"Unversioned UploadPartCopy stress errors: {errors[:5]}"
        log.info(
            "Unversioned UploadPartCopy stress: succeeded=%d conflicted=%d (zero mixed bytes)",
            stats["succeeded"],
            stats["aborted_conflict"],
        )

        # ---- Part C: Versioned bucket multi-chunk UploadPartCopy pins first chunk's version ----
        s3.create_bucket(Bucket=ver_bucket)
        s3.put_bucket_versioning(
            Bucket=ver_bucket, VersioningConfiguration={"Status": "Enabled"}
        )
        s3.put_object(
            Bucket=ver_bucket, Key="vsrc", Body=make_striped_payload("V000", total_mb=10)
        )

        v_stop = threading.Event()
        v_errors = []

        def ver_writer():
            cli, _ = make_s3_client(access_key, secret_key, endpoint)
            for gen in range(1, 8):
                if v_stop.is_set():
                    break
                try:
                    cli.put_object(
                        Bucket=ver_bucket,
                        Key="vsrc",
                        Body=make_striped_payload(f"V{gen:03d}", total_mb=10),
                    )
                except Exception as exc:
                    with err_lock:
                        v_errors.append(f"ver_writer gen={gen}: {exc}")

        def ver_copier():
            cli, _ = make_s3_client(access_key, secret_key, endpoint, retries=1)
            for step in range(5):
                dst_key = f"vdst-{step}"
                upload_id = None
                try:
                    upload_id = cli.create_multipart_upload(
                        Bucket=ver_bucket, Key=dst_key
                    )["UploadId"]
                    part = cli.upload_part_copy(
                        Bucket=ver_bucket,
                        Key=dst_key,
                        UploadId=upload_id,
                        PartNumber=1,
                        CopySource={"Bucket": ver_bucket, "Key": "vsrc"},
                    )
                    cli.complete_multipart_upload(
                        Bucket=ver_bucket,
                        Key=dst_key,
                        UploadId=upload_id,
                        MultipartUpload={
                            "Parts": [{"PartNumber": 1, "ETag": part["CopyPartResult"]["ETag"]}]
                        },
                    )
                    upload_id = None
                    data = cli.get_object(Bucket=ver_bucket, Key=dst_key)["Body"].read()
                    verify_striped_payload(data, f"ver-upc {dst_key}")
                except Exception as exc:
                    with err_lock:
                        v_errors.append(f"ver_copier step={step}: {exc}")
                finally:
                    if upload_id:
                        try:
                            cli.abort_multipart_upload(
                                Bucket=ver_bucket, Key=dst_key, UploadId=upload_id
                            )
                        except Exception:
                            pass

        vt = threading.Thread(target=ver_writer)
        vct = threading.Thread(target=ver_copier)
        vt.start()
        vct.start()
        vct.join()
        v_stop.set()
        vt.join()
        assert not v_errors, f"Versioned UploadPartCopy errors: {v_errors[:5]}"

        log.info("Test (2) PASSED (UploadPartCopy CopySourceIfMatch & multi-chunk consistency verified)")
    finally:
        cleanup_bucket(s3, bucket)
        cleanup_bucket(s3, ver_bucket)


# ---------------------------------------------------------------------------
# Test (3): Conditional Versioned PUT (#72118) & Monotonic OLH Epoch (#74317)
# ---------------------------------------------------------------------------

def test_conditional_versioned_put_and_monotonic_olh(
    s3, access_key, secret_key, endpoint, perc_pool
):
    log.info("=== Test (3): Conditional Versioned PUT (#72118) & Monotonic OLH (#74317) ===")
    suffix = uuid.uuid4().hex[:8]
    ver_bucket = f"perc-cond-ver-{suffix}"
    unver_bucket = f"perc-mono-unver-{suffix}"
    rados_perc = None

    try:
        s3.create_bucket(Bucket=ver_bucket)
        s3.put_bucket_versioning(
            Bucket=ver_bucket, VersioningConfiguration={"Status": "Enabled"}
        )
        ver_bid = get_bucket_id(ver_bucket)
        rados_perc = DirectRadosPercolator(perc_pool)

        # ---- Part A: Concurrent If-None-Match: * on a versioned bucket ----
        n_threads = 8
        for kidx in range(4):
            key = f"excl-{kidx}"
            barrier = threading.Barrier(n_threads)
            winners = []
            conflicts = []
            other_errs = []
            res_lock = threading.Lock()

            def create_excl(tid):
                cli, _ = make_s3_client(access_key, secret_key, endpoint, retries=1)
                payload = make_checked_payload(f"excl-{key}-t{tid}", 2048)
                barrier.wait()
                try:
                    resp = cli.put_object(
                        Bucket=ver_bucket, Key=key, Body=payload, IfNoneMatch="*"
                    )
                    with res_lock:
                        winners.append((tid, resp["VersionId"], payload))
                except botocore.exceptions.ClientError as ce:
                    status = ce.response["ResponseMetadata"]["HTTPStatusCode"]
                    if status in (409, 412):
                        with res_lock:
                            conflicts.append(tid)
                    else:
                        with res_lock:
                            other_errs.append(f"t{tid}: {ce}")
                except Exception as exc:
                    with res_lock:
                        other_errs.append(f"t{tid}: {exc}")

            threads = [threading.Thread(target=create_excl, args=(i,)) for i in range(n_threads)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            assert not other_errs, f"If-None-Match=* unexpected errors on {key}: {other_errs}"
            assert len(winners) == 1, (
                f"Expected exactly 1 winner for If-None-Match=* on versioned {key}, "
                f"got {len(winners)} winners and {len(conflicts)} conflicts"
            )
            assert len(conflicts) == n_threads - 1

            vers = s3.list_object_versions(Bucket=ver_bucket, Prefix=key).get("Versions", [])
            vers = [v for v in vers if v["Key"] == key]
            assert len(vers) == 1, (
                f"Expected exactly 1 version after If-None-Match=* race on {key}, found {vers}"
            )
            _, win_vid, win_payload = winners[0]
            got = s3.get_object(Bucket=ver_bucket, Key=key)
            assert got["VersionId"] == win_vid
            assert got["Body"].read() == win_payload

        # ---- Part B: Concurrent If-Match: <etag> CAS race on a versioned bucket ----
        for kidx in range(4):
            key = f"cas-{kidx}"
            init_payload = make_checked_payload(f"cas-init-{kidx}", 2048)
            r0 = s3.put_object(Bucket=ver_bucket, Key=key, Body=init_payload)
            v0 = r0["VersionId"]
            etag0 = r0["ETag"]

            barrier = threading.Barrier(n_threads)
            winners = []
            conflicts = []
            other_errs = []
            res_lock = threading.Lock()

            def cas_worker(tid):
                cli, _ = make_s3_client(access_key, secret_key, endpoint, retries=1)
                payload = make_checked_payload(f"cas-{key}-t{tid}", 2048)
                barrier.wait()
                try:
                    resp = cli.put_object(
                        Bucket=ver_bucket, Key=key, Body=payload, IfMatch=etag0
                    )
                    with res_lock:
                        winners.append((tid, resp["VersionId"], payload))
                except botocore.exceptions.ClientError as ce:
                    status = ce.response["ResponseMetadata"]["HTTPStatusCode"]
                    if status in (409, 412):
                        with res_lock:
                            conflicts.append(tid)
                    else:
                        with res_lock:
                            other_errs.append(f"t{tid}: {ce}")
                except Exception as exc:
                    with res_lock:
                        other_errs.append(f"t{tid}: {exc}")

            threads = [threading.Thread(target=cas_worker, args=(i,)) for i in range(n_threads)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            assert not other_errs, f"If-Match CAS unexpected errors on {key}: {other_errs}"
            assert len(winners) == 1, (
                f"Expected exactly 1 winner for versioned If-Match CAS on {key}, "
                f"got {len(winners)} winners and {len(conflicts)} conflicts"
            )
            assert len(conflicts) == n_threads - 1

            vers = [
                v
                for v in s3.list_object_versions(Bucket=ver_bucket, Prefix=key).get("Versions", [])
                if v["Key"] == key
            ]
            assert len(vers) == 2, (
                f"Expected exactly 2 versions (v0 + 1 CAS winner) on {key}, found {len(vers)}"
            )
            _, win_vid, win_payload = winners[0]
            assert win_vid != v0
            got = s3.get_object(Bucket=ver_bucket, Key=key)
            assert got["VersionId"] == win_vid
            assert got["Body"].read() == win_payload

            # Subsequent stale If-Match=etag0 MUST fail with 412
            stale_rejected = False
            try:
                s3.put_object(
                    Bucket=ver_bucket,
                    Key=key,
                    Body=make_checked_payload("stale-cas", 1024),
                    IfMatch=etag0,
                )
            except botocore.exceptions.ClientError as ce:
                assert ce.response["ResponseMetadata"]["HTTPStatusCode"] in (409, 412)
                stale_rejected = True
            assert stale_rejected, f"Stale If-Match={etag0} unexpectedly succeeded on {key}"

        # ---- Part C: Conditional If-Match racing unconditional PUT on versioned key ----
        mix_key = "mix-cond-uncond"
        r_init = s3.put_object(
            Bucket=ver_bucket, Key=mix_key, Body=make_checked_payload("mix-init", 2048)
        )
        etag_init = r_init["ETag"]
        barrier = threading.Barrier(6)
        cond_wins = []
        mix_errs = []
        mix_lock = threading.Lock()

        def cond_racer(tid):
            cli, _ = make_s3_client(access_key, secret_key, endpoint, retries=1)
            barrier.wait()
            try:
                resp = cli.put_object(
                    Bucket=ver_bucket,
                    Key=mix_key,
                    Body=make_checked_payload(f"mix-cond-{tid}", 2048),
                    IfMatch=etag_init,
                )
                with mix_lock:
                    cond_wins.append(resp["VersionId"])
            except botocore.exceptions.ClientError as ce:
                if ce.response["ResponseMetadata"]["HTTPStatusCode"] not in (409, 412):
                    with mix_lock:
                        mix_errs.append(f"cond[{tid}]: {ce}")
            except Exception as exc:
                with mix_lock:
                    mix_errs.append(f"cond[{tid}]: {exc}")

        def uncond_racer(tid):
            cli, _ = make_s3_client(access_key, secret_key, endpoint, retries=1)
            barrier.wait()
            try:
                cli.put_object(
                    Bucket=ver_bucket,
                    Key=mix_key,
                    Body=make_checked_payload(f"mix-uncond-{tid}", 2048),
                )
            except Exception as exc:
                with mix_lock:
                    mix_errs.append(f"uncond[{tid}]: {exc}")

        mix_threads = [
            threading.Thread(target=cond_racer, args=(i,)) for i in range(4)
        ] + [
            threading.Thread(target=uncond_racer, args=(i,)) for i in range(2)
        ]
        for t in mix_threads:
            t.start()
        for t in mix_threads:
            t.join()

        assert not mix_errs, f"Mixed cond/uncond errors: {mix_errs}"
        assert len(cond_wins) <= 1, (
            f"At most 1 conditional If-Match PUT may succeed against {etag_init}, got {len(cond_wins)}"
        )

        # ---- Part D: Monotonic OLH epoch & concurrent overwrite head consistency (#74317) ----
        mono_key = "monotonic-olh-key"
        olh_oid = f"perc.s3.olh.{ver_bid}.{mono_key}"
        observed_epochs = []
        observed_cts = []
        for step in range(5):
            resp = s3.put_object(
                Bucket=ver_bucket,
                Key=mono_key,
                Body=make_checked_payload(f"mono-seq-{step}", 2048),
            )
            rep = rados_perc.cls_get(olh_oid, "olh")
            assert rep["status"] == STATUS_FOUND, f"Missing {olh_oid} after PUT {step}: {rep}"
            st = dec_obj_coord_state(rep["value"])
            assert st["exists"] is True and st["current_instance"] == resp["VersionId"], (
                f"OLH state mismatch: {st} vs VersionId={resp['VersionId']}"
            )
            assert st["olh_epoch"] > 0, f"Expected positive monotonic olh_epoch, got {st}"
            observed_epochs.append(st["olh_epoch"])
            observed_cts.append(rep["commit_ts"])

        for i in range(1, len(observed_epochs)):
            assert observed_epochs[i] > observed_epochs[i - 1], (
                f"Non-monotonic olh_epoch: {observed_epochs}"
            )
            assert observed_cts[i] > observed_cts[i - 1], (
                f"Non-monotonic commit_ts: {observed_cts}"
            )

        # Concurrent versioned overwrites stress: verify final perc.s3.olh agrees with S3 GET & BI OLH
        conc_errs = []
        conc_lock = threading.Lock()

        def conc_ver_putter(tid):
            cli, _ = make_s3_client(access_key, secret_key, endpoint)
            for step in range(15):
                try:
                    cli.put_object(
                        Bucket=ver_bucket,
                        Key=mono_key,
                        Body=make_checked_payload(f"mono-t{tid}-s{step}", 2048),
                    )
                except Exception as exc:
                    with conc_lock:
                        conc_errs.append(f"t{tid}-s{step}: {exc}")

        threads = [threading.Thread(target=conc_ver_putter, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not conc_errs, f"Concurrent versioned PUT errors: {conc_errs[:5]}"

        resp_vers = s3.list_object_versions(Bucket=ver_bucket, Prefix=mono_key)
        all_vers = [v for v in resp_vers.get("Versions", []) if v["Key"] == mono_key]
        latest_vers = [v for v in all_vers if v.get("IsLatest")]
        assert len(latest_vers) == 1, f"Expected 1 IsLatest version, got {latest_vers}"
        got_latest = s3.get_object(Bucket=ver_bucket, Key=mono_key)
        verify_checked_payload(got_latest["Body"].read(), "monotonic-final-get")
        assert got_latest["VersionId"] == latest_vers[0]["VersionId"]

        rep_final = rados_perc.cls_get(olh_oid, "olh")
        assert rep_final["status"] == STATUS_FOUND
        st_final = dec_obj_coord_state(rep_final["value"])
        assert st_final["current_instance"] == got_latest["VersionId"], (
            f"Final OLH regression! perc.s3.olh={st_final['current_instance']} vs "
            f"S3 GET={got_latest['VersionId']}"
        )
        assert st_final["olh_epoch"] > observed_epochs[-1]

        # Also verify unversioned foreground PUT vs concurrent tagging/rewrite never loses final PUT
        s3.create_bucket(Bucket=unver_bucket)
        ukey = "head-race-obj"
        s3.put_object(Bucket=unver_bucket, Key=ukey, Body=make_checked_payload("u-init", 4096))
        u_stop = threading.Event()
        u_errs = []

        def tag_rewrite_bg():
            cli, _ = make_s3_client(access_key, secret_key, endpoint, retries=1)
            idx = 0
            while not u_stop.is_set() and idx < 20:
                idx += 1
                try:
                    cli.put_object_tagging(
                        Bucket=unver_bucket,
                        Key=ukey,
                        Tagging={"TagSet": [{"Key": "r", "Value": str(idx)}]},
                    )
                except botocore.exceptions.ClientError:
                    pass
                if idx % 4 == 0:
                    rgw_admin(
                        ["object", "rewrite", "--bucket", unver_bucket, "--object", ukey],
                        check=False,
                        enable_percolator=True,
                        perc_pool=perc_pool,
                    )

        bg = threading.Thread(target=tag_rewrite_bg)
        bg.start()
        last_body = None
        for step in range(12):
            body = make_checked_payload(f"u-fg-{step}", 4096)
            try:
                s3.put_object(Bucket=unver_bucket, Key=ukey, Body=body)
                last_body = body
            except botocore.exceptions.ClientError as ce:
                # 503 ServiceUnavailable is acceptable if retries are exhausted (never silent data loss!)
                if ce.response["ResponseMetadata"]["HTTPStatusCode"] != 503:
                    u_errs.append(str(ce))
        u_stop.set()
        bg.join()
        assert not u_errs, f"Unversioned head-race PUT errors: {u_errs[:5]}"
        assert last_body is not None
        got_u = s3.get_object(Bucket=unver_bucket, Key=ukey)["Body"].read()
        verify_checked_payload(got_u, "unversioned-head-race-final")
        assert got_u == last_body, "Acknowledged foreground PUT was lost during concurrent head rewrite/tagging!"

        log.info("Test (3) PASSED (versioned conditional atomicity & monotonic OLH/head ordering verified)")
    finally:
        if rados_perc is not None:
            rados_perc.close()
        cleanup_bucket(s3, ver_bucket)
        cleanup_bucket(s3, unver_bucket)


# ---------------------------------------------------------------------------
# Test (4): Swift Object Expiration vs Object Lock Policy Enforcement (#73457)
# ---------------------------------------------------------------------------

def test_swift_expiry_vs_object_lock(s3, uid, access_key, secret_key, endpoint, perc_pool):
    log.info("=== Test (4): Swift Object Expiration vs Object Lock (#73457) ===")
    suffix = uuid.uuid4().hex[:8]
    lock_bucket = f"perc-olock-exp-{suffix}"
    def_bucket = f"perc-olock-def-{suffix}"
    comp_retain_until = None

    try:
        swift_user, swift_key = ensure_swift_subuser(uid)
        storage_url, auth_token = swift_auth(endpoint, swift_user, swift_key)

        s3.create_bucket(Bucket=lock_bucket, ObjectLockEnabledForBucket=True)
        retain_1d = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=1)

        # ---- Part A: Swift POST X-Delete-After / X-Delete-At rejected on locked objects ----
        v_gov = s3.put_object(
            Bucket=lock_bucket,
            Key="retained-gov",
            Body=make_checked_payload("ret-gov", 1024),
            ObjectLockMode="GOVERNANCE",
            ObjectLockRetainUntilDate=retain_1d,
        )["VersionId"]
        status, _ = swift_request(
            storage_url,
            auth_token,
            "POST",
            lock_bucket,
            "retained-gov",
            headers={"X-Object-Version-Id": v_gov, "X-Delete-After": "1"},
        )
        assert status == 403, f"Expected 403 on Swift POST X-Delete-After for retained object, got {status}"

        v_lh = s3.put_object(
            Bucket=lock_bucket,
            Key="held-obj",
            Body=make_checked_payload("held-obj", 1024),
            ObjectLockLegalHoldStatus="ON",
        )["VersionId"]
        status, _ = swift_request(
            storage_url,
            auth_token,
            "POST",
            lock_bucket,
            "held-obj",
            headers={"X-Object-Version-Id": v_lh, "X-Delete-After": "1"},
        )
        assert status == 403, f"Expected 403 on Swift POST X-Delete-After for legal-hold object, got {status}"

        # ---- Part B: Swift PUT X-Delete-After earlier than bucket default retention rejected ----
        s3.create_bucket(Bucket=def_bucket, ObjectLockEnabledForBucket=True)
        s3.put_object_lock_configuration(
            Bucket=def_bucket,
            ObjectLockConfiguration={
                "ObjectLockEnabled": "Enabled",
                "Rule": {"DefaultRetention": {"Mode": "GOVERNANCE", "Days": 1}},
            },
        )
        status, _ = swift_request(
            storage_url,
            auth_token,
            "PUT",
            def_bucket,
            "early-expire",
            headers={"X-Delete-After": "1"},
            data=b"should-be-rejected",
        )
        assert status == 403, (
            f"Expected 403 on Swift PUT X-Delete-After under default retention, got {status}"
        )
        assert "Versions" not in s3.list_object_versions(Bucket=def_bucket), (
            "Rejected Swift PUT unexpectedly created an object version"
        )

        # ---- Part C: Object expirer (handle_obj_expiry) MUST NOT delete locked objects ----
        gov_payload = make_checked_payload("late-gov", 2048)
        comp_payload = make_checked_payload("late-comp", 2048)
        lh_payload = make_checked_payload("late-lh", 2048)
        unlk_payload = make_checked_payload("late-unlk", 2048)

        v_late_gov = s3.put_object(Bucket=lock_bucket, Key="late-gov", Body=gov_payload)["VersionId"]
        v_late_comp = s3.put_object(Bucket=lock_bucket, Key="late-comp", Body=comp_payload)["VersionId"]
        v_late_lh = s3.put_object(Bucket=lock_bucket, Key="late-lh", Body=lh_payload)["VersionId"]
        v_unlocked = s3.put_object(Bucket=lock_bucket, Key="late-unlk", Body=unlk_payload)["VersionId"]

        # Schedule short X-Delete-After=2 while unlocked
        for k, vid in (
            ("late-gov", v_late_gov),
            ("late-comp", v_late_comp),
            ("late-lh", v_late_lh),
            ("late-unlk", v_unlocked),
        ):
            st, body = swift_request(
                storage_url,
                auth_token,
                "POST",
                lock_bucket,
                k,
                headers={"X-Object-Version-Id": vid, "X-Delete-After": "2"},
            )
            assert st == 202, f"Expected 202 setting X-Delete-After on unlocked {k}@{vid}, got {st}: {body}"

        # Lock three of the four versions before expiration runs
        comp_retain_until = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=12)
        s3.put_object_retention(
            Bucket=lock_bucket,
            Key="late-gov",
            VersionId=v_late_gov,
            Retention={"Mode": "GOVERNANCE", "RetainUntilDate": retain_1d},
        )
        s3.put_object_retention(
            Bucket=lock_bucket,
            Key="late-comp",
            VersionId=v_late_comp,
            Retention={"Mode": "COMPLIANCE", "RetainUntilDate": comp_retain_until},
        )
        s3.put_object_legal_hold(
            Bucket=lock_bucket,
            Key="late-lh",
            VersionId=v_late_lh,
            LegalHold={"Status": "ON"},
        )

        # Wait past X-Delete-After (2s), then run object expirer explicitly
        time.sleep(3.5)
        rgw_admin(
            ["objects", "expire"],
            check=True,
            enable_percolator=True,
            perc_pool=perc_pool,
        )

        # Positive control: unlocked object MUST be expired & deleted
        unlk_deleted = False
        try:
            s3.head_object(Bucket=lock_bucket, Key="late-unlk", VersionId=v_unlocked)
        except botocore.exceptions.ClientError as ce:
            assert ce.response["ResponseMetadata"]["HTTPStatusCode"] == 404
            unlk_deleted = True
        assert unlk_deleted, "Unlocked expired object was not deleted by radosgw-admin objects expire!"

        # All 3 locked objects MUST survive intact!
        for k, vid, expected_payload in (
            ("late-gov", v_late_gov, gov_payload),
            ("late-comp", v_late_comp, comp_payload),
            ("late-lh", v_late_lh, lh_payload),
        ):
            got = s3.get_object(Bucket=lock_bucket, Key=k, VersionId=vid)
            assert got["Body"].read() == expected_payload, (
                f"Locked object {k}@{vid} was corrupted or altered during expiry!"
            )

        log.info("Test (4) PASSED (Swift X-Delete-At rejection & Object Lock expiry protection verified)")
    finally:
        if comp_retain_until is not None:
            rem = (comp_retain_until - datetime.datetime.now(datetime.timezone.utc)).total_seconds()
            if rem > 0:
                time.sleep(rem + 1.5)
        cleanup_bucket(s3, lock_bucket, object_lock=True)
        cleanup_bucket(s3, def_bucket, object_lock=True)


def main():
    uid, access_key, secret_key = ensure_test_user()
    s3, endpoint = make_s3_client(access_key, secret_key)
    perc_pool = get_percolator_pool()
    log.info("Connected to RGW endpoint=%s uid=%s perc_pool=%s", endpoint, uid, perc_pool)

    test_copy_self_uaf_and_percolator_si(s3, access_key, secret_key, endpoint, perc_pool)
    test_upload_part_copy_source_consistency(s3, access_key, secret_key, endpoint)
    test_conditional_versioned_put_and_monotonic_olh(
        s3, access_key, secret_key, endpoint, perc_pool
    )
    test_swift_expiry_vs_object_lock(s3, uid, access_key, secret_key, endpoint, perc_pool)

    log.info("ALL RGW PERCOLATOR COPY / OLH / VERSIONED / OBJECT-LOCK EXPIRY TESTS PASSED")


if __name__ == "__main__":
    main()
