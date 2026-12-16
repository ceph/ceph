#!/usr/bin/env python3
"""
Live RGW Multi-RADOS Percolator Bucket Config, Reshard Monotonic Generation,
Mid-Reshard Delete Cleanup, and Cross-Bucket Logging Source Registry Workunit.

Exercises:
  1. Concurrent bucket config mutations (PutBucketVersioning + PutBucketLifecycle
     + PutBucketCors + PutBucketPolicy + DeleteBucketLifecycle), plus slow-body
     BlockPublicPolicy (#74538) and ObjectLock vs SuspendVersioning (#74613)
     races, verifying zero lost updates & policy preservation (#73800, #73967).
  2. Delete + recreate same bucket name during in-flight config updates verifying
     strict bucket_id guarding and zero cross-tenant/cross-owner rebind (#74615).
  3. Reshard monotonic generation (next_gen) verifying a reverted target
     generation is NEVER reused (#74686) + mid-reshard bucket delete cleaning up
     orphaned target index shards cleanly without resurrection (#73997).
  4. Concurrent bucket logging source registration verifying zero lost sources
     and atomic max_sources cap enforcement without write-skew (#74846).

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

import base64
import datetime
import hashlib
import hmac
import http.client
import json
import os
import re
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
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


def rgw_admin(args, check=True, env=None):
    return run_cmd([RADOSGW_ADMIN] + list(args), check=check, env=env)


def rgw_admin_popen(args, env=None):
    full_cmd = [RADOSGW_ADMIN] + list(args)
    if CEPH_CONF and "-c" not in full_cmd and "--conf" not in full_cmd:
        full_cmd = [full_cmd[0], "-c", CEPH_CONF] + full_cmd[1:]
    return subprocess.Popen(
        full_cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )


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


# ---- Pure-stdlib SigV4 S3 Client & Slow-Body Request Helper ----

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


def _build_sigv4_headers(method, host, path, query, body: bytes,
                         access_key, secret_key, region="us-east-1",
                         extra_headers=None):
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(body).hexdigest()

    headers_lc = {
        "host": host,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    if extra_headers:
        for k, v in extra_headers.items():
            headers_lc[k.lower()] = v

    sorted_keys = sorted(headers_lc.keys())
    canonical_headers = "".join(f"{k}:{headers_lc[k]}\n" for k in sorted_keys)
    signed_headers = ";".join(sorted_keys)

    canonical_uri = urllib.parse.quote(path, safe="/~-._")
    canonical_request = "\n".join([
        method,
        canonical_uri,
        query,
        canonical_headers,
        signed_headers,
        payload_hash,
    ])
    credential_scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = "\n".join([
        "AWS4-HMAC-SHA256",
        amz_date,
        credential_scope,
        hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
    ])
    signing_key = _sigv4_key(secret_key, date_stamp, region, "s3")
    signature = hmac.new(
        signing_key, string_to_sign.encode("utf-8"), hashlib.sha256
    ).hexdigest()
    auth_header = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )

    out = {}
    for k in sorted_keys:
        out[k] = headers_lc[k]
    out["Authorization"] = auth_header
    return canonical_uri, out


def held_body_request(endpoint_url, access_key, secret_key,
                      method, bucket_name, subresource, body: bytes,
                      content_md5=False, region="us-east-1", hold_delay=0.6):
    """
    Send HTTP request headers signed with SigV4 while withholding the request
    body, so radosgw loads and authorizes the bucket and blocks reading the
    payload. Returns a closure `send_body() -> (http_status, error_code)`.
    """
    parsed = urllib.parse.urlsplit(endpoint_url.rstrip("/"))
    use_tls = parsed.scheme == "https"
    host = parsed.netloc
    port = parsed.port or (443 if use_tls else 80)
    path = f"/{bucket_name}"
    canonical_query = f"{subresource}="

    extra = {"Content-Length": str(len(body))}
    if content_md5:
        extra["Content-MD5"] = base64.b64encode(hashlib.md5(body).digest()).decode("ascii")

    canonical_uri, headers = _build_sigv4_headers(
        method, host, path, canonical_query, body,
        access_key, secret_key, region=region, extra_headers=extra,
    )

    sock = socket.create_connection((parsed.hostname, port), timeout=60)
    if use_tls:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        sock = ctx.wrap_socket(sock, server_hostname=parsed.hostname)

    req_line = f"{method} {canonical_uri}?{canonical_query} HTTP/1.1\r\n"
    hdr_lines = "".join(f"{k}: {v}\r\n" for k, v in headers.items())
    sock.sendall((req_line + hdr_lines + "\r\n").encode("utf-8"))
    # Give radosgw time to load the bucket, authorize, and block on reading body
    time.sleep(hold_delay)

    def send_body():
        try:
            sock.sendall(body)
            resp = http.client.HTTPResponse(sock)
            resp.begin()
            data = resp.read()
            m = re.search(rb"<Code>([^<]*)</Code>", data)
            return resp.status, (m.group(1).decode("utf-8", errors="replace") if m else None)
        finally:
            try:
                sock.close()
            except Exception:
                pass

    return send_body


def _strip_ns(tag):
    if tag.startswith("{"):
        return tag.split("}", 1)[1]
    return tag


class StdlibS3Client:
    def __init__(self, endpoint_url, access_key, secret_key, region="us-east-1"):
        self.endpoint_url = endpoint_url.rstrip("/")
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        self.host = urllib.parse.urlparse(self.endpoint_url).netloc

    def _request(self, method, path, query="", body=b"", content_md5=False):
        extra = {}
        if content_md5:
            extra["Content-MD5"] = base64.b64encode(hashlib.md5(body).digest()).decode("ascii")
        canonical_uri, headers = _build_sigv4_headers(
            method, self.host, path, query, body,
            self.access_key, self.secret_key, region=self.region,
            extra_headers=extra,
        )
        url = f"{self.endpoint_url}{canonical_uri}"
        if query:
            url += "?" + query
        req = urllib.request.Request(
            url, data=body if method in ("PUT", "POST") else None, method=method
        )
        for k, v in headers.items():
            req.add_header(k, v)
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
        ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""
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
            ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""
            for obj in root.findall(f".//{ns}Contents"):
                k = obj.findtext(f"{ns}Key")
                if k is not None:
                    keys.append(k)
            if root.findtext(f"{ns}IsTruncated") == "true":
                token = root.findtext(f"{ns}NextContinuationToken")
            else:
                break
        return keys

    def put_bucket_versioning(self, bucket, status):
        body = (
            '<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            f'<Status>{status}</Status></VersioningConfiguration>'
        ).encode("utf-8")
        self._request("PUT", f"/{bucket}", query="versioning=", body=body)

    def get_bucket_versioning(self, bucket):
        _, data = self._request("GET", f"/{bucket}", query="versioning=")
        root = ET.fromstring(data)
        ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""
        return root.findtext(f"{ns}Status")

    def put_bucket_cors(self, bucket, origin):
        body = (
            '<CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            '<CORSRule>'
            f'<AllowedOrigin>{origin}</AllowedOrigin>'
            '<AllowedMethod>GET</AllowedMethod>'
            '</CORSRule></CORSConfiguration>'
        ).encode("utf-8")
        self._request("PUT", f"/{bucket}", query="cors=", body=body, content_md5=True)

    def get_bucket_cors_origins(self, bucket):
        _, data = self._request("GET", f"/{bucket}", query="cors=")
        root = ET.fromstring(data)
        return [el.text for el in root.iter() if _strip_ns(el.tag) == "AllowedOrigin"]

    def put_bucket_lifecycle(self, bucket, rule_id, prefix, days):
        body = (
            '<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            '<Rule>'
            f'<ID>{rule_id}</ID>'
            f'<Filter><Prefix>{prefix}</Prefix></Filter>'
            '<Status>Enabled</Status>'
            f'<Expiration><Days>{days}</Days></Expiration>'
            '</Rule></LifecycleConfiguration>'
        ).encode("utf-8")
        self._request("PUT", f"/{bucket}", query="lifecycle=", body=body, content_md5=True)

    def get_bucket_lifecycle_ids(self, bucket):
        _, data = self._request("GET", f"/{bucket}", query="lifecycle=")
        root = ET.fromstring(data)
        return [el.text for el in root.iter() if _strip_ns(el.tag) == "ID"]

    def delete_bucket_lifecycle(self, bucket):
        self._request("DELETE", f"/{bucket}", query="lifecycle=")

    def put_bucket_policy(self, bucket, policy_str):
        self._request("PUT", f"/{bucket}", query="policy=", body=policy_str.encode("utf-8"))

    def get_bucket_policy(self, bucket):
        _, data = self._request("GET", f"/{bucket}", query="policy=")
        return data.decode("utf-8")

    def put_public_access_block(self, bucket, block_public_policy=True):
        val = "true" if block_public_policy else "false"
        body = (
            '<PublicAccessBlockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            '<BlockPublicAcls>false</BlockPublicAcls>'
            '<IgnorePublicAcls>false</IgnorePublicAcls>'
            f'<BlockPublicPolicy>{val}</BlockPublicPolicy>'
            '<RestrictPublicBuckets>false</RestrictPublicBuckets>'
            '</PublicAccessBlockConfiguration>'
        ).encode("utf-8")
        self._request("PUT", f"/{bucket}", query="publicAccessBlock=", body=body, content_md5=True)

    def put_object_lock_configuration(self, bucket, mode="COMPLIANCE", days=1):
        body = (
            '<ObjectLockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            '<ObjectLockEnabled>Enabled</ObjectLockEnabled>'
            '<Rule><DefaultRetention>'
            f'<Mode>{mode}</Mode><Days>{days}</Days>'
            '</DefaultRetention></Rule></ObjectLockConfiguration>'
        ).encode("utf-8")
        self._request("PUT", f"/{bucket}", query="object-lock=", body=body, content_md5=True)

    def put_bucket_logging(self, bucket, target_bucket=None, target_prefix=""):
        if target_bucket:
            body = (
                '<BucketLoggingStatus xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                '<LoggingEnabled>'
                f'<TargetBucket>{target_bucket}</TargetBucket>'
                f'<TargetPrefix>{target_prefix}</TargetPrefix>'
                '</LoggingEnabled></BucketLoggingStatus>'
            ).encode("utf-8")
        else:
            body = (
                '<BucketLoggingStatus xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>'
            ).encode("utf-8")
        self._request("PUT", f"/{bucket}", query="logging=", body=body)

    def get_bucket_logging_target(self, bucket):
        _, data = self._request("GET", f"/{bucket}", query="logging=")
        root = ET.fromstring(data)
        for el in root.iter():
            if _strip_ns(el.tag) == "TargetBucket":
                return el.text
        return None


class BotoS3Wrapper:
    def __init__(self, endpoint_url, access_key, secret_key):
        self.endpoint_url = endpoint_url.rstrip("/")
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

    def put_bucket_versioning(self, bucket, status):
        try:
            self._cli.put_bucket_versioning(
                Bucket=bucket, VersioningConfiguration={"Status": status}
            )
        except BotoClientError as e:
            raise self._wrap_err(e)

    def get_bucket_versioning(self, bucket):
        try:
            resp = self._cli.get_bucket_versioning(Bucket=bucket)
            return resp.get("Status")
        except BotoClientError as e:
            raise self._wrap_err(e)

    def put_bucket_cors(self, bucket, origin):
        try:
            self._cli.put_bucket_cors(
                Bucket=bucket,
                CORSConfiguration={
                    "CORSRules": [{
                        "AllowedOrigins": [origin],
                        "AllowedMethods": ["GET"],
                    }]
                },
            )
        except BotoClientError as e:
            raise self._wrap_err(e)

    def get_bucket_cors_origins(self, bucket):
        try:
            resp = self._cli.get_bucket_cors(Bucket=bucket)
            origins = []
            for rule in resp.get("CORSRules", []):
                origins.extend(rule.get("AllowedOrigins", []))
            return origins
        except BotoClientError as e:
            raise self._wrap_err(e)

    def put_bucket_lifecycle(self, bucket, rule_id, prefix, days):
        try:
            self._cli.put_bucket_lifecycle_configuration(
                Bucket=bucket,
                LifecycleConfiguration={
                    "Rules": [{
                        "ID": rule_id,
                        "Filter": {"Prefix": prefix},
                        "Status": "Enabled",
                        "Expiration": {"Days": days},
                    }]
                },
            )
        except BotoClientError as e:
            raise self._wrap_err(e)

    def get_bucket_lifecycle_ids(self, bucket):
        try:
            resp = self._cli.get_bucket_lifecycle_configuration(Bucket=bucket)
            return [r["ID"] for r in resp.get("Rules", [])]
        except BotoClientError as e:
            raise self._wrap_err(e)

    def delete_bucket_lifecycle(self, bucket):
        try:
            self._cli.delete_bucket_lifecycle(Bucket=bucket)
        except BotoClientError as e:
            raise self._wrap_err(e)

    def put_bucket_policy(self, bucket, policy_str):
        try:
            self._cli.put_bucket_policy(Bucket=bucket, Policy=policy_str)
        except BotoClientError as e:
            raise self._wrap_err(e)

    def get_bucket_policy(self, bucket):
        try:
            resp = self._cli.get_bucket_policy(Bucket=bucket)
            return resp["Policy"]
        except BotoClientError as e:
            raise self._wrap_err(e)

    def put_public_access_block(self, bucket, block_public_policy=True):
        try:
            self._cli.put_public_access_block(
                Bucket=bucket,
                PublicAccessBlockConfiguration={
                    "BlockPublicAcls": False,
                    "IgnorePublicAcls": False,
                    "BlockPublicPolicy": block_public_policy,
                    "RestrictPublicBuckets": False,
                },
            )
        except BotoClientError as e:
            raise self._wrap_err(e)

    def put_object_lock_configuration(self, bucket, mode="COMPLIANCE", days=1):
        try:
            self._cli.put_object_lock_configuration(
                Bucket=bucket,
                ObjectLockConfiguration={
                    "ObjectLockEnabled": "Enabled",
                    "Rule": {
                        "DefaultRetention": {"Mode": mode, "Days": days}
                    },
                },
            )
        except BotoClientError as e:
            raise self._wrap_err(e)

    def put_bucket_logging(self, bucket, target_bucket=None, target_prefix=""):
        try:
            if target_bucket:
                status = {
                    "LoggingEnabled": {
                        "TargetBucket": target_bucket,
                        "TargetPrefix": target_prefix,
                    }
                }
            else:
                status = {}
            self._cli.put_bucket_logging(Bucket=bucket, BucketLoggingStatus=status)
        except BotoClientError as e:
            raise self._wrap_err(e)

    def get_bucket_logging_target(self, bucket):
        try:
            resp = self._cli.get_bucket_logging(Bucket=bucket)
            le = resp.get("LoggingEnabled")
            return le.get("TargetBucket") if le else None
        except BotoClientError as e:
            raise self._wrap_err(e)


def make_s3_client(access_key, secret_key):
    if HAS_BOTO3:
        return BotoS3Wrapper(RGW_URL, access_key, secret_key)
    return StdlibS3Client(RGW_URL, access_key, secret_key)


# ---- Cluster / RADOS Introspection Helpers ----

def get_zone_pools():
    proc = rgw_admin(["zone", "get"], check=False)
    if proc.returncode != 0:
        return "default.rgw.control", "default.rgw.meta", "root", "default.rgw.buckets.index"
    info = json.loads(proc.stdout)
    control_pool = info.get("control_pool", "default.rgw.control")
    domain_root = info.get("domain_root", "default.rgw.meta:root")
    if ":" in domain_root:
        dr_pool, dr_ns = domain_root.split(":", 1)
    else:
        dr_pool, dr_ns = domain_root, ""
    index_pool = "default.rgw.buckets.index"
    for pp in info.get("placement_pools", []):
        if pp.get("key") == "default-placement":
            ip = pp.get("val", {}).get("index_pool")
            if ip:
                index_pool = ip
            break
    return control_pool, dr_pool, dr_ns, index_pool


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


def rados_get_omap_val_bytes(pool, oid, key):
    with tempfile.NamedTemporaryFile(delete=False) as tf:
        tmp_path = tf.name
    try:
        proc = rados_cmd(["-p", pool, "getomapval", oid, key, tmp_path], check=False)
        if proc.returncode != 0:
            return None
        with open(tmp_path, "rb") as f:
            return f.read()
    finally:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass


def read_percolator_latest_value(pool, oid, logical_key, all_omap_keys=None):
    """
    Decode the latest committed Percolator MVCC value for `logical_key` from
    `oid` (skipping WRITE_ROLLBACK records). Returns `(is_live, bytes_or_None)`.
    """
    if all_omap_keys is None:
        proc = rados_cmd(["-p", pool, "listomapkeys", oid], check=False)
        if proc.returncode != 0:
            return False, None
        all_omap_keys = [k.strip() for k in proc.stdout.splitlines() if k.strip()]

    w_prefix = f"W:{len(logical_key):08x}:{logical_key}:"
    w_keys = sorted(k for k in all_omap_keys if k.startswith(w_prefix))
    for wk in w_keys:
        raw = rados_get_omap_val_bytes(pool, oid, wk)
        if not raw or len(raw) < 21:
            continue
        # cls::percolator::WriteRecord: envelope(1,1) = 6 bytes, then
        # u8 write_type, u64 start_ts, u8 overlapped_rollback, u8 has_short_value,
        # u32 short_value_len, bytes short_value
        write_type = raw[6]
        if write_type == 3:  # WRITE_ROLLBACK
            continue
        if write_type == 2:  # WRITE_DELETE
            return False, None
        if write_type == 1:  # WRITE_PUT
            start_ts = struct.unpack_from("<Q", raw, 7)[0]
            has_short = raw[16]
            short_len = struct.unpack_from("<I", raw, 17)[0]
            if has_short:
                return True, raw[21 : 21 + short_len]
            inv_ts = (~start_ts) & 0xFFFFFFFFFFFFFFFF
            d_key = f"D:{len(logical_key):08x}:{logical_key}:{inv_ts:016x}"
            return True, rados_get_omap_val_bytes(pool, oid, d_key)
    return False, None


def inspect_percolator_logsources(pool, log_bucket_id):
    """
    Return `(count, live_source_keys_set)` decoded directly from
    `perc.bucket.logsources.<log_bucket_id>`.
    """
    oid = f"perc.bucket.logsources.{log_bucket_id}"
    proc = rados_cmd(["-p", pool, "listomapkeys", oid], check=False)
    if proc.returncode != 0:
        return None, set()
    all_keys = [k.strip() for k in proc.stdout.splitlines() if k.strip()]

    cnt_live, cnt_bytes = read_percolator_latest_value(pool, oid, "meta:count", all_keys)
    count = struct.unpack_from("<Q", cnt_bytes, 0)[0] if (cnt_live and cnt_bytes and len(cnt_bytes) >= 8) else 0

    live_sources = set()
    for k in all_keys:
        if not k.startswith("K:src:"):
            continue
        logical_key = k[2:]  # strip "K:"
        is_live, _ = read_percolator_latest_value(pool, oid, logical_key, all_keys)
        if is_live:
            live_sources.add(logical_key[4:])  # strip "src:"
    return count, live_sources


def assert_no_dangling_percolator_locks(pool, oid_prefixes=("perc.bucket.", "perc.acct.buckets.")):
    """Verify zero leftover Percolator L:* lock keys on bucket metadata objects."""
    if not pool:
        return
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


def get_bucket_layout(bucket_name):
    proc = rgw_admin(["bucket", "layout", f"--bucket={bucket_name}"], check=False)
    if proc.returncode != 0:
        return None
    return json.loads(proc.stdout)


def make_user_policy(uid, bucket_name, action="s3:GetObject"):
    return json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Sid": "AllowUser",
            "Effect": "Allow",
            "Principal": {"AWS": f"arn:aws:iam:::user/{uid}"},
            "Action": action,
            "Resource": [f"arn:aws:s3:::{bucket_name}", f"arn:aws:s3:::{bucket_name}/*"],
        }],
    })


def make_public_policy(bucket_name):
    return json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Sid": "PublicRead",
            "Effect": "Allow",
            "Principal": "*",
            "Action": "s3:GetObject",
            "Resource": f"arn:aws:s3:::{bucket_name}/*",
        }],
    })


def make_logging_target_policy(log_bucket_name):
    return json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Sid": "S3ServerAccessLogsPolicy",
            "Effect": "Allow",
            "Principal": {"Service": "logging.s3.amazonaws.com"},
            "Action": "s3:PutObject",
            "Resource": f"arn:aws:s3:::{log_bucket_name}/*",
        }],
    })


# ---- Test 1: Concurrent Bucket Config Mutations (#74538, #73800, #73967, #74613) ----

def test_concurrent_bucket_config_mutations(uid_a, cli_a, control_pool, dr_pool, run_tag):
    print("[TEST 1a] Concurrent PutBucketVersioning + PutBucketLifecycle + PutBucketCors + PutBucketPolicy...")
    for rnd in range(5):
        bucket = f"perc-cfg-{rnd}-{run_tag}"
        cleanup_bucket(bucket)
        cli_a.create_bucket(bucket)

        origin = f"https://cfg-{rnd}-{run_tag}.example.com"
        rule_id = f"lc-rule-{rnd}-{run_tag}"
        policy_str = make_user_policy(uid_a, bucket)

        barrier = threading.Barrier(4)
        errors = []
        err_lock = threading.Lock()

        def run_op(label, fn):
            w_cli = make_s3_client(cli_a.access_key, cli_a.secret_key)
            barrier.wait()
            try:
                fn(w_cli)
            except Exception as e:
                with err_lock:
                    errors.append((label, repr(e)))

        threads = [
            threading.Thread(target=run_op, args=("versioning", lambda c: c.put_bucket_versioning(bucket, "Enabled"))),
            threading.Thread(target=run_op, args=("lifecycle", lambda c: c.put_bucket_lifecycle(bucket, rule_id, "logs/", 30))),
            threading.Thread(target=run_op, args=("cors", lambda c: c.put_bucket_cors(bucket, origin))),
            threading.Thread(target=run_op, args=("policy", lambda c: c.put_bucket_policy(bucket, policy_str))),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"Round {rnd} concurrent config errors: {errors}"

        # Verify ALL FOUR configurations survived with ZERO lost updates!
        ver_status = cli_a.get_bucket_versioning(bucket)
        assert ver_status == "Enabled", f"Round {rnd}: lost versioning update (got {ver_status})"

        lc_ids = cli_a.get_bucket_lifecycle_ids(bucket)
        assert rule_id in lc_ids, f"Round {rnd}: lost lifecycle rule {rule_id} (got {lc_ids})"

        cors_origins = cli_a.get_bucket_cors_origins(bucket)
        assert origin in cors_origins, f"Round {rnd}: lost CORS origin {origin} (got {cors_origins})"

        got_policy = json.loads(cli_a.get_bucket_policy(bucket))
        assert got_policy == json.loads(policy_str), (
            f"Round {rnd}: lost or corrupted bucket policy: {got_policy}"
        )

        # Also race DeleteBucketLifecycle vs PutBucketCors (#73967)
        origin2 = f"https://cfg-postdel-{rnd}-{run_tag}.example.com"
        b2 = threading.Barrier(2)
        del_errors = []

        def run_del_race(label, fn):
            w_cli = make_s3_client(cli_a.access_key, cli_a.secret_key)
            b2.wait()
            try:
                fn(w_cli)
            except Exception as e:
                with err_lock:
                    del_errors.append((label, repr(e)))

        t_del = threading.Thread(target=run_del_race, args=("del_lc", lambda c: c.delete_bucket_lifecycle(bucket)))
        t_cors = threading.Thread(target=run_del_race, args=("put_cors2", lambda c: c.put_bucket_cors(bucket, origin2)))
        t_del.start()
        t_cors.start()
        t_del.join()
        t_cors.join()

        assert not del_errors, f"Round {rnd} DeleteLC vs PutCORS errors: {del_errors}"
        assert origin2 in cli_a.get_bucket_cors_origins(bucket), (
            f"Round {rnd}: PutBucketCors lost during concurrent DeleteBucketLifecycle!"
        )
        assert json.loads(cli_a.get_bucket_policy(bucket)) == json.loads(policy_str), (
            f"Round {rnd}: Bucket policy lost during concurrent DeleteLC + PutCORS!"
        )
        cleanup_bucket(bucket)

    print("[TEST 1b] Slow-body PutBucketPolicy vs PutPublicAccessBlock (BlockPublicPolicy, #74538)...")
    pab_bucket = f"perc-pab-{run_tag}"
    cleanup_bucket(pab_bucket)
    cli_a.create_bucket(pab_bucket)

    pub_policy = make_public_policy(pab_bucket)
    send_pol = held_body_request(
        RGW_URL, cli_a.access_key, cli_a.secret_key,
        "PUT", pab_bucket, "policy", pub_policy.encode("utf-8"),
    )
    cli_a.put_public_access_block(pab_bucket, block_public_policy=True)
    status, code = send_pol()
    assert status == 403 and code == "AccessDenied", (
        f"Expected 403 AccessDenied for raced public policy, got status={status} code={code}"
    )
    try:
        cli_a.get_bucket_policy(pab_bucket)
        raise AssertionError("Public policy must NOT have been applied when BlockPublicPolicy was set!")
    except S3Error as e:
        assert e.status == 404 and e.code in ("NoSuchBucketPolicy", "404"), f"Unexpected error: {e}"
    cleanup_bucket(pab_bucket)

    print("[TEST 1c] Slow-body PutBucketVersioning(Suspended) vs PutObjectLockConfiguration (#74613)...")
    olock_bucket = f"perc-olock-{run_tag}"
    cleanup_bucket(olock_bucket)
    cli_a.create_bucket(olock_bucket)
    cli_a.put_bucket_versioning(olock_bucket, "Enabled")

    suspend_body = (
        '<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        '<Status>Suspended</Status></VersioningConfiguration>'
    ).encode("utf-8")
    send_ver = held_body_request(
        RGW_URL, cli_a.access_key, cli_a.secret_key,
        "PUT", olock_bucket, "versioning", suspend_body,
    )
    cli_a.put_object_lock_configuration(olock_bucket, mode="COMPLIANCE", days=1)
    status, code = send_ver()
    assert status == 409 and code == "InvalidBucketState", (
        f"Expected 409 InvalidBucketState suspending versioning on ObjectLock bucket, got {status} {code}"
    )
    assert cli_a.get_bucket_versioning(olock_bucket) == "Enabled", (
        "ObjectLock bucket must remain versioning Enabled!"
    )
    cleanup_bucket(olock_bucket)

    perc_pool = discover_percolator_pool(control_pool, dr_pool)
    assert_no_dangling_percolator_locks(perc_pool)
    print("  [PASS] Concurrent bucket config mutations, BlockPublicPolicy, and ObjectLock races verified.")


# ---- Test 2: Delete + Recreate Same Bucket Name During Config Update (#74615) ----

def test_delete_recreate_no_cross_rebind(uid_a, cli_a, uid_b, cli_b,
                                         control_pool, dr_pool, run_tag):
    print("[TEST 2a] Slow-body PutBucketPolicy during Delete + Cross-Owner Recreate (#74615)...")
    bucket = f"perc-rebind-pol-{run_tag}"
    cleanup_bucket(bucket)
    cli_a.create_bucket(bucket)

    full_policy = make_user_policy(uid_a, bucket, action="s3:*")
    send_pol = held_body_request(
        RGW_URL, cli_a.access_key, cli_a.secret_key,
        "PUT", bucket, "policy", full_policy.encode("utf-8"),
    )

    # Delete user A's bucket and recreate with the exact same name under user B
    cli_a.delete_bucket(bucket)
    cli_b.create_bucket(bucket)
    cli_b.put_object(bucket, "secret.txt", b"user-b-private-data")

    status, code = send_pol()
    assert status == 404 and code == "NoSuchBucket", (
        f"CROSS-REBIND BUG (#74615): expected 404 NoSuchBucket, got status={status} code={code}"
    )

    # User B's recreated bucket must NOT have user A's policy
    try:
        cli_b.get_bucket_policy(bucket)
        raise AssertionError("CROSS-REBIND BUG: User A's policy landed on User B's bucket!")
    except S3Error as e:
        assert e.status == 404 and e.code in ("NoSuchBucketPolicy", "404"), f"Unexpected error: {e}"

    # User A must NOT be able to read User B's object
    try:
        cli_a.get_object(bucket, "secret.txt")
        raise AssertionError("SECURITY VIOLATION: User A accessed User B's object!")
    except S3Error as e:
        assert e.status == 403, f"Expected 403 AccessDenied for User A, got {e}"
    cleanup_bucket(bucket)

    print("[TEST 2b] Slow-body PutBucketCors & PutBucketVersioning during Delete + Recreate (#74615)...")
    bucket2 = f"perc-rebind-cfg-{run_tag}"
    cleanup_bucket(bucket2)
    cli_a.create_bucket(bucket2)

    cors_body = (
        '<CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        '<CORSRule><AllowedOrigin>https://attacker.example</AllowedOrigin>'
        '<AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>'
    ).encode("utf-8")
    ver_body = (
        '<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        '<Status>Enabled</Status></VersioningConfiguration>'
    ).encode("utf-8")

    send_cors = held_body_request(
        RGW_URL, cli_a.access_key, cli_a.secret_key,
        "PUT", bucket2, "cors", cors_body, content_md5=True,
    )
    send_ver = held_body_request(
        RGW_URL, cli_a.access_key, cli_a.secret_key,
        "PUT", bucket2, "versioning", ver_body,
    )

    cli_a.delete_bucket(bucket2)
    cli_b.create_bucket(bucket2)

    st_cors, code_cors = send_cors()
    st_ver, code_ver = send_ver()
    assert st_cors == 404 and code_cors == "NoSuchBucket", (
        f"PutBucketCors cross-rebind: expected 404 NoSuchBucket, got {st_cors} {code_cors}"
    )
    assert st_ver == 404 and code_ver == "NoSuchBucket", (
        f"PutBucketVersioning cross-rebind: expected 404 NoSuchBucket, got {st_ver} {code_ver}"
    )

    try:
        cli_b.get_bucket_cors_origins(bucket2)
        raise AssertionError("User A's CORS leaked onto User B's recreated bucket!")
    except S3Error as e:
        assert e.status == 404, f"Expected 404 NoSuchCORSConfiguration, got {e}"

    assert cli_b.get_bucket_versioning(bucket2) != "Enabled", (
        "User A's versioning leaked onto User B's recreated bucket!"
    )

    cleanup_bucket(bucket2)
    perc_pool = discover_percolator_pool(control_pool, dr_pool)
    assert_no_dangling_percolator_locks(perc_pool)
    print("  [PASS] Delete + recreate cross-rebind protection verified.")


# ---- Test 3: Reshard Monotonic next_gen (#74686) + Mid-Reshard Delete Cleanup (#73997) ----

def test_reshard_next_gen_and_delete_cleanup(uid_a, cli_a, control_pool,
                                             dr_pool, dr_ns, index_pool, run_tag):
    print("[TEST 3a] Reshard monotonic next_gen: reverted generation is never reused (#74686)...")
    bucket = f"perc-nextgen-{run_tag}"
    cleanup_bucket(bucket)
    cli_a.create_bucket(bucket)

    expected = {}
    for i in range(12):
        k = f"ng-obj-{i:02d}"
        v = f"nextgen-payload-{i}-{run_tag}".encode("utf-8")
        cli_a.put_object(bucket, k, v)
        expected[k] = v

    stats0 = get_bucket_stats(bucket)
    layout0 = get_bucket_layout(bucket)
    assert stats0 is not None and layout0 is not None
    bucket_id = stats0["id"]
    init_shards = int(stats0.get("num_shards") or 1)
    gen0 = int(layout0["layout"]["current_index"]["gen"])
    target1 = max(4, init_shards + 4)
    target2 = target1 + 4
    print(f"  initial: bucket={bucket} id={bucket_id} gen={gen0} shards={init_shards}")

    # Inject a failure during do_reshard AFTER init_target_layout has allocated
    # target gen (gen0 + 1), forcing cancel_reshard -> revert_target_layout.
    fail_proc = rgw_admin(
        [
            "--inject-error-at=do_reshard",
            "--inject-error-code=5",
            "bucket", "reshard",
            f"--bucket={bucket}",
            f"--num-shards={target1}",
        ],
        check=False,
    )
    assert fail_proc.returncode != 0, (
        f"Expected injected reshard failure, but succeeded: {fail_proc.stdout}"
    )

    layout_rev = get_bucket_layout(bucket)
    assert layout_rev is not None
    assert layout_rev["layout"]["resharding"] == "None", (
        f"Bucket stuck resharding after revert: {layout_rev}"
    )
    assert int(layout_rev["layout"]["current_index"]["gen"]) == gen0, (
        f"Unexpected current_index.gen after revert: {layout_rev}"
    )
    assert not layout_rev["layout"].get("target_index"), (
        f"Stale target_index remained after revert: {layout_rev}"
    )

    # Verify reverted target gen (gen0 + 1) shards were cleaned up
    reverted_gen = gen0 + 1
    leftover_rev = [
        o for o in list_pool_oids(index_pool)
        if o.startswith(f".dir.{bucket_id}.{reverted_gen}.")
    ]
    assert not leftover_rev, f"Orphaned shards left after revert: {leftover_rev}"

    # Now run a successful reshard: under Percolator next_gen MUST skip reverted_gen!
    rgw_admin(["bucket", "reshard", f"--bucket={bucket}", f"--num-shards={target1}"])
    layout1 = get_bucket_layout(bucket)
    stats1 = get_bucket_stats(bucket)
    assert layout1 is not None and stats1 is not None
    gen1 = int(layout1["layout"]["current_index"]["gen"])
    print(f"  post-revert reshard committed gen={gen1} (reverted gen was {reverted_gen})")
    assert stats1["num_shards"] == target1
    if percolator_enabled():
        assert gen1 >= reverted_gen + 1, (
            f"ABA BUG (#74686): reshard reused reverted gen={reverted_gen}! "
            f"Got gen1={gen1}, expected >= {reverted_gen + 1}"
        )

    # Second revert + reshard cycle to verify repeated monotonicity
    fail_proc2 = rgw_admin(
        [
            "--inject-error-at=do_reshard",
            "--inject-error-code=5",
            "bucket", "reshard",
            f"--bucket={bucket}",
            f"--num-shards={target2}",
        ],
        check=False,
    )
    assert fail_proc2.returncode != 0
    rgw_admin(["bucket", "reshard", f"--bucket={bucket}", f"--num-shards={target2}"])
    layout2 = get_bucket_layout(bucket)
    stats2 = get_bucket_stats(bucket)
    assert layout2 is not None and stats2 is not None
    gen2 = int(layout2["layout"]["current_index"]["gen"])
    print(f"  second post-revert reshard committed gen={gen2} (skipped gen {gen1 + 1})")
    assert stats2["num_shards"] == target2
    if percolator_enabled():
        assert gen2 >= gen1 + 2, (
            f"ABA BUG (#74686): second reshard reused reverted gen={gen1 + 1}! Got gen2={gen2}"
        )

    # Verify all objects survived intact across both reverts and reshards
    listed = set(cli_a.list_objects(bucket))
    assert listed == set(expected.keys()), f"Object listing mismatch: {listed} vs {expected.keys()}"
    for k, v in expected.items():
        assert cli_a.get_object(bucket, k) == v, f"Payload mismatch for {k}"
    cleanup_bucket(bucket)

    print("[TEST 3b] Mid-reshard bucket delete cleans up orphaned target shards without resurrection (#73997)...")
    for stage in ("set_target_layout", "do_reshard", "commit_target_layout"):
        dbucket = f"perc-mdel-{stage[:6].replace('_', '-')}-{run_tag}"
        cleanup_bucket(dbucket)
        cli_a.create_bucket(dbucket)
        dstats = get_bucket_stats(dbucket)
        assert dstats is not None
        dbid = dstats["id"]
        dtarget = max(4, int(dstats.get("num_shards") or 1) + 4)

        init_dir_oids = set(
            o for o in list_pool_oids(index_pool)
            if o.startswith(f".dir.{dbid}")
        )

        proc = rgw_admin_popen([
            f"--inject-delay-at={stage}",
            "--inject-delay-ms=2500",
            "bucket", "reshard",
            f"--bucket={dbucket}",
            f"--num-shards={dtarget}",
        ])

        # Wait until target index shards exist (or reshard enters active state)
        deadline = time.time() + 20.0
        saw_target = False
        while time.time() < deadline and proc.poll() is None:
            cur_dir_oids = set(
                o for o in list_pool_oids(index_pool)
                if o.startswith(f".dir.{dbid}")
            )
            if cur_dir_oids - init_dir_oids:
                saw_target = True
                break
            if stage != "set_target_layout":
                lay = get_bucket_layout(dbucket)
                if lay and lay["layout"]["resharding"] in ("InLogrecord", "InProgress"):
                    saw_target = True
                    break
            time.sleep(0.05)

        assert saw_target, f"Reshard did not create target shards before delay at {stage}"
        # Delete the bucket while reshard is paused with target shards in place!
        cli_a.delete_bucket(dbucket)

        out, err = proc.communicate(timeout=60)
        print(f"  mid-reshard delete at {stage}: reshard rc={proc.returncode}")
        assert proc.returncode != 0, (
            f"Reshard unexpectedly succeeded after bucket delete at {stage}! out={out} err={err}"
        )

        # Verify NO resurrection in bucket stats, ListBuckets, or legacy meta pool
        assert get_bucket_stats(dbucket) is None, (
            f"RESURRECTION at {stage}: {dbucket} still in bucket stats!"
        )
        assert dbucket not in cli_a.list_buckets(), (
            f"RESURRECTION at {stage}: {dbucket} still in ListBuckets!"
        )
        root_oids = list_pool_oids(dr_pool, dr_ns)
        leftover_meta = [
            o for o in root_oids
            if o == dbucket or o.startswith(f".bucket.meta.{dbucket}:")
        ]
        assert not leftover_meta, (
            f"Resurrected legacy meta oids after delete at {stage}: {leftover_meta}"
        )

        # Verify ZERO orphaned target (or current) index shards left in index_pool (#73997)
        leftover_shards = [
            o for o in list_pool_oids(index_pool)
            if o.startswith(f".dir.{dbid}")
        ]
        assert not leftover_shards, (
            f"ORPHANED SHARDS (#73997) after mid-reshard delete at {stage}: {leftover_shards}"
        )

    perc_pool = discover_percolator_pool(control_pool, dr_pool)
    assert_no_dangling_percolator_locks(perc_pool)
    print("  [PASS] Monotonic reshard next_gen (#74686) and mid-reshard delete cleanup (#73997) verified.")


# ---- Test 4: Concurrent Bucket Logging Source Registration & Atomic Cap (#74846) ----

def test_bucket_logging_sources_and_cap(uid_a, cli_a, control_pool, dr_pool, run_tag):
    print("[TEST 4a] Concurrent bucket logging source registration (zero lost sources, #74846)...")
    log_bucket = f"perc-log-dst-{run_tag}"
    cleanup_bucket(log_bucket)
    cli_a.create_bucket(log_bucket)
    cli_a.put_bucket_policy(log_bucket, make_logging_target_policy(log_bucket))

    log_stats = get_bucket_stats(log_bucket)
    assert log_stats is not None
    log_bucket_id = log_stats["id"]

    n_sources = 8
    src_buckets = []
    expected_keys = {}
    for i in range(n_sources):
        sb = f"perc-log-src-{i}-{run_tag}"
        cleanup_bucket(sb)
        cli_a.create_bucket(sb)
        sstats = get_bucket_stats(sb)
        assert sstats is not None
        src_buckets.append(sb)
        expected_keys[sb] = f"{sb}:{sstats['id']}"

    barrier = threading.Barrier(n_sources)
    reg_errors = []
    err_lock = threading.Lock()

    def register_source(idx, sb):
        w_cli = make_s3_client(cli_a.access_key, cli_a.secret_key)
        barrier.wait()
        try:
            w_cli.put_bucket_logging(sb, target_bucket=log_bucket, target_prefix=f"src-{idx}/")
        except Exception as e:
            with err_lock:
                reg_errors.append((sb, repr(e)))

    threads = [
        threading.Thread(target=register_source, args=(i, sb))
        for i, sb in enumerate(src_buckets)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not reg_errors, f"Concurrent PutBucketLogging errors: {reg_errors}"
    for sb in src_buckets:
        assert cli_a.get_bucket_logging_target(sb) == log_bucket, (
            f"Logging config missing on {sb}"
        )

    perc_pool = discover_percolator_pool(control_pool, dr_pool)
    if percolator_enabled():
        cnt, live = inspect_percolator_logsources(perc_pool, log_bucket_id)
        print(f"  after {n_sources}-way concurrent register: meta:count={cnt}, live={len(live)}")
        assert cnt == n_sources, (
            f"Lost source count in perc.bucket.logsources.{log_bucket_id}: expected {n_sources}, got {cnt}"
        )
        assert live == set(expected_keys.values()), (
            f"Lost source keys: missing={set(expected_keys.values()) - live}"
        )

        # Concurrently disable logging on half the sources and verify exact decrement
        disable_n = n_sources // 2
        b_dis = threading.Barrier(disable_n)
        dis_errors = []

        def disable_source(sb):
            w_cli = make_s3_client(cli_a.access_key, cli_a.secret_key)
            b_dis.wait()
            try:
                w_cli.put_bucket_logging(sb, target_bucket=None)
            except Exception as e:
                with err_lock:
                    dis_errors.append((sb, repr(e)))

        dthreads = [
            threading.Thread(target=disable_source, args=(sb,))
            for sb in src_buckets[:disable_n]
        ]
        for t in dthreads:
            t.start()
        for t in dthreads:
            t.join()

        assert not dis_errors, f"Concurrent disable PutBucketLogging errors: {dis_errors}"
        cnt2, live2 = inspect_percolator_logsources(perc_pool, log_bucket_id)
        expected_remaining = {expected_keys[sb] for sb in src_buckets[disable_n:]}
        print(f"  after {disable_n}-way concurrent disable: meta:count={cnt2}, live={len(live2)}")
        assert cnt2 == n_sources - disable_n, (
            f"Expected meta:count={n_sources - disable_n} after disable, got {cnt2}"
        )
        assert live2 == expected_remaining, (
            f"Mismatch in remaining live sources: got {live2}, expected {expected_remaining}"
        )

    for sb in src_buckets:
        cleanup_bucket(sb)
    cleanup_bucket(log_bucket)

    print("[TEST 4b] Atomic logging source cap enforcement without write-skew (#74846)...")
    cap_limit = 3
    m_sources = 8
    cap_log = f"perc-log-cap-{run_tag}"
    cleanup_bucket(cap_log)
    cli_a.create_bucket(cap_log)
    cli_a.put_bucket_policy(cap_log, make_logging_target_policy(cap_log))
    cap_log_stats = get_bucket_stats(cap_log)
    assert cap_log_stats is not None
    cap_log_id = cap_log_stats["id"]

    cap_srcs = []
    cap_keys = {}
    for i in range(m_sources):
        sb = f"perc-log-capsrc-{i}-{run_tag}"
        cleanup_bucket(sb)
        cli_a.create_bucket(sb)
        sstats = get_bucket_stats(sb)
        assert sstats is not None
        cap_srcs.append(sb)
        cap_keys[sb] = f"{sb}:{sstats['id']}"
        cli_a.put_bucket_logging(sb, target_bucket=cap_log, target_prefix=f"cap-{i}/")

    if percolator_enabled():
        # Reset Percolator registry to clean empty state (count=0) and race
        # M concurrent radosgw-admin `bucket logging flush` calls with cap=3
        # to directly exercise atomic_update_bucket_logging_source() cap enforcement.
        rados_cmd(["-p", perc_pool, "rm", f"perc.bucket.logsources.{cap_log_id}"], check=False)

        cap_env = dict(os.environ)
        cap_env["RGW_BUCKET_LOGGING_MAX_SOURCE_BUCKETS"] = str(cap_limit)
        cap_barrier = threading.Barrier(m_sources)
        cap_results = {}
        cap_lock = threading.Lock()

        def race_cap_register(sb):
            cap_barrier.wait()
            proc = rgw_admin(
                ["bucket", "logging", "flush", f"--bucket={sb}"],
                check=False,
                env=cap_env,
            )
            with cap_lock:
                cap_results[sb] = (proc.returncode, proc.stderr)

        cthreads = [
            threading.Thread(target=race_cap_register, args=(sb,))
            for sb in cap_srcs
        ]
        for t in cthreads:
            t.start()
        for t in cthreads:
            t.join()

        cnt_cap, live_cap = inspect_percolator_logsources(perc_pool, cap_log_id)
        rejected = [
            sb for sb, (_, err) in cap_results.items()
            if "No space left on device" in err or "already has" in err
        ]
        print(
            f"  {m_sources}-way cap={cap_limit} race: meta:count={cnt_cap}, "
            f"live={len(live_cap)}, rejected={len(rejected)}"
        )
        assert cnt_cap == cap_limit, (
            f"WRITE-SKEW DETECTED (#74846): expected meta:count=={cap_limit}, got {cnt_cap}"
        )
        assert len(live_cap) == cap_limit, (
            f"WRITE-SKEW DETECTED (#74846): expected {cap_limit} live sources, got {len(live_cap)}: {live_cap}"
        )
        assert len(rejected) == m_sources - cap_limit, (
            f"Expected {m_sources - cap_limit} -ENOSPC rejections, got {len(rejected)}: {cap_results}"
        )

        # Idempotent re-add of an admitted source must succeed even at cap!
        admitted_sb = next(sb for sb in cap_srcs if cap_keys[sb] in live_cap)
        rejected_sb = next(sb for sb in cap_srcs if cap_keys[sb] not in live_cap)

        idem_proc = rgw_admin(
            ["bucket", "logging", "flush", f"--bucket={admitted_sb}"],
            check=False,
            env=cap_env,
        )
        assert "No space left on device" not in idem_proc.stderr, (
            f"Re-adding already-admitted source {admitted_sb} failed at cap: {idem_proc.stderr}"
        )

        # Adding an unadmitted source at cap must fail with -ENOSPC!
        over_proc = rgw_admin(
            ["bucket", "logging", "flush", f"--bucket={rejected_sb}"],
            check=False,
            env=cap_env,
        )
        assert "No space left on device" in over_proc.stderr or "already has" in over_proc.stderr, (
            f"Expected -ENOSPC for over-cap source {rejected_sb}, got stderr: {over_proc.stderr}"
        )

        cnt_final, live_final = inspect_percolator_logsources(perc_pool, cap_log_id)
        assert cnt_final == cap_limit and live_final == live_cap, (
            f"Registry mutated unexpectedly after idempotent/over-cap checks: "
            f"count={cnt_final}, live={live_final}"
        )

    for sb in cap_srcs:
        cleanup_bucket(sb)
    cleanup_bucket(cap_log)
    assert_no_dangling_percolator_locks(perc_pool)
    print("  [PASS] Concurrent bucket logging source registry & atomic cap enforcement verified.")


def main():
    run_tag = uuid.uuid4().hex[:8]
    print(f"=== RGW Percolator Bucket Config, Reshard & Logging Workunit (tag={run_tag}, "
          f"boto3={HAS_BOTO3}, percolator_enabled={percolator_enabled()}) ===")

    control_pool, dr_pool, dr_ns, index_pool = get_zone_pools()
    print(f"  RGW_URL={RGW_URL} control_pool={control_pool} "
          f"domain_root={dr_pool}:{dr_ns} index_pool={index_pool}")

    env_ak = os.environ.get("AWS_ACCESS_KEY_ID", "")
    env_sk = os.environ.get("AWS_SECRET_ACCESS_KEY", "")
    if env_ak and env_sk:
        uid_a, ak_a, sk_a = ensure_test_user("perc-cfg-user-a", "Perc Config User A", env_ak, env_sk)
    else:
        uid_a, ak_a, sk_a = ensure_test_user("perc-cfg-user-a", "Perc Config User A")
    uid_b, ak_b, sk_b = ensure_test_user("perc-cfg-user-b", "Perc Config User B")

    cli_a = make_s3_client(ak_a, sk_a)
    cli_b = make_s3_client(ak_b, sk_b)

    test_concurrent_bucket_config_mutations(uid_a, cli_a, control_pool, dr_pool, run_tag)
    test_delete_recreate_no_cross_rebind(uid_a, cli_a, uid_b, cli_b,
                                         control_pool, dr_pool, run_tag)
    test_reshard_next_gen_and_delete_cleanup(uid_a, cli_a, control_pool,
                                             dr_pool, dr_ns, index_pool, run_tag)
    test_bucket_logging_sources_and_cap(uid_a, cli_a, control_pool, dr_pool, run_tag)

    print("=== ALL RGW PERCOLATOR BUCKET CONFIG, RESHARD & LOGGING TESTS PASSED ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())
