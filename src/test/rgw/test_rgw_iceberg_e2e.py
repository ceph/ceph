#!/usr/bin/env python3
"""
End-to-end integration test for RGW S3 Tables Control Plane + Apache Iceberg
REST Catalog + Vended STS Credentials + Concurrency + Flight Token against a
live Ceph + Percolator + TSO + RGW cluster.
"""

import concurrent.futures
import datetime
import hashlib
import hmac
import json
import os
import sys
import time
import urllib.parse
import requests


ENDPOINT = os.environ.get("RGW_ENDPOINT", "http://127.0.0.1:8000").rstrip("/")
ACCESS_KEY = os.environ["RGW_ACCESS_KEY"]
SECRET_KEY = os.environ["RGW_SECRET_KEY"]
REGION = os.environ.get("RGW_REGION", "us-east-1")


def _sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _sigv4_encode_path(path: str, double_encode: bool) -> str:
    # AWS SigV4: S3 does NOT double-encode path segments; non-S3 services
    # (s3tables, execute-api) DO double-encode already-percent-encoded segments.
    if double_encode:
        segs = path.split("/")
        return "/".join(urllib.parse.quote(seg, safe="-_.~") for seg in segs)
    return path


def sigv4_request(
    method: str,
    path: str,
    *,
    service: str = "s3tables",
    query: dict | None = None,
    body: bytes | str = b"",
    extra_headers: dict | None = None,
    access_key: str = ACCESS_KEY,
    secret_key: str = SECRET_KEY,
    session_token: str | None = None,
):
    if isinstance(body, str):
        body = body.encode("utf-8")

    parsed = urllib.parse.urlparse(ENDPOINT)
    host = parsed.netloc
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")

    payload_hash = hashlib.sha256(body).hexdigest()

    q_pairs = []
    if query:
        for k, v in query.items():
            q_pairs.append((
                urllib.parse.quote(str(k), safe="-_.~"),
                urllib.parse.quote(str(v), safe="-_.~"),
            ))
    q_pairs.sort()
    canonical_qs = "&".join(f"{k}={v}" for k, v in q_pairs)

    headers = {
        "host": host,
        "x-amz-date": amz_date,
        "x-amz-content-sha256": payload_hash,
    }
    if session_token:
        headers["x-amz-security-token"] = session_token
    if extra_headers:
        for k, v in extra_headers.items():
            headers[k.lower()] = v

    sorted_hdrs = sorted(headers.items())
    canonical_hdrs = "".join(f"{k}:{v.strip()}\n" for k, v in sorted_hdrs)
    signed_hdrs = ";".join(k for k, _ in sorted_hdrs)

    canonical_uri = _sigv4_encode_path(path, double_encode=(service != "s3"))
    canonical_req = "\n".join([
        method,
        canonical_uri,
        canonical_qs,
        canonical_hdrs,
        signed_hdrs,
        payload_hash,
    ])

    scope = f"{date_stamp}/{REGION}/{service}/aws4_request"
    sts = "\n".join([
        "AWS4-HMAC-SHA256",
        amz_date,
        scope,
        hashlib.sha256(canonical_req.encode("utf-8")).hexdigest(),
    ])

    k_date = _sign(("AWS4" + secret_key).encode("utf-8"), date_stamp)
    k_region = _sign(k_date, REGION)
    k_service = _sign(k_region, service)
    k_signing = _sign(k_service, "aws4_request")
    sig = hmac.new(k_signing, sts.encode("utf-8"), hashlib.sha256).hexdigest()

    auth = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
        f"SignedHeaders={signed_hdrs}, Signature={sig}"
    )

    send_headers = {k: v for k, v in headers.items() if k != "host"}
    send_headers["Authorization"] = auth

    url = f"{ENDPOINT}{path}"
    if canonical_qs:
        url = f"{url}?{canonical_qs}"
    return requests.request(method, url, headers=send_headers, data=body, timeout=30)


def assert_status(resp, expected, ctx=""):
    if resp.status_code != expected:
        raise AssertionError(
            f"{ctx}: expected HTTP {expected}, got {resp.status_code}: {resp.text}"
        )


def run_all():
    print("[1/9] Testing regular S3 bucket coexistence...")
    r = sigv4_request("PUT", "/regular-s3-bucket", service="s3")
    assert r.status_code in (200, 409), f"create regular bucket failed: {r.status_code} {r.text}"
    r = sigv4_request("PUT", "/regular-s3-bucket/iceberg/v1/config", service="s3", body=b"plain-s3-data")
    assert_status(r, 200, "PUT regular S3 object at /regular-s3-bucket/iceberg/v1/config")
    r = sigv4_request("GET", "/regular-s3-bucket/iceberg/v1/config", service="s3")
    assert_status(r, 200, "GET regular S3 object")
    assert r.content == b"plain-s3-data"

    print("[2/9] Testing S3 Tables Control Plane (Table Buckets, Namespaces, Tables, Policies)...")
    r = sigv4_request("PUT", "/buckets", service="s3tables", body=json.dumps({"name": "analytics"}))
    assert_status(r, 200, "CreateTableBucket")
    tb_arn = r.json()["arn"]
    tb_arn_enc = urllib.parse.quote(tb_arn, safe="")
    print(f"      Created Table Bucket ARN: {tb_arn}")

    r = sigv4_request("GET", "/buckets", service="s3tables")
    assert_status(r, 200, "ListTableBuckets")
    assert any(b["arn"] == tb_arn for b in r.json()["tableBuckets"])

    r = sigv4_request("GET", f"/buckets/{tb_arn_enc}", service="s3tables")
    assert_status(r, 200, "GetTableBucket")
    assert r.json()["name"] == "analytics"

    # Duplicate table bucket -> 409
    r = sigv4_request("PUT", "/buckets", service="s3tables", body=json.dumps({"name": "analytics"}))
    assert_status(r, 409, "Duplicate CreateTableBucket")
    assert r.headers.get("x-amzn-errortype") == "ConflictException"

    # Table bucket resource policy round-trip
    tb_policy = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": "*"},
            "Action": ["s3tables:GetTable"],
            "Resource": f"{tb_arn}/table/*",
            "Condition": {"StringEquals": {"s3tables:namespace": "sales"}},
        }],
    })
    r = sigv4_request("PUT", f"/buckets/{tb_arn_enc}/policy", service="s3tables",
                      body=json.dumps({"resourcePolicy": tb_policy}))
    assert_status(r, 200, "PutTableBucketPolicy")
    r = sigv4_request("GET", f"/buckets/{tb_arn_enc}/policy", service="s3tables")
    assert_status(r, 200, "GetTableBucketPolicy")
    assert "s3tables:namespace" in r.json()["resourcePolicy"]

    # Create namespaces via S3 Tables Control Plane
    r = sigv4_request("PUT", f"/namespaces/{tb_arn_enc}", service="s3tables",
                      body=json.dumps({"namespace": ["sales"]}))
    assert_status(r, 200, "CreateNamespace sales")

    r = sigv4_request("GET", f"/namespaces/{tb_arn_enc}/sales", service="s3tables")
    assert_status(r, 200, "GetNamespace sales")

    # Non-empty Table Bucket delete must fail with 409
    r = sigv4_request("DELETE", f"/buckets/{tb_arn_enc}", service="s3tables")
    assert_status(r, 409, "DeleteTableBucket non-empty")

    # Create table via S3 Tables Control Plane
    r = sigv4_request("PUT", f"/tables/{tb_arn_enc}/sales", service="s3tables",
                      body=json.dumps({
                          "name": "events",
                          "format": "ICEBERG",
                          "metadata": {
                              "iceberg": {
                                  "schema": {
                                      "fields": [
                                          {"name": "event_id", "type": "long", "required": True},
                                          {"name": "payload", "type": "string", "required": False},
                                      ]
                                  }
                              }
                          },
                      }))
    assert_status(r, 200, "CreateTable events")
    events_arn = r.json()["tableARN"]
    events_ver = r.json()["versionToken"]

    r = sigv4_request("GET", f"/tables/{tb_arn_enc}/sales/events", service="s3tables")
    assert_status(r, 200, "GetTable events")
    assert r.json()["tableARN"] == events_arn
    assert r.json()["versionToken"] == events_ver

    # Lookup by tableArn via /get-table (UUID reverse index)
    r = sigv4_request("GET", "/get-table", service="s3tables", query={"tableArn": events_arn})
    assert_status(r, 200, "GetTable by tableArn")
    assert r.json()["name"] == "events"

    # Non-empty namespace delete must fail with 409
    r = sigv4_request("DELETE", f"/namespaces/{tb_arn_enc}/sales", service="s3tables")
    assert_status(r, 409, "DeleteNamespace non-empty")

    # Live IAM non-root enforcement via Table Bucket resource policy (`s3tables:namespace` condition)
    reader_ak = os.environ.get("RGW_READER_ACCESS_KEY")
    reader_sk = os.environ.get("RGW_READER_SECRET_KEY")
    if reader_ak and reader_sk:
        print("      Verifying live IAM s3tables:namespace Table Bucket policy enforcement...")
        r = sigv4_request("PUT", f"/namespaces/{tb_arn_enc}", service="s3tables",
                          body=json.dumps({"namespace": ["private"]}))
        assert_status(r, 200, "CreateNamespace private")
        r = sigv4_request("PUT", f"/tables/{tb_arn_enc}/private", service="s3tables",
                          body=json.dumps({
                              "name": "secrets",
                              "format": "ICEBERG",
                              "metadata": {
                                  "iceberg": {
                                      "schema": {
                                          "fields": [{"name": "id", "type": "long", "required": True}]
                                      }
                                  }
                              },
                          }))
        assert_status(r, 200, "CreateTable private.secrets")

        # Reader (non-root, no identity policy) MUST be allowed GetTable in `sales` via bucket policy
        r = sigv4_request("GET", f"/tables/{tb_arn_enc}/sales/events", service="s3tables",
                          access_key=reader_ak, secret_key=reader_sk)
        assert_status(r, 200, "Non-root reader GetTable on sales (allowed by s3tables:namespace)")

        # Reader MUST be denied GetTable in `private` (namespace mismatch)
        r = sigv4_request("GET", f"/tables/{tb_arn_enc}/private/secrets", service="s3tables",
                          access_key=reader_ak, secret_key=reader_sk)
        assert_status(r, 403, "Non-root reader GetTable on private MUST be 403")

        # Reader MUST be denied DeleteTable in `sales` (action mismatch)
        r = sigv4_request("DELETE", f"/tables/{tb_arn_enc}/sales/events", service="s3tables",
                          access_key=reader_ak, secret_key=reader_sk)
        assert_status(r, 403, "Non-root reader DeleteTable on sales MUST be 403")

        # Cleanup `private`
        r = sigv4_request("DELETE", f"/tables/{tb_arn_enc}/private/secrets", service="s3tables")
        assert_status(r, 204, "DeleteTable private.secrets")
        r = sigv4_request("DELETE", f"/namespaces/{tb_arn_enc}/private", service="s3tables")
        assert_status(r, 204, "DeleteNamespace private")

    print("[3/9] Testing Iceberg REST Catalog (/iceberg/v1/config, namespaces, tables)...")
    # Test both s3tables and execute-api SigV4 signing names
    r = sigv4_request("GET", "/iceberg/v1/config", service="execute-api",
                      query={"warehouse": tb_arn})
    assert_status(r, 200, "GET /iceberg/v1/config (execute-api)")
    cfg = r.json()
    prefix = cfg["overrides"]["prefix"]
    assert urllib.parse.unquote(prefix) == tb_arn
    assert all("/views" not in ep for ep in cfg["endpoints"]), "view endpoints must be omitted in pass 1"

    # Multi-level namespace + properties update
    r = sigv4_request("POST", f"/iceberg/v1/{prefix}/namespaces", service="s3tables",
                      body=json.dumps({"namespace": ["sales", "2026"], "properties": {"env": "prod"}}))
    assert_status(r, 200, "Create nested namespace sales.2026")
    r = sigv4_request("GET", f"/iceberg/v1/{prefix}/namespaces", service="s3tables",
                      query={"parent": "sales"})
    assert_status(r, 200, "List child namespaces of sales")
    assert r.json()["namespaces"] == [["sales", "2026"]]

    r = sigv4_request("POST", f"/iceberg/v1/{prefix}/namespaces/sales/properties", service="s3tables",
                      body=json.dumps({"updates": {"owner": "data-eng"}, "removals": ["nonexistent"]}))
    assert_status(r, 200, "Update namespace properties")
    assert r.json()["updated"] == ["owner"]
    assert r.json()["missing"] == ["nonexistent"]

    # Create table `orders` via Iceberg REST with vended credentials requested
    orders_req = {
        "name": "orders",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "required": True, "type": "long"},
                {"id": 2, "name": "amount", "required": False, "type": "double"},
            ],
        },
        "properties": {"owner": "analytics"},
    }
    r = sigv4_request("POST", f"/iceberg/v1/{prefix}/namespaces/sales/tables",
                      service="s3tables",
                      extra_headers={"X-Iceberg-Access-Delegation": "vended-credentials"},
                      body=json.dumps(orders_req))
    assert_status(r, 200, "Iceberg CreateTable orders")
    orders_load = r.json()
    orders_uuid = orders_load["metadata"]["table-uuid"]
    orders_loc = orders_load["metadata"]["location"]
    orders_etag = r.headers.get("ETag")
    assert orders_etag, "ETag header missing on CreateTable"
    assert "storage-credentials" in orders_load and len(orders_load["storage-credentials"]) == 1

    print("[4/9] Testing ETag / If-None-Match 304 and Live Vended STS Credential Isolation...")
    r = sigv4_request("GET", f"/iceberg/v1/{prefix}/namespaces/sales/tables/orders",
                      service="s3tables",
                      extra_headers={"If-None-Match": orders_etag})
    assert_status(r, 304, "LoadTable with matching If-None-Match")

    vc = orders_load["storage-credentials"][0]["config"]
    vak = vc["s3.access-key-id"]
    vsk = vc["s3.secret-access-key"]
    vst = vc["s3.session-token"]
    # Extract backing bucket from s3://<backing>/<uuid>
    backing_bucket = orders_loc.removeprefix("s3://").split("/", 1)[0]

    # Vended credentials MUST succeed inside <table_uuid>/*
    r = sigv4_request("PUT", f"/{backing_bucket}/{orders_uuid}/data/part-0.parquet",
                      service="s3", body=b"PAR1test-data",
                      access_key=vak, secret_key=vsk, session_token=vst)
    assert_status(r, 200, "Vended STS PUT inside table prefix")
    r = sigv4_request("GET", f"/{backing_bucket}/{orders_uuid}/data/part-0.parquet",
                      service="s3",
                      access_key=vak, secret_key=vsk, session_token=vst)
    assert_status(r, 200, "Vended STS GET inside table prefix")
    assert r.content == b"PAR1test-data"

    # Vended credentials MUST BE DENIED outside <table_uuid>/* (sibling table & other bucket)
    r = sigv4_request("PUT", f"/{backing_bucket}/00000000-0000-0000-0000-000000000000/evil.parquet",
                      service="s3", body=b"nope",
                      access_key=vak, secret_key=vsk, session_token=vst)
    assert_status(r, 403, "Vended STS PUT outside table prefix MUST be 403")
    r = sigv4_request("GET", "/regular-s3-bucket/iceberg/v1/config",
                      service="s3",
                      access_key=vak, secret_key=vsk, session_token=vst)
    assert_status(r, 403, "Vended STS GET on unrelated S3 bucket MUST be 403")

    print("[5/9] Testing stage-create -> assert-create flow...")
    staged_req = {
        "name": "staged_tbl",
        "stage-create": True,
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "k", "required": True, "type": "string"}],
        },
    }
    r = sigv4_request("POST", f"/iceberg/v1/{prefix}/namespaces/sales/tables",
                      service="s3tables", body=json.dumps(staged_req))
    assert_status(r, 200, "stage-create")
    staged_meta = r.json()["metadata"]
    # Table must NOT exist yet
    r = sigv4_request("HEAD", f"/iceberg/v1/{prefix}/namespaces/sales/tables/staged_tbl",
                      service="s3tables")
    assert_status(r, 404, "staged table must not exist before assert-create commit")
    # Commit via assert-create
    assert_create_commit = {
        "requirements": [{"type": "assert-create"}],
        "updates": [
            {"action": "assign-uuid", "uuid": staged_meta["table-uuid"]},
            {"action": "upgrade-format-version", "format-version": 2},
            {"action": "add-schema", "schema": staged_meta["schemas"][0]},
            {"action": "set-current-schema", "schema-id": -1},
            {"action": "set-location", "location": staged_meta["location"]},
        ],
    }
    r = sigv4_request("POST", f"/iceberg/v1/{prefix}/namespaces/sales/tables/staged_tbl",
                      service="s3tables", body=json.dumps(assert_create_commit))
    assert_status(r, 200, "assert-create commit")
    r = sigv4_request("HEAD", f"/iceberg/v1/{prefix}/namespaces/sales/tables/staged_tbl",
                      service="s3tables")
    assert_status(r, 204, "staged table exists after commit")

    print("[6/9] Testing Concurrent Optimistic Commits (10 racing writers -> exactly 1 wins, 9 get 409)...")
    now_ms = int(time.time() * 1000) + 5000

    def try_commit(i: int) -> int:
        payload = {
            "requirements": [
                {"type": "assert-table-uuid", "uuid": orders_uuid},
                {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": None},
            ],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": {
                        "snapshot-id": 1000 + i,
                        "sequence-number": 1,
                        "timestamp-ms": now_ms + i,
                        "summary": {"operation": "append"},
                        "manifest-list": f"{orders_loc}/metadata/snap-{1000 + i}.avro",
                        "schema-id": 0,
                    },
                },
                {
                    "action": "set-snapshot-ref",
                    "ref-name": "main",
                    "type": "branch",
                    "snapshot-id": 1000 + i,
                },
            ],
        }
        resp = sigv4_request("POST", f"/iceberg/v1/{prefix}/namespaces/sales/tables/orders",
                             service="s3tables", body=json.dumps(payload))
        return resp.status_code

    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
        codes = list(ex.map(try_commit, range(10)))
    print(f"      10 concurrent commit status codes: {sorted(codes)}")
    assert codes.count(200) == 1, f"Expected exactly 1 winner, got {codes}"
    assert codes.count(409) == 9, f"Expected 9 conflicts, got {codes}"

    print("[7/9] Testing Atomic Multi-Table /transactions/commit (success & full rollback)...")
    # Load current events UUID
    r = sigv4_request("GET", f"/iceberg/v1/{prefix}/namespaces/sales/tables/events", service="s3tables")
    assert_status(r, 200, "Load events")
    events_uuid = r.json()["metadata"]["table-uuid"]

    # 7a. Atomic rollback when second table requirement fails
    bad_txn = {
        "table-changes": [
            {
                "identifier": {"namespace": ["sales"], "name": "orders"},
                "requirements": [{"type": "assert-table-uuid", "uuid": orders_uuid}],
                "updates": [{"action": "set-properties", "updates": {"should_not_commit": "yes"}}],
            },
            {
                "identifier": {"namespace": ["sales"], "name": "events"},
                "requirements": [{"type": "assert-table-uuid", "uuid": "99999999-9999-9999-9999-999999999999"}],
                "updates": [{"action": "set-properties", "updates": {"k": "v"}}],
            },
        ]
    }
    r = sigv4_request("POST", f"/iceberg/v1/{prefix}/transactions/commit",
                      service="s3tables", body=json.dumps(bad_txn))
    assert_status(r, 409, "Atomic multi-table commit rollback")
    r = sigv4_request("GET", f"/iceberg/v1/{prefix}/namespaces/sales/tables/orders", service="s3tables")
    assert "should_not_commit" not in r.json()["metadata"].get("properties", {}), \
        "Table 1 must NOT have committed when Table 2 failed!"

    # 7b. Atomic commit succeeding across both tables
    good_txn = {
        "table-changes": [
            {
                "identifier": {"namespace": ["sales"], "name": "orders"},
                "requirements": [{"type": "assert-table-uuid", "uuid": orders_uuid}],
                "updates": [{"action": "set-properties", "updates": {"txn_batch": "ok"}}],
            },
            {
                "identifier": {"namespace": ["sales"], "name": "events"},
                "requirements": [{"type": "assert-table-uuid", "uuid": events_uuid}],
                "updates": [{"action": "set-properties", "updates": {"txn_batch": "ok"}}],
            },
        ]
    }
    r = sigv4_request("POST", f"/iceberg/v1/{prefix}/transactions/commit",
                      service="s3tables", body=json.dumps(good_txn))
    assert_status(r, 204, "Atomic multi-table commit success")
    for tname in ("orders", "events"):
        r = sigv4_request("GET", f"/iceberg/v1/{prefix}/namespaces/sales/tables/{tname}", service="s3tables")
        assert r.json()["metadata"]["properties"].get("txn_batch") == "ok"

    print("[8/9] Testing purgeRequested=true rejection & POST /iceberg/v1/flight-token...")
    r = sigv4_request("DELETE", f"/iceberg/v1/{prefix}/namespaces/sales/tables/staged_tbl",
                      service="s3tables", query={"purgeRequested": "true"})
    assert_status(r, 400, "DropTable with purgeRequested=true must return 400")
    r = sigv4_request("DELETE", f"/iceberg/v1/{prefix}/namespaces/sales/tables/staged_tbl",
                      service="s3tables")
    assert_status(r, 204, "DropTable staged_tbl")

    r = sigv4_request("POST", "/iceberg/v1/flight-token", service="s3tables")
    assert_status(r, 200, "POST /iceberg/v1/flight-token")
    flight_token = r.json()["access_token"]
    assert flight_token and "." in flight_token
    if os.environ.get("RGW_FLIGHT_TOKEN_OUT"):
        with open(os.environ["RGW_FLIGHT_TOKEN_OUT"], "w") as f:
            f.write(flight_token)

    print("[9/9] All live S3 Tables + Iceberg REST + Vended STS + Concurrency checks PASSED!")


if __name__ == "__main__":
    run_all()
