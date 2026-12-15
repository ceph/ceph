#!/usr/bin/env python3
"""
End-to-end live cluster acceptance suite for ADBC Column-Level Security (CLS)
via DDL (GRANT/DENY/REVOKE + Masking Policies) across:
  - ADBC Flight SQL DDL & Introspection (DESCRIBE, SHOW GRANTS, SHOW MASKING POLICIES,
    INFORMATION_SCHEMA.COLUMNS / COLUMN_PRIVILEGES / MASKING_POLICIES / POLICY_REFERENCES)
  - ADBC Flight SQL User-Table SELECT (mixed flushed Parquet + live CSEG streaming tail)
  - Predicate / WHERE inference side-channel prevention (denied & masked columns)
  - Arrow Flight Streaming CreateReadSession (server mode + engine mode rejection)
  - Arrow Flight Streaming ReadChanges (pruned + masked change feed)
  - Iceberg REST fail-closed credential vending (403 for restricted principals)
  - Iceberg field_id rename immunity (ALTER TABLE RENAME COLUMN never bypasses CLS/masks)
  - Live ALTER MASKING POLICY, UNSET MASKING POLICY, and reference-checked DROP
"""

import base64
import datetime
import hashlib
import hmac
import json
import os
import random
import subprocess
import sys
import threading
import time
import urllib.parse

import adbc_driver_flightsql.dbapi as flightsql
import pyarrow as pa
import pyarrow.flight as pf
import requests

ENDPOINT = os.environ.get("RGW_ENDPOINT", "http://127.0.0.1:18080").rstrip("/")
FLIGHT_URI = os.environ.get("RGW_FLIGHT_URI", "grpc+tcp://127.0.0.1:18815")
REGION = os.environ.get("RGW_REGION", "default")
ACCOUNT_ID = os.environ.get("RGW_ACCOUNT_ID", "RGW00000123456789012")
ROOT_AK = os.environ.get("RGW_ACCESS_KEY", "AKIAICEBERG000000001")
ROOT_SK = os.environ.get("RGW_SECRET_KEY", "SuperSecretIcebergKey0000000000000000001")
ANALYST_AK = os.environ.get("RGW_ANALYST_ACCESS_KEY", "AKIAICEBERGANALYST02")
ANALYST_SK = os.environ.get("RGW_ANALYST_SECRET_KEY", "SuperSecretAnalystKey0000000000000000002")
ANALYST_ARN = f"arn:aws:iam::{ACCOUNT_ID}:user/IcebergAnalyst"


def _sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _sigv4_encode_path(path: str, double_encode: bool) -> str:
    if double_encode:
        return "/".join(urllib.parse.quote(seg, safe="-_.~") for seg in path.split("/"))
    return path


def sigv4_request(
    method: str,
    path: str,
    *,
    service: str = "s3tables",
    query: dict | None = None,
    body: bytes | str = b"",
    extra_headers: dict | None = None,
    access_key: str = ROOT_AK,
    secret_key: str = ROOT_SK,
):
    if isinstance(body, str):
        body = body.encode("utf-8")
    parsed = urllib.parse.urlparse(ENDPOINT)
    host = parsed.netloc
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(body).hexdigest()

    headers = {
        "host": host,
        "x-amz-date": amz_date,
        "x-amz-content-sha256": payload_hash,
    }
    if extra_headers:
        for k, v in extra_headers.items():
            headers[k.lower()] = v

    canonical_uri = _sigv4_encode_path(path, double_encode=(service != "s3"))
    q_items = sorted((query or {}).items())
    canonical_qs = "&".join(
        f"{urllib.parse.quote(str(k), safe='-_.~')}={urllib.parse.quote(str(v), safe='-_.~')}"
        for k, v in q_items
    )
    signed_keys = sorted(headers.keys())
    canonical_headers = "".join(f"{k}:{headers[k].strip()}\n" for k in signed_keys)
    signed_headers = ";".join(signed_keys)

    canonical_req = "\n".join(
        [method, canonical_uri, canonical_qs, canonical_headers, signed_headers, payload_hash]
    )
    scope = f"{date_stamp}/{REGION}/{service}/aws4_request"
    string_to_sign = "\n".join(
        ["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(canonical_req.encode()).hexdigest()]
    )
    k_date = _sign(("AWS4" + secret_key).encode(), date_stamp)
    k_region = _sign(k_date, REGION)
    k_service = _sign(k_region, service)
    k_signing = _sign(k_service, "aws4_request")
    sig = hmac.new(k_signing, string_to_sign.encode(), hashlib.sha256).hexdigest()

    req_headers = dict(headers)
    req_headers["authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
        f"SignedHeaders={signed_headers}, Signature={sig}"
    )
    url = f"{ENDPOINT}{path}"
    if canonical_qs:
        url += f"?{canonical_qs}"
    return requests.request(method, url, headers=req_headers, data=body, timeout=30)


def mint_flight_token(ak: str, sk: str) -> str:
    r = sigv4_request("POST", "/iceberg/v1/flight-token", access_key=ak, secret_key=sk)
    assert r.status_code == 200, f"flight-token failed: {r.status_code} {r.text}"
    return r.json()["access_token"]


def connect_adbc(token: str, default_catalog: str):
    return flightsql.connect(
        FLIGHT_URI,
        autocommit=True,
        db_kwargs={
            "adbc.flight.sql.rpc.call_header.authorization": f"Bearer {token}",
            "adbc.flight.sql.rpc.call_header.x-iceberg-catalog": default_catalog,
        },
    )


def adbc_query(conn, sql: str):
    with conn.cursor() as cur:
        cur.execute(sql)
        tbl = cur.fetch_arrow_table()
        return tbl


def adbc_exec(conn, sql: str):
    with conn.cursor() as cur:
        cur.execute(sql)
        try:
            cur.fetch_arrow_table()
        except Exception:
            pass


def flight_action(client: pf.FlightClient, opts: pf.FlightCallOptions, action_type: str, body: dict):
    res = list(client.do_action(pf.Action(action_type, json.dumps(body).encode()), opts))
    return json.loads(res[0].body.to_pybytes())


def stream_append(
    client: pf.FlightClient,
    opts: pf.FlightCallOptions,
    stream_id: str,
    batch: pa.RecordBatch,
    offset: int,
):
    desc = pf.FlightDescriptor.for_command(
        json.dumps({"stream_id": stream_id, "offset": offset}).encode()
    )
    writer, reader = client.do_put(desc, batch.schema, opts)
    writer.write_batch(batch)
    writer.done_writing()
    meta = reader.read()
    writer.close()
    return json.loads(meta.to_pybytes())


def expect_error(fn, substr: str, desc: str):
    try:
        fn()
    except Exception as e:
        msg = str(e)
        assert substr.lower() in msg.lower(), f"{desc}: expected '{substr}' in error, got: {msg}"
        return msg
    raise AssertionError(f"{desc}: expected failure containing '{substr}', but succeeded!")


def ensure_stranger_user():
    """Ensure a second non-root IAM user (IcebergStranger) exists in ACCOUNT_ID for allowlist tests."""
    ak = os.environ.get("RGW_STRANGER_ACCESS_KEY", "AKIAICEBERGSTRANGER3")
    sk = os.environ.get("RGW_STRANGER_SECRET_KEY", "SuperSecretStrangerKey000000000000000003")
    conf = "/build/dev-cluster/ceph.conf"
    if not os.path.exists(conf):
        return None, None
    check = subprocess.run(
        ["/build/bin/radosgw-admin", "-c", conf, "user", "info", "--uid=iceberg-stranger"],
        capture_output=True,
        text=True,
    )
    if check.returncode != 0:
        subprocess.run(
            [
                "/build/bin/radosgw-admin",
                "-c",
                conf,
                "user",
                "create",
                "--uid=iceberg-stranger",
                "--display-name=IcebergStranger",
                f"--account-id={ACCOUNT_ID}",
                f"--access-key={ak}",
                f"--secret-key={sk}",
            ],
            check=True,
            capture_output=True,
        )
    return ak, sk


def main():
    tb_name = f"cls-e2e-{random.randint(10000, 99999)}"
    print(f"=== [CLS E2E] Creating Table Bucket '{tb_name}' ===")
    r = sigv4_request("PUT", "/buckets", body=json.dumps({"name": tb_name}))
    assert r.status_code == 200, f"CreateTableBucket failed: {r.status_code} {r.text}"
    tb_arn = r.json()["arn"]
    tb_arn_enc = urllib.parse.quote(tb_arn, safe="")

    stranger_ak, stranger_sk = ensure_stranger_user()
    stranger_arn = f"arn:aws:iam::{ACCOUNT_ID}:user/IcebergStranger"

    # Grant IcebergAnalyst (and IcebergStranger) read-only S3 Tables IAM permissions on this Table Bucket.
    # Neither user has PutTablePolicy or PutTableBucketPolicy!
    principals = [ANALYST_ARN] + ([stranger_arn] if stranger_ak else [])
    tb_policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Principal": {"AWS": principals},
                "Action": [
                    "s3tables:GetTableBucket",
                    "s3tables:ListNamespaces",
                    "s3tables:GetNamespace",
                    "s3tables:ListTables",
                    "s3tables:GetTable",
                    "s3tables:GetTableMetadataLocation",
                    "s3tables:GetTableData",
                ],
                "Resource": [tb_arn, f"{tb_arn}/table/*"],
            }
        ],
    }
    r = sigv4_request(
        "PUT",
        f"/buckets/{tb_arn_enc}/policy",
        body=json.dumps({"resourcePolicy": json.dumps(tb_policy)}),
    )
    assert r.status_code in (200, 204), f"PutTableBucketPolicy failed: {r.status_code} {r.text}"

    root_tok = mint_flight_token(ROOT_AK, ROOT_SK)
    analyst_tok = mint_flight_token(ANALYST_AK, ANALYST_SK)
    stranger_tok = mint_flight_token(stranger_ak, stranger_sk) if stranger_ak else None

    root_adbc = connect_adbc(root_tok, tb_name)
    analyst_adbc = connect_adbc(analyst_tok, tb_name)
    stranger_adbc = connect_adbc(stranger_tok, tb_name) if stranger_tok else None

    fc = pf.FlightClient(FLIGHT_URI)
    root_opts = pf.FlightCallOptions(headers=[(b"authorization", f"Bearer {root_tok}".encode())])
    analyst_opts = pf.FlightCallOptions(
        headers=[(b"authorization", f"Bearer {analyst_tok}".encode())]
    )

    # 1. Create namespace + table via ADBC DDL and seed mixed Parquet + unflushed CSEG tail!
    print("=== [1] ADBC DDL CREATE NAMESPACE/TABLE + Mixed Parquet & Tail Data ===")
    adbc_exec(root_adbc, "CREATE NAMESPACE hr")
    adbc_exec(
        root_adbc,
        "CREATE TABLE hr.employees (id BIGINT NOT NULL, name STRING, dept STRING, salary BIGINT, ssn STRING)",
    )

    ws = flight_action(
        fc,
        root_opts,
        "CreateWriteStream",
        {"table_bucket_arn": tb_arn, "namespace": ["hr"], "name": "employees", "type": "COMMITTED"},
    )
    sid = ws["stream_id"]
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("name", pa.string()),
            pa.field("dept", pa.string()),
            pa.field("salary", pa.int64()),
            pa.field("ssn", pa.string()),
        ]
    )
    b_parquet = pa.RecordBatch.from_arrays(
        [
            pa.array([1, 2, 3], type=pa.int64()),
            pa.array(["Alice", "Bob", "Carol"]),
            pa.array(["eng", "sales", "eng"]),
            pa.array([180000, 120000, 150000], type=pa.int64()),
            pa.array(["111-11-1111", "222-22-2222", "333-33-3333"]),
        ],
        schema=schema,
    )
    stream_append(fc, root_opts, sid, b_parquet, 0)
    fl = flight_action(
        fc,
        root_opts,
        "FlushTable",
        {"table_bucket_arn": tb_arn, "namespace": ["hr"], "name": "employees"},
    )
    assert fl["flushed"] and fl["rows_flushed"] == 3, f"FlushTable failed: {fl}"

    # Rows 4..5 stay in the unflushed CSEG RADOS log tail!
    b_tail = pa.RecordBatch.from_arrays(
        [
            pa.array([4, 5], type=pa.int64()),
            pa.array(["Dave", "Eve"]),
            pa.array(["hr", "eng"]),
            pa.array([110000, 210000], type=pa.int64()),
            pa.array(["444-44-4444", "555-55-5555"]),
        ],
        schema=schema,
    )
    ack_tail = stream_append(fc, root_opts, sid, b_tail, 3)
    t_after_seed = ack_tail["commit_ts"]

    # 2. Baseline BEFORE CLS: analyst sees all 5 cols & gets vended creds!
    print("=== [2] Baseline before CLS: Analyst gets full access + vended S3 creds ===")
    base_tbl = adbc_query(analyst_adbc, "SELECT * FROM hr.employees ORDER BY id")
    assert base_tbl.num_rows == 5 and base_tbl.num_columns == 5
    r_creds = sigv4_request(
        "GET",
        f"/iceberg/v1/{tb_arn_enc}/namespaces/hr/tables/employees/credentials",
        access_key=ANALYST_AK,
        secret_key=ANALYST_SK,
    )
    assert r_creds.status_code == 200, f"Baseline credentials should succeed: {r_creds.status_code} {r_creds.text}"

    # 3. Non-admin CANNOT execute CLS DDL!
    print("=== [3] Verify non-admin CLS DDL rejected + Admin defines GRANT & Masking Policy ===")
    expect_error(
        lambda: adbc_exec(
            analyst_adbc,
            f"GRANT SELECT (id) ON hr.employees TO '{ANALYST_ARN}'",
        ),
        "Not authorized",
        "Non-admin GRANT must fail",
    )
    expect_error(
        lambda: adbc_exec(
            analyst_adbc,
            "CREATE MASKING POLICY hr.bad AS (v STRING) RETURNS STRING -> 'X'",
        ),
        "Not authorized",
        "Non-admin CREATE MASKING POLICY must fail",
    )

    # Admin defines column allowlist (excluding salary!) + SSN masking policy
    adbc_exec(
        root_adbc,
        f"GRANT SELECT (id, name, dept, ssn) ON hr.employees TO '{ANALYST_ARN}'",
    )
    adbc_exec(
        root_adbc,
        "CREATE MASKING POLICY hr.mask_ssn AS (val STRING) RETURNS STRING -> "
        "CASE WHEN IS_ADMIN() THEN val ELSE CONCAT('***-**-', RIGHT(val, 4)) END",
    )
    # Type mismatch attachment must fail
    expect_error(
        lambda: adbc_exec(
            root_adbc,
            "ALTER TABLE hr.employees ALTER COLUMN salary SET MASKING POLICY hr.mask_ssn",
        ),
        "incompatible",
        "Attaching STRING masking policy to BIGINT column must fail",
    )
    adbc_exec(
        root_adbc,
        "ALTER TABLE hr.employees ALTER COLUMN ssn SET MASKING POLICY hr.mask_ssn",
    )
    # Reference check: DROP while attached must fail
    expect_error(
        lambda: adbc_exec(root_adbc, "DROP MASKING POLICY hr.mask_ssn"),
        "still attached",
        "DROP MASKING POLICY while attached must fail",
    )

    # 4. Introspection via ADBC (DESCRIBE, SHOW GRANTS, SHOW MASKING POLICIES, INFORMATION_SCHEMA)
    print("=== [4] Introspection: DESCRIBE, SHOW GRANTS, INFORMATION_SCHEMA ===")
    desc_a = adbc_query(analyst_adbc, "DESCRIBE hr.employees")
    assert desc_a.column("col_name").to_pylist() == ["id", "name", "dept", "ssn"]
    assert desc_a.column("masking_policy").to_pylist()[3] == "mask_ssn"

    ic_a = adbc_query(
        analyst_adbc,
        "SELECT column_name, masking_policy FROM hr.INFORMATION_SCHEMA.COLUMNS "
        "WHERE table_name = 'employees' ORDER BY ordinal_position",
    )
    assert ic_a.column("column_name").to_pylist() == ["id", "name", "dept", "ssn"]
    assert ic_a.column("masking_policy").to_pylist()[3] == "mask_ssn"

    grants_r = adbc_query(root_adbc, "SHOW GRANTS ON hr.employees")
    assert grants_r.num_rows == 4

    privs_r = adbc_query(root_adbc, "SELECT * FROM hr.INFORMATION_SCHEMA.COLUMN_PRIVILEGES")
    assert privs_r.num_rows == 4

    mps_r = adbc_query(root_adbc, "SHOW MASKING POLICIES IN hr")
    assert mps_r.column("policy_name").to_pylist() == ["mask_ssn"]

    prefs_r = adbc_query(root_adbc, "SELECT * FROM hr.INFORMATION_SCHEMA.POLICY_REFERENCES")
    assert prefs_r.num_rows == 1 and prefs_r.column("column_name").to_pylist() == ["ssn"]

    # 5. ADBC User-Table SELECT (mixed Parquet + tail) + side-channel proofs!
    print("=== [5] ADBC User-Table SELECT (Parquet + CSEG Tail) & Side-Channel Proofs ===")
    a_rows = adbc_query(analyst_adbc, "SELECT * FROM hr.employees ORDER BY id")
    assert a_rows.column_names == ["id", "name", "dept", "ssn"]
    assert a_rows.column("id").to_pylist() == [1, 2, 3, 4, 5]
    assert a_rows.column("ssn").to_pylist() == [
        "***-**-1111",
        "***-**-2222",
        "***-**-3333",
        "***-**-4444",
        "***-**-5555",
    ]

    r_rows = adbc_query(root_adbc, "SELECT * FROM hr.employees ORDER BY id")
    assert r_rows.column_names == ["id", "name", "dept", "salary", "ssn"]
    assert r_rows.column("salary").to_pylist() == [180000, 120000, 150000, 110000, 210000]
    assert r_rows.column("ssn").to_pylist()[0] == "111-11-1111"

    # Explicit projection / WHERE probe on denied column -> PERMISSION_DENIED
    expect_error(
        lambda: adbc_query(analyst_adbc, "SELECT salary FROM hr.employees"),
        "not accessible",
        "Explicit SELECT on denied column must fail",
    )
    expect_error(
        lambda: adbc_query(analyst_adbc, "SELECT id FROM hr.employees WHERE salary > 150000"),
        "not accessible",
        "WHERE probe on denied column must fail",
    )
    # Inference probe on masked column -> 0 rows (mask applied BEFORE WHERE!)
    probe_raw = adbc_query(
        analyst_adbc, "SELECT id FROM hr.employees WHERE ssn = '111-11-1111'"
    )
    assert probe_raw.num_rows == 0, f"Raw SSN leaked through WHERE! rows={probe_raw.num_rows}"
    probe_masked = adbc_query(
        analyst_adbc, "SELECT id FROM hr.employees WHERE ssn = '***-**-1111'"
    )
    assert probe_masked.column("id").to_pylist() == [1]

    # Ungranted stranger fails closed under allowlist mode!
    if stranger_adbc is not None:
        expect_error(
            lambda: adbc_query(stranger_adbc, "SELECT * FROM hr.employees"),
            "no permitted columns",
            "Ungranted user must be denied under allowlist mode",
        )

    # 6. Fail-Closed Credential Vending (Iceberg REST + Engine-mode ReadSession)
    print("=== [6] Fail-Closed Direct S3 Credential Vending & Engine-Mode Rejection ===")
    r_v1 = sigv4_request(
        "GET",
        f"/iceberg/v1/{tb_arn_enc}/namespaces/hr/tables/employees/credentials",
        access_key=ANALYST_AK,
        secret_key=ANALYST_SK,
    )
    assert r_v1.status_code == 403, f"Expected 403 for restricted /credentials, got {r_v1.status_code} {r_v1.text}"

    r_v2 = sigv4_request(
        "GET",
        f"/iceberg/v1/{tb_arn_enc}/namespaces/hr/tables/employees",
        extra_headers={"X-Iceberg-Access-Delegation": "vended-credentials"},
        access_key=ANALYST_AK,
        secret_key=ANALYST_SK,
    )
    assert r_v2.status_code == 403, f"Expected 403 for restricted vended loadTable, got {r_v2.status_code} {r_v2.text}"

    # Root still gets vended credentials cleanly!
    r_v_root = sigv4_request(
        "GET",
        f"/iceberg/v1/{tb_arn_enc}/namespaces/hr/tables/employees/credentials",
        access_key=ROOT_AK,
        secret_key=ROOT_SK,
    )
    assert r_v_root.status_code == 200

    expect_error(
        lambda: flight_action(
            fc,
            analyst_opts,
            "CreateReadSession",
            {
                "table_bucket_arn": tb_arn,
                "namespace": ["hr"],
                "name": "employees",
                "mode": "engine",
            },
        ),
        "engine read mode is disabled",
        "Engine-mode ReadSession must be rejected for restricted caller",
    )

    # 7. Streaming CreateReadSession (server mode) & ReadChanges CLS enforcement!
    print("=== [7] Arrow Flight ReadSession (server) & ReadChanges CLS Enforcement ===")
    rs = flight_action(
        fc,
        analyst_opts,
        "CreateReadSession",
        {
            "table_bucket_arn": tb_arn,
            "namespace": ["hr"],
            "name": "employees",
            "mode": "server",
        },
    )
    rs_tables = []
    for ep in rs["endpoints"]:
        tk = pf.Ticket(base64.b64decode(ep["ticket_b64"]))
        rs_tables.append(fc.do_get(tk, analyst_opts).read_all())
    combined = pa.concat_tables(rs_tables).sort_by("id")
    assert combined.column_names == ["id", "name", "dept", "ssn"]
    assert combined.column("id").to_pylist() == [1, 2, 3, 4, 5]
    assert combined.column("ssn").to_pylist()[4] == "***-**-5555"
    flight_action(fc, analyst_opts, "CloseReadSession", {"session_id": rs["session_id"]})

    # Explicit denied column or denied filter in ReadSession -> PERMISSION_DENIED
    expect_error(
        lambda: flight_action(
            fc,
            analyst_opts,
            "CreateReadSession",
            {
                "table_bucket_arn": tb_arn,
                "namespace": ["hr"],
                "name": "employees",
                "columns": ["id", "salary"],
            },
        ),
        "not accessible",
        "ReadSession explicit denied column",
    )
    expect_error(
        lambda: flight_action(
            fc,
            analyst_opts,
            "CreateReadSession",
            {
                "table_bucket_arn": tb_arn,
                "namespace": ["hr"],
                "name": "employees",
                "filter": "salary > 100",
            },
        ),
        "not accessible",
        "ReadSession filter referencing denied column",
    )

    # ReadChanges: stream row 6 while analyst consumes ReadChanges(start_ts=t_after_seed)
    feed_got = []

    def run_feed():
        tk = pf.Ticket(
            json.dumps(
                {
                    "command": "ReadChanges",
                    "table_bucket_arn": tb_arn,
                    "namespace": ["hr"],
                    "name": "employees",
                    "start_ts": t_after_seed,
                }
            ).encode()
        )
        rdr = fc.do_get(tk, analyst_opts)
        for chunk in rdr:
            meta = json.loads(chunk.app_metadata.to_pybytes()) if chunk.app_metadata else {}
            if meta.get("type") == "rows":
                feed_got.append(chunk.data)
                break

    th = threading.Thread(target=run_feed, daemon=True)
    th.start()
    time.sleep(0.4)
    b_live = pa.RecordBatch.from_arrays(
        [
            pa.array([6], type=pa.int64()),
            pa.array(["Frank"]),
            pa.array(["eng"]),
            pa.array([195000], type=pa.int64()),
            pa.array(["666-66-6666"]),
        ],
        schema=schema,
    )
    stream_append(fc, root_opts, sid, b_live, 5)
    th.join(timeout=10)
    assert len(feed_got) == 1, "ReadChanges did not receive live row 6!"
    assert feed_got[0].schema.names == ["id", "name", "dept", "ssn"]
    assert feed_got[0].column("ssn").to_pylist() == ["***-**-6666"]

    # ReadChanges requesting denied column -> PERMISSION_DENIED
    expect_error(
        lambda: list(
            fc.do_get(
                pf.Ticket(
                    json.dumps(
                        {
                            "command": "ReadChanges",
                            "table_bucket_arn": tb_arn,
                            "namespace": ["hr"],
                            "name": "employees",
                            "start_ts": t_after_seed,
                            "columns": ["salary"],
                        }
                    ).encode()
                ),
                analyst_opts,
            )
        ),
        "not accessible",
        "ReadChanges denied column must fail",
    )

    # 8. Field-ID Rename Immunity + ALTER MASKING POLICY + DENY + REVOKE + Restoration!
    print("=== [8] Rename Immunity, ALTER MASKING POLICY, DENY, REVOKE & Cleanup ===")
    # Finalize write stream first so schema rename passes streaming schema guard!
    flight_action(fc, root_opts, "FinalizeWriteStream", {"stream_id": sid})
    adbc_exec(root_adbc, "ALTER TABLE hr.employees RENAME COLUMN ssn TO tax_id")
    adbc_exec(root_adbc, "ALTER TABLE hr.employees RENAME COLUMN salary TO comp")

    # Renamed denied column `comp` MUST STILL BE DENIED!
    expect_error(
        lambda: adbc_query(analyst_adbc, "SELECT comp FROM hr.employees"),
        "not accessible",
        "Renamed denied column must stay denied via field_id!",
    )
    # Renamed masked column `tax_id` MUST STILL BE MASKED!
    ren_tbl = adbc_query(analyst_adbc, "SELECT id, tax_id FROM hr.employees ORDER BY id")
    assert ren_tbl.column("tax_id").to_pylist()[0] == "***-**-1111"

    # ALTER MASKING POLICY takes effect immediately!
    adbc_exec(root_adbc, "ALTER MASKING POLICY hr.mask_ssn SET BODY -> 'REDACTED'")
    alt_tbl = adbc_query(analyst_adbc, "SELECT tax_id FROM hr.employees ORDER BY id")
    assert alt_tbl.column("tax_id").to_pylist() == ["REDACTED"] * 6

    # Explicit DENY overrides prior GRANT!
    adbc_exec(root_adbc, "DENY SELECT (dept) ON hr.employees TO PUBLIC")
    expect_error(
        lambda: adbc_query(analyst_adbc, "SELECT dept FROM hr.employees"),
        "not accessible",
        "Explicit DENY must override prior GRANT",
    )

    # UNSET MASKING POLICY + DROP MASKING POLICY + REVOKE ALL -> full access & vended creds restored!
    adbc_exec(root_adbc, "ALTER TABLE hr.employees ALTER COLUMN tax_id UNSET MASKING POLICY")
    adbc_exec(root_adbc, "DROP MASKING POLICY hr.mask_ssn")
    adbc_exec(root_adbc, f"REVOKE ALL ON hr.employees FROM '{ANALYST_ARN}'")
    adbc_exec(root_adbc, "REVOKE DENY ON hr.employees FROM PUBLIC")

    restored = adbc_query(analyst_adbc, "SELECT * FROM hr.employees ORDER BY id")
    assert restored.column_names == ["id", "name", "dept", "comp", "tax_id"]
    assert restored.column("tax_id").to_pylist()[0] == "111-11-1111"
    r_v_ok = sigv4_request(
        "GET",
        f"/iceberg/v1/{tb_arn_enc}/namespaces/hr/tables/employees/credentials",
        access_key=ANALYST_AK,
        secret_key=ANALYST_SK,
    )
    assert r_v_ok.status_code == 200, f"Expected 200 after CLS cleared, got {r_v_ok.status_code}"

    # Cleanup
    adbc_exec(root_adbc, "DROP TABLE hr.employees")
    adbc_exec(root_adbc, "DROP NAMESPACE hr")
    sigv4_request("DELETE", f"/buckets/{tb_arn_enc}")
    print("=== ALL 8 LIVE CLS E2E SUITES PASSED! ===")


if __name__ == "__main__":
    main()
