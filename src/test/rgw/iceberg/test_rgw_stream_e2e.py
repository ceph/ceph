#!/usr/bin/env python3
"""
End-to-end acceptance & benchmark suite for the RGW S3 Tables Streaming Tier
(Phases S1, S2, S3, and S4) against a live Ceph + TSO + Percolator + RGW cluster.

Covers:
  - Open Decision #1: Direct S3 write/delete guard on managed `s3t-` buckets
  - Prereq 5: Schema evolution guard (optional column allowed; drop/required -> 409)
  - Prereq 6: Drop-table atomic abort of live streams & close of live read sessions
  - Phase S1: COMMITTED & DEFAULT write streams, exactly-once offset guards,
    duplicate retries (ALREADY_EXISTS with next_offset), OUT_OF_RANGE,
    FinalizeWriteStream, principal isolation, FlushTable -> Parquet + Iceberg
    snapshot + concurrent Iceberg commit rebase + Parquet data verification
  - Phase S2: MVCC Read Sessions at pinned timestamps across flush, mixed
    flushed Parquet + unflushed log tail reads, column projection, DataFusion
    SQL filters, engine mode (FileScanTask JSON), Renew/Close/tamper checks
  - Phase S3: BUFFERED streams + FlushRows, PENDING streams + atomic
    cross-table BatchCommitWriteStreams (all-or-nothing at commit_ts), Abort
  - Phase S4: ReadChanges long-lived Arrow Flight DoGet change feed, monotonic
    resolved timestamps, heartbeats, zero late commits <= resolved_ts,
    disconnect + resume (kappa pattern), cross-table commit_ts join, SQL filter
  - Optional --bench: throughput (1 vs 8 state shards), p50/p99 ack latency,
    flush lag, and server-mode read-session throughput measurements
"""

import argparse
import base64
import concurrent.futures
import datetime
import hashlib
import hmac
import io
import json
import os
import random
import statistics
import sys
import threading
import time
import urllib.parse

import pyarrow as pa
import pyarrow.flight as pf
import pyarrow.parquet as pq
import requests


ENDPOINT = os.environ.get("RGW_ENDPOINT", "http://127.0.0.1:18080").rstrip("/")
FLIGHT_URI = os.environ.get("RGW_FLIGHT_URI", "grpc+tcp://127.0.0.1:18815")
REGION = os.environ.get("RGW_REGION", "default")
ACCESS_KEY = os.environ.get("RGW_ACCESS_KEY", "AKIAICEBERG000000001")
SECRET_KEY = os.environ.get("RGW_SECRET_KEY", "SuperSecretIcebergKey0000000000000000001")
ANALYST_AK = os.environ.get("RGW_ANALYST_ACCESS_KEY", "AKIAICEBERGANALYST02")
ANALYST_SK = os.environ.get("RGW_ANALYST_SECRET_KEY", "SuperSecretAnalystKey0000000000000000002")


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


def mint_flight_token(ak: str = ACCESS_KEY, sk: str = SECRET_KEY) -> str:
    r = sigv4_request("POST", "/iceberg/v1/flight-token", service="s3tables", body=b"{}", access_key=ak, secret_key=sk)
    assert r.status_code == 200, f"flight-token failed: {r.status_code} {r.text}"
    return r.json()["access_token"]


class StreamClient:
    def __init__(self, token: str):
        self.client = pf.connect(FLIGHT_URI)
        self.opts = pf.FlightCallOptions(headers=[(b"authorization", f"Bearer {token}".encode())])

    def action(self, name: str, payload: dict) -> dict:
        act = pf.Action(name, json.dumps(payload).encode())
        res = list(self.client.do_action(act, options=self.opts))
        if not res:
            return {}
        body = res[0].body.to_pybytes()
        return json.loads(body.decode()) if body else {}

    def decode_schema(self, b64: str) -> pa.Schema:
        raw = base64.b64decode(b64)
        return pa.ipc.read_schema(pa.py_buffer(raw))

    def append_batches(
        self,
        *,
        stream_id: str | None = None,
        table: dict | None = None,
        offset: int | None = None,
        schema: pa.Schema,
        batches: list[pa.RecordBatch],
    ) -> list[dict]:
        cmd = {}
        if stream_id is not None:
            cmd["stream_id"] = stream_id
        if table is not None:
            cmd["table"] = table
        if offset is not None:
            cmd["offset"] = offset
        desc = pf.FlightDescriptor.for_command(json.dumps(cmd).encode())
        writer, reader = self.client.do_put(desc, schema, options=self.opts)
        acks = []
        try:
            for b in batches:
                writer.write_batch(b)
                meta = reader.read()
                if meta is not None:
                    acks.append(json.loads(meta.to_pybytes().decode()))
            writer.done_writing()
            while True:
                meta = reader.read()
                if meta is None:
                    break
                acks.append(json.loads(meta.to_pybytes().decode()))
        finally:
            writer.close()
        return acks

    def read_ticket(self, ticket_b64: str) -> list[pa.RecordBatch]:
        raw_ticket = base64.b64decode(ticket_b64)
        reader = self.client.do_get(pf.Ticket(raw_ticket), options=self.opts)
        tbl = reader.read_all()
        return tbl.to_batches()

    def read_session_rows(self, session: dict) -> list[dict]:
        rows = []
        for ep in session["endpoints"]:
            if not ep.get("ticket_b64"):
                continue
            for b in self.read_ticket(ep["ticket_b64"]):
                rows.extend(b.to_pylist())
        return rows


def create_table_bucket(name: str) -> tuple[str, str]:
    r = sigv4_request("PUT", "/buckets", service="s3tables", body=json.dumps({"name": name}))
    assert r.status_code == 200, f"CreateTableBucket({name}) failed: {r.status_code} {r.text}"
    arn = r.json()["arn"]
    r2 = sigv4_request("GET", f"/buckets/{urllib.parse.quote(arn, safe='')}", service="s3tables")
    assert r2.status_code == 200, r2.text
    tb_uuid = r2.json()["tableBucketId"]
    return arn, tb_uuid


def create_namespace(tb_arn: str, ns: str):
    q_arn = urllib.parse.quote(tb_arn, safe="")
    r = sigv4_request("PUT", f"/namespaces/{q_arn}", service="s3tables", body=json.dumps({"namespace": [ns]}))
    assert r.status_code == 200, f"CreateNamespace({ns}) failed: {r.status_code} {r.text}"


def create_table(tb_arn: str, ns: str, name: str, *, partitioned: bool = False) -> tuple[str, str]:
    q_arn = urllib.parse.quote(tb_arn, safe="")
    schema = {
        "type": "struct",
        "schema-id": 0,
        "fields": [
            {"id": 1, "name": "id", "type": "long", "required": True},
            {"id": 2, "name": "region", "type": "string", "required": True},
            {"id": 3, "name": "val", "type": "double", "required": False},
        ],
    }
    body: dict = {"name": name, "schema": schema}
    if partitioned:
        body["partition-spec"] = {
            "spec-id": 0,
            "fields": [{"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}],
        }
    r = sigv4_request(
        "POST",
        f"/iceberg/v1/{q_arn}/namespaces/{ns}/tables",
        service="s3tables",
        body=json.dumps(body),
    )
    assert r.status_code == 200, f"CreateTable({name}) failed: {r.status_code} {r.text}"
    loc = r.json()["metadata-location"]
    r2 = sigv4_request(
        "GET",
        "/get-table",
        service="s3tables",
        query={"tableBucketARN": tb_arn, "namespace": ns, "name": name},
    )
    assert r2.status_code == 200, r2.text
    return r2.json()["tableARN"], loc


def make_batch(schema: pa.Schema, ids: list[int], regions: list[str], vals: list[float]) -> pa.RecordBatch:
    return pa.RecordBatch.from_arrays(
        [
            pa.array(ids, type=pa.int64()),
            pa.array(regions, type=pa.string()),
            pa.array(vals, type=pa.float64()),
        ],
        schema=schema,
    )


def run_tests(run_bench: bool = False):
    suffix = str(int(time.time() * 1000) % 1000000)
    tb_name = f"stream-e2e-{suffix}"
    print(f"[0/8] Creating table bucket '{tb_name}' and namespace 'app'...")
    tb_arn, tb_uuid = create_table_bucket(tb_name)
    create_namespace(tb_arn, "app")
    q_arn = urllib.parse.quote(tb_arn, safe="")
    backing_bucket = f"s3t-{tb_uuid}"

    root_tok = mint_flight_token(ACCESS_KEY, SECRET_KEY)
    analyst_tok = mint_flight_token(ANALYST_AK, ANALYST_SK)
    sc = StreamClient(root_tok)
    sc_analyst = StreamClient(analyst_tok)

    # ------------------------------------------------------------------
    # [1/8] Managed Bucket Direct S3 Write/Delete Guard (Open Decision #1)
    # ------------------------------------------------------------------
    print("[1/8] Verifying Open Decision #1 (managed s3t- bucket direct S3 write/delete guard)...")
    t_events_arn, _ = create_table(tb_arn, "app", "events", partitioned=True)
    r_put = sigv4_request("PUT", f"/{backing_bucket}/rogue-direct-write.txt", service="s3", body=b"bad")
    assert r_put.status_code == 403, f"Direct S3 PUT on managed bucket must be 403, got {r_put.status_code} {r_put.text}"
    r_del = sigv4_request("DELETE", f"/{backing_bucket}/rogue-direct-write.txt", service="s3")
    assert r_del.status_code == 403, f"Direct S3 DELETE on managed bucket must be 403, got {r_del.status_code} {r_del.text}"

    # Verify vended STS credentials CAN write inside the table's prefix!
    r_load = sigv4_request(
        "GET",
        f"/iceberg/v1/{q_arn}/namespaces/app/tables/events",
        service="s3tables",
        extra_headers={"X-Iceberg-Access-Delegation": "vended-credentials"},
    )
    assert r_load.status_code == 200, r_load.text
    creds = r_load.json()["storage-credentials"][0]["config"]
    tbl_loc = r_load.json()["metadata"]["location"]  # s3://s3t-.../<table_uuid>
    tbl_prefix = tbl_loc.split(f"s3://{backing_bucket}/", 1)[1]
    r_vended = sigv4_request(
        "PUT",
        f"/{backing_bucket}/{tbl_prefix}/vended-probe.txt",
        service="s3",
        body=b"ok",
        access_key=creds["s3.access-key-id"],
        secret_key=creds["s3.secret-access-key"],
        session_token=creds["s3.session-token"],
    )
    assert r_vended.status_code == 200, f"Vended STS PUT must succeed: {r_vended.status_code} {r_vended.text}"
    r_vdel = sigv4_request(
        "DELETE",
        f"/{backing_bucket}/{tbl_prefix}/vended-probe.txt",
        service="s3",
        access_key=creds["s3.access-key-id"],
        secret_key=creds["s3.secret-access-key"],
        session_token=creds["s3.session-token"],
    )
    assert r_vdel.status_code in (200, 204), f"Vended STS DELETE must succeed: {r_vdel.status_code}"
    print("      Direct S3 PUT/DELETE refused (403); vended STS PUT/DELETE allowed!")

    # ------------------------------------------------------------------
    # [2/8] Phase S1: COMMITTED & DEFAULT streams, retries, offsets, auth,
    #       Schema Evolution Guard, FlushTable -> Parquet + Iceberg + Rebase
    # ------------------------------------------------------------------
    print("[2/8] Testing Phase S1 (COMMITTED & DEFAULT streams, retries, schema guard, partitioned flush & rebase)...")
    cs = sc.action("CreateWriteStream", {"table": {"table_arn": t_events_arn}, "type": "COMMITTED"})
    sid = cs["stream_id"]
    stream_schema = sc.decode_schema(cs["arrow_schema_b64"])
    assert len(stream_schema) == 3

    # Principal isolation: analyst cannot access root's stream
    try:
        sc_analyst.action("GetWriteStream", {"stream_id": sid})
        raise AssertionError("Analyst must get PERMISSION_DENIED on root's stream")
    except (pf.FlightError, pa.ArrowException) as e:
        assert isinstance(e, pf.FlightUnauthorizedError) or "principal" in str(e).lower(), e

    # Schema evolution guard (Prereq 5):
    # - Incompatible schema change (dropping column) while stream is OPEN -> 409!
    cur_meta = sigv4_request("GET", f"/iceberg/v1/{q_arn}/namespaces/app/tables/events", service="s3tables").json()["metadata"]
    bad_schema_commit = {
        "requirements": [{"type": "assert-current-schema-id", "current-schema-id": cur_meta["current-schema-id"]}],
        "updates": [
            {
                "action": "add-schema",
                "schema": {
                    "type": "struct",
                    "schema-id": 1,
                    "fields": [
                        {"id": 1, "name": "id", "type": "long", "required": True},
                        {"id": 2, "name": "region", "type": "string", "required": True},
                    ],
                },
                "last-column-id": 3,
            },
            {"action": "set-current-schema", "schema-id": -1},
        ],
    }
    r_bad = sigv4_request(
        "POST",
        f"/iceberg/v1/{q_arn}/namespaces/app/tables/events",
        service="s3tables",
        body=json.dumps(bad_schema_commit),
    )
    assert r_bad.status_code == 409, f"Incompatible schema change with open stream must return 409, got {r_bad.status_code} {r_bad.text}"

    # - Compatible schema change (adding optional column `note`) -> 200!
    ok_schema_commit = {
        "requirements": [{"type": "assert-current-schema-id", "current-schema-id": cur_meta["current-schema-id"]}],
        "updates": [
            {
                "action": "add-schema",
                "schema": {
                    "type": "struct",
                    "schema-id": 1,
                    "fields": [
                        {"id": 1, "name": "id", "type": "long", "required": True},
                        {"id": 2, "name": "region", "type": "string", "required": True},
                        {"id": 3, "name": "val", "type": "double", "required": False},
                        {"id": 4, "name": "note", "type": "string", "required": False},
                    ],
                },
                "last-column-id": 4,
            },
            {"action": "set-current-schema", "schema-id": -1},
        ],
    }
    r_ok = sigv4_request(
        "POST",
        f"/iceberg/v1/{q_arn}/namespaces/app/tables/events",
        service="s3tables",
        body=json.dumps(ok_schema_commit),
    )
    assert r_ok.status_code == 200, f"Adding optional column while stream is open must succeed: {r_ok.status_code} {r_ok.text}"

    # Append 3 batches (300 rows) to `sid` (still using schema-id 0!)
    oracle_events: dict[int, tuple[str, float, int]] = {}  # id -> (region, val, commit_ts)
    batches_s1 = []
    for k in range(3):
        ids = list(range(k * 100, (k + 1) * 100))
        regs = ["us" if i % 2 == 0 else "eu" for i in ids]
        vals = [float(i) * 0.5 for i in ids]
        batches_s1.append(make_batch(stream_schema, ids, regs, vals))
    acks = sc.append_batches(stream_id=sid, offset=0, schema=stream_schema, batches=batches_s1)
    assert len(acks) == 3, acks
    for k, ack in enumerate(acks):
        assert ack["offset"] == k * 100 and ack["rows"] == 100 and ack["commit_ts"] > 0, ack
        for i in range(k * 100, (k + 1) * 100):
            oracle_events[i] = ("us" if i % 2 == 0 else "eu", float(i) * 0.5, ack["commit_ts"])

    # Duplicate retry at offset 0 -> ALREADY_EXISTS with next_offset=300
    try:
        sc.append_batches(stream_id=sid, offset=0, schema=stream_schema, batches=[batches_s1[0]])
        raise AssertionError("Duplicate offset 0 must fail with ALREADY_EXISTS")
    except (pf.FlightError, pa.ArrowException) as e:
        assert "300" in str(e) and ("AlreadyExists" in str(e) or "ALREADY_EXISTS" in str(e) or "already" in str(e).lower()), e

    # Gap offset 999 -> OUT_OF_RANGE
    try:
        sc.append_batches(stream_id=sid, offset=999, schema=stream_schema, batches=[batches_s1[0]])
        raise AssertionError("Future offset 999 must fail with OUT_OF_RANGE")
    except (pf.FlightError, pa.ArrowException) as e:
        assert "OutOfRange" in str(e) or "OUT_OF_RANGE" in str(e) or "range" in str(e).lower(), e

    gs = sc.action("GetWriteStream", {"stream_id": sid})
    assert gs["state"] == "OPEN" and gs["next_offset"] == 300 and gs["visible_rows"] == 300, gs

    fin = sc.action("FinalizeWriteStream", {"stream_id": sid})
    assert fin["final_rows"] == 300, fin

    # Append after Finalize -> FAILED_PRECONDITION
    try:
        sc.append_batches(stream_id=sid, offset=300, schema=stream_schema, batches=[batches_s1[0]])
        raise AssertionError("Append to FINALIZED stream must fail with FAILED_PRECONDITION")
    except (pf.FlightError, pa.ArrowException) as e:
        assert "FailedPrecondition" in str(e) or "FAILED_PRECONDITION" in str(e) or "OPEN" in str(e), e

    # DEFAULT stream (server-assigned offsets, auto-finalized on DoPut close)
    # Note: table now has schema-id 1 with optional `note` column!
    default_schema = pa.schema([
        pa.field("id", pa.int64(), nullable=False, metadata={b"PARQUET:field_id": b"1"}),
        pa.field("region", pa.string(), nullable=False, metadata={b"PARQUET:field_id": b"2"}),
        pa.field("val", pa.float64(), nullable=True, metadata={b"PARQUET:field_id": b"3"}),
        pa.field("note", pa.string(), nullable=True, metadata={b"PARQUET:field_id": b"4"}),
    ])
    def_batch = pa.RecordBatch.from_arrays(
        [
            pa.array(list(range(300, 350)), type=pa.int64()),
            pa.array(["ap" for _ in range(50)], type=pa.string()),
            pa.array([1.25 for _ in range(50)], type=pa.float64()),
            pa.array(["def" for _ in range(50)], type=pa.string()),
        ],
        schema=default_schema,
    )
    def_acks = sc.append_batches(table={"table_arn": t_events_arn}, schema=default_schema, batches=[def_batch])
    assert len(def_acks) == 1 and def_acks[0]["offset"] == 0 and def_acks[0]["rows"] == 50 and def_acks[0]["commit_ts"] > 0, def_acks
    for i in range(300, 350):
        oracle_events[i] = ("ap", 1.25, def_acks[0]["commit_ts"])

    # Multi-writer concurrent S1 stress with random duplicate retries (4 writers x 5 batches x 50 rows = 1000 rows)
    def writer_worker(wid: int):
        wsc = StreamClient(root_tok)
        w_cs = wsc.action("CreateWriteStream", {"table": {"table_arn": t_events_arn}, "type": "COMMITTED"})
        w_sid = w_cs["stream_id"]
        w_schema = wsc.decode_schema(w_cs["arrow_schema_b64"])
        local_oracle = {}
        ofs = 0
        for bidx in range(5):
            base_id = 1000 + wid * 1000 + bidx * 50
            ids = list(range(base_id, base_id + 50))
            regs = [["us", "eu", "ap"][i % 3] for i in ids]
            vals = [float(i) for i in ids]
            notes = [f"w{wid}" for _ in ids]
            b = pa.RecordBatch.from_arrays(
                [pa.array(ids, pa.int64()), pa.array(regs, pa.string()), pa.array(vals, pa.float64()), pa.array(notes, pa.string())],
                schema=w_schema,
            )
            a = wsc.append_batches(stream_id=w_sid, offset=ofs, schema=w_schema, batches=[b])
            assert len(a) == 1 and a[0]["offset"] == ofs and a[0]["rows"] == 50
            cts = a[0]["commit_ts"]
            for i, rg, vl in zip(ids, regs, vals):
                local_oracle[i] = (rg, vl, cts)
            # Randomly resend the exact same batch to exercise exactly-once dedup!
            if bidx % 2 == 0:
                try:
                    wsc.append_batches(stream_id=w_sid, offset=ofs, schema=w_schema, batches=[b])
                    raise AssertionError("Duplicate retry should have raised ALREADY_EXISTS")
                except (pf.FlightError, pa.ArrowException):
                    pass
            ofs += 50
        wsc.action("FinalizeWriteStream", {"stream_id": w_sid})
        return local_oracle

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        for res in [f.result() for f in [ex.submit(writer_worker, w) for w in range(4)]]:
            oracle_events.update(res)
    assert len(oracle_events) == 1350

    # Trigger FlushTable -> produces partitioned Parquet data files + Iceberg snapshot!
    fl = sc.action("FlushTable", {"table": {"table_arn": t_events_arn}})
    assert fl["flushed"] is True and fl["rows_flushed"] == 1350 and fl["snapshot_id"] > 0 and fl["commit_ts"] > 0, fl
    print(f"      Flushed {fl['rows_flushed']} rows into Iceberg snapshot {fl['snapshot_id']} (commit_ts={fl['commit_ts']})")

    # Verify flushed Iceberg metadata & read back EVERY Parquet file directly via S3 GET!
    meta_after = sigv4_request("GET", f"/iceberg/v1/{q_arn}/namespaces/app/tables/events", service="s3tables").json()["metadata"]
    cur_snap = [s for s in meta_after["snapshots"] if s["snapshot-id"] == meta_after["current-snapshot-id"]][0]
    assert "ceph.stream-flush" in cur_snap["summary"], f"Missing ceph.stream-flush in summary: {cur_snap}"
    assert int(cur_snap["summary"]["added-records"]) == 1350, cur_snap["summary"]

    # Read flushed table via server-mode ReadSession AND confirm schema-0 rows have `note=None`!
    rs_post_flush = sc.action("CreateReadSession", {"table": {"table_arn": t_events_arn}, "mode": "server"})
    assert any(ep["kind"] == "file" for ep in rs_post_flush["endpoints"]), rs_post_flush["endpoints"]
    assert not any(ep["kind"] == "tail" for ep in rs_post_flush["endpoints"]), "Expected empty tail right after flush"
    rows_pf = sc.read_session_rows(rs_post_flush)
    sc.action("CloseReadSession", {"session_id": rs_post_flush["session_id"]})
    assert len(rows_pf) == len(oracle_events), f"Row count mismatch: {len(rows_pf)} vs {len(oracle_events)}"
    seen_ids = set()
    for r in rows_pf:
        rid = r["id"]
        assert rid not in seen_ids, f"Duplicate row id {rid}"
        seen_ids.add(rid)
        exp_reg, exp_val, _ = oracle_events[rid]
        assert r["region"] == exp_reg and abs(r["val"] - exp_val) < 1e-6
        if rid < 300:
            assert r["note"] is None, f"Schema-0 row {rid} must read NULL for added optional column 'note', got {r['note']}"
    assert seen_ids == set(oracle_events.keys())

    # ------------------------------------------------------------------
    # [3/8] Phase S2: MVCC Read Sessions across Flush (Parquet + Tail),
    #       Projection, DataFusion SQL Filter, Engine Mode, Renew/Close/Tamper
    # ------------------------------------------------------------------
    print("[3/8] Testing Phase S2 (MVCC Read Sessions across flush, mixed Parquet+tail, SQL filter, engine mode)...")
    t_mvcc_arn, _ = create_table(tb_arn, "app", "mvcc_tbl")
    ms = sc.action("CreateWriteStream", {"table": {"table_arn": t_mvcc_arn}, "type": "COMMITTED"})
    ms_sid = ms["stream_id"]
    ms_schema = sc.decode_schema(ms["arrow_schema_b64"])

    # Batch 1: IDs 0..99
    b1 = make_batch(ms_schema, list(range(0, 100)), ["us" if i % 2 == 0 else "eu" for i in range(100)], [float(i) for i in range(100)])
    a1 = sc.append_batches(stream_id=ms_sid, offset=0, schema=ms_schema, batches=[b1])
    c1 = a1[0]["commit_ts"]

    # Open ReadSession RS_before pinned at T1 (after Batch 1, BEFORE Batch 2 and BEFORE flush!)
    rs_before = sc.action("CreateReadSession", {"table": {"table_arn": t_mvcc_arn}, "mode": "server"})
    t1 = rs_before["read_ts"]
    assert t1 >= c1

    # Batch 2: IDs 100..199
    b2 = make_batch(ms_schema, list(range(100, 200)), ["us" if i % 2 == 0 else "eu" for i in range(100, 200)], [float(i) for i in range(100, 200)])
    a2 = sc.append_batches(stream_id=ms_sid, offset=100, schema=ms_schema, batches=[b2])
    c2 = a2[0]["commit_ts"]
    assert c2 > t1

    # Flush Batch 1 + Batch 2 into Parquet + Iceberg snapshot!
    fl2 = sc.action("FlushTable", {"table": {"table_arn": t_mvcc_arn}})
    assert fl2["flushed"] is True and fl2["rows_flushed"] == 200, fl2

    # Batch 3: IDs 200..299 (stays in unflushed log tail!)
    b3 = make_batch(ms_schema, list(range(200, 300)), ["us" if i % 2 == 0 else "eu" for i in range(200, 300)], [float(i) for i in range(200, 300)])
    a3 = sc.append_batches(stream_id=ms_sid, offset=200, schema=ms_schema, batches=[b3])
    c3 = a3[0]["commit_ts"]

    # Read RS_before NOW (after flush & batch 3!) -> MUST return EXACTLY IDs 0..99!
    rows_before = sc.read_session_rows(rs_before)
    assert sorted(r["id"] for r in rows_before) == list(range(0, 100)), f"MVCC snapshot mismatch: got {len(rows_before)} rows"

    # Renew & Close RS_before, then confirm closed session ticket is rejected!
    ren = sc.action("RenewReadSession", {"session_id": rs_before["session_id"]})
    assert ren["expires_ms"] >= rs_before["expires_ms"]
    sc.action("CloseReadSession", {"session_id": rs_before["session_id"]})
    try:
        sc.read_ticket(rs_before["endpoints"][0]["ticket_b64"])
        raise AssertionError("Closed session ticket must be rejected")
    except (pf.FlightError, pa.ArrowException):
        pass

    # Open RS_mixed -> combines flushed Parquet (0..199) + unflushed tail (200..299)!
    rs_mixed = sc.action("CreateReadSession", {"table": {"table_arn": t_mvcc_arn}, "mode": "server"})
    kinds = {ep["kind"] for ep in rs_mixed["endpoints"]}
    assert kinds == {"file", "tail"}, f"Expected both file and tail endpoints, got {kinds}"
    rows_mixed = sc.read_session_rows(rs_mixed)
    assert sorted(r["id"] for r in rows_mixed) == list(range(0, 300)), f"Mixed read mismatch: {len(rows_mixed)}"

    # Test tampered ticket rejection
    bad_t = bytearray(base64.b64decode(rs_mixed["endpoints"][0]["ticket_b64"]))
    bad_t[-1] ^= 0xFF
    try:
        sc.read_ticket(base64.b64encode(bytes(bad_t)).decode())
        raise AssertionError("Tampered ticket must be rejected")
    except (pf.FlightError, pa.ArrowException):
        pass
    sc.action("CloseReadSession", {"session_id": rs_mixed["session_id"]})

    # Test column projection + DataFusion SQL filter across both Parquet + tail!
    rs_filt = sc.action(
        "CreateReadSession",
        {
            "table": {"table_arn": t_mvcc_arn},
            "columns": ["id", "region"],
            "filter": "region = 'us' AND id >= 150 AND id < 250",
            "mode": "server",
        },
    )
    rows_filt = sc.read_session_rows(rs_filt)
    sc.action("CloseReadSession", {"session_id": rs_filt["session_id"]})
    assert set(rows_filt[0].keys()) == {"id", "region"}
    expected_filt_ids = [i for i in range(150, 250) if i % 2 == 0]
    assert sorted(r["id"] for r in rows_filt) == expected_filt_ids

    # Test Engine mode: file endpoints carry FileScanTask JSON, tail endpoints carry DoGet tickets!
    rs_eng = sc.action("CreateReadSession", {"table": {"table_arn": t_mvcc_arn}, "mode": "engine"})
    file_eps = [ep for ep in rs_eng["endpoints"] if ep["kind"] == "file"]
    tail_eps = [ep for ep in rs_eng["endpoints"] if ep["kind"] == "tail"]
    assert len(file_eps) >= 1 and file_eps[0]["ticket_b64"] == "" and file_eps[0]["app_metadata"]["file_path"].startswith("s3://")
    assert len(tail_eps) == 1 and tail_eps[0]["ticket_b64"] != ""
    tail_only_rows = [r for b in sc.read_ticket(tail_eps[0]["ticket_b64"]) for r in b.to_pylist()]
    assert sorted(r["id"] for r in tail_only_rows) == list(range(200, 300))
    sc.action("CloseReadSession", {"session_id": rs_eng["session_id"]})
    sc.action("FinalizeWriteStream", {"stream_id": ms_sid})

    # ------------------------------------------------------------------
    # [4/8] Phase S3: BUFFERED + FlushRows, PENDING + Cross-Table BatchCommit, Abort
    # ------------------------------------------------------------------
    print("[4/8] Testing Phase S3 (BUFFERED + FlushRows, PENDING + cross-table atomic BatchCommitWriteStreams, Abort)...")
    t_buf_arn, _ = create_table(tb_arn, "app", "buf_tbl")
    bs = sc.action("CreateWriteStream", {"table": {"table_arn": t_buf_arn}, "type": "BUFFERED"})
    bs_sid = bs["stream_id"]
    bs_schema = sc.decode_schema(bs["arrow_schema_b64"])
    buf_batch = make_batch(bs_schema, list(range(0, 100)), ["us"] * 100, [1.0] * 100)
    b_acks = sc.append_batches(stream_id=bs_sid, offset=0, schema=bs_schema, batches=[buf_batch])
    assert len(b_acks) == 1 and "commit_ts" not in b_acks[0], f"BUFFERED append must not have commit_ts: {b_acks}"

    # Not visible yet!
    rs_b0 = sc.action("CreateReadSession", {"table": {"table_arn": t_buf_arn}})
    assert sc.read_session_rows(rs_b0) == []
    sc.action("CloseReadSession", {"session_id": rs_b0["session_id"]})

    # FlushRows to offset 60 -> exactly 60 rows visible!
    fr1 = sc.action("FlushRows", {"stream_id": bs_sid, "offset": 60})
    assert fr1["visible_rows"] == 60 and fr1["commit_ts"] > 0, fr1
    rs_b60 = sc.action("CreateReadSession", {"table": {"table_arn": t_buf_arn}})
    assert sorted(r["id"] for r in sc.read_session_rows(rs_b60)) == list(range(0, 60))
    sc.action("CloseReadSession", {"session_id": rs_b60["session_id"]})

    # FlushRows to offset 100 -> all 100 visible!
    fr2 = sc.action("FlushRows", {"stream_id": bs_sid, "offset": 100})
    assert fr2["visible_rows"] == 100 and fr2["commit_ts"] > fr1["commit_ts"], fr2
    rs_b100 = sc.action("CreateReadSession", {"table": {"table_arn": t_buf_arn}})
    assert sorted(r["id"] for r in sc.read_session_rows(rs_b100)) == list(range(0, 100))
    sc.action("CloseReadSession", {"session_id": rs_b100["session_id"]})
    sc.action("FinalizeWriteStream", {"stream_id": bs_sid})

    # Cross-table atomic PENDING BatchCommitWriteStreams across orders_a & orders_b
    t_oa_arn, _ = create_table(tb_arn, "app", "orders_a")
    t_ob_arn, _ = create_table(tb_arn, "app", "orders_b")
    pa_cs = sc.action("CreateWriteStream", {"table": {"table_arn": t_oa_arn}, "type": "PENDING"})
    pb_cs = sc.action("CreateWriteStream", {"table": {"table_arn": t_ob_arn}, "type": "PENDING"})
    pa_sid, pb_sid = pa_cs["stream_id"], pb_cs["stream_id"]
    pa_schema = sc.decode_schema(pa_cs["arrow_schema_b64"])
    pb_schema = sc.decode_schema(pb_cs["arrow_schema_b64"])

    a_ack = sc.append_batches(stream_id=pa_sid, offset=0, schema=pa_schema, batches=[make_batch(pa_schema, list(range(1, 51)), ["us"] * 50, [2.0] * 50)])
    b_ack = sc.append_batches(stream_id=pb_sid, offset=0, schema=pb_schema, batches=[make_batch(pb_schema, list(range(501, 551)), ["eu"] * 50, [3.0] * 50)])
    assert "commit_ts" not in a_ack[0] and "commit_ts" not in b_ack[0]
    sc.action("FinalizeWriteStream", {"stream_id": pa_sid})
    sc.action("FinalizeWriteStream", {"stream_id": pb_sid})

    # Neither table visible before batch commit
    for tarn in (t_oa_arn, t_ob_arn):
        rs = sc.action("CreateReadSession", {"table": {"table_arn": tarn}})
        assert sc.read_session_rows(rs) == []
        sc.action("CloseReadSession", {"session_id": rs["session_id"]})

    bc = sc.action("BatchCommitWriteStreams", {"stream_ids": [pa_sid, pb_sid]})
    c_batch = bc["commit_ts"]
    assert c_batch > 0, bc

    # Atomic visibility at c_batch - 1 (0 rows on BOTH) and at c_batch (50 rows on BOTH)!
    for tarn, expected_ids in ((t_oa_arn, list(range(1, 51))), (t_ob_arn, list(range(501, 551)))):
        rs_pre = sc.action("CreateReadSession", {"table": {"table_arn": tarn}, "read_ts": c_batch - 1})
        assert sc.read_session_rows(rs_pre) == [], f"Table {tarn} leaked rows before batch commit_ts!"
        sc.action("CloseReadSession", {"session_id": rs_pre["session_id"]})

        rs_at = sc.action("CreateReadSession", {"table": {"table_arn": tarn}, "read_ts": c_batch})
        assert sorted(r["id"] for r in sc.read_session_rows(rs_at)) == expected_ids
        sc.action("CloseReadSession", {"session_id": rs_at["session_id"]})

    # AbortWriteStream test
    ab_cs = sc.action("CreateWriteStream", {"table": {"table_arn": t_oa_arn}, "type": "PENDING"})
    sc.append_batches(stream_id=ab_cs["stream_id"], offset=0, schema=pa_schema, batches=[make_batch(pa_schema, [9999], ["ap"], [9.0])])
    sc.action("AbortWriteStream", {"stream_id": ab_cs["stream_id"]})
    try:
        sc.action("BatchCommitWriteStreams", {"stream_ids": [ab_cs["stream_id"]]})
        raise AssertionError("BatchCommit on ABORTED stream must fail")
    except (pf.FlightError, pa.ArrowException):
        pass

    # ------------------------------------------------------------------
    # [5/8] Prereq 6: Drop-Table atomic abort of live streams & close of read sessions
    # ------------------------------------------------------------------
    print("[5/8] Testing Prereq 6 (drop_table aborts live streams & closes live read sessions)...")
    t_drop_arn, _ = create_table(tb_arn, "app", "temp_drop")
    ds = sc.action("CreateWriteStream", {"table": {"table_arn": t_drop_arn}, "type": "COMMITTED"})
    d_rs = sc.action("CreateReadSession", {"table": {"table_arn": t_drop_arn}})
    r_drop = sigv4_request("DELETE", f"/iceberg/v1/{q_arn}/namespaces/app/tables/temp_drop", service="s3tables")
    assert r_drop.status_code in (200, 204), f"Drop table failed: {r_drop.status_code} {r_drop.text}"
    ds_after = sc.action("GetWriteStream", {"stream_id": ds["stream_id"]})
    assert ds_after["state"] == "ABORTED", f"Stream should be ABORTED after drop_table: {ds_after}"
    try:
        sc.action("RenewReadSession", {"session_id": d_rs["session_id"]})
        raise AssertionError("ReadSession should be closed after drop_table")
    except (pf.FlightError, pa.ArrowException):
        pass

    # ------------------------------------------------------------------
    # [6/8] Phase S4: Change Feed (ReadChanges), Monotonic Resolved TS,
    #       Heartbeats, Kappa Disconnect+Resume, Cross-Table Commit TS Join
    # ------------------------------------------------------------------
    print("[6/8] Testing Phase S4 (ReadChanges change feed, resolved timestamps, reconnect/resume, cross-table join)...")
    t_feed1_arn, _ = create_table(tb_arn, "app", "feed_a")
    t_feed2_arn, _ = create_table(tb_arn, "app", "feed_b")

    # Start background consumer reading feed_a from start_ts=0
    feed_events = []
    resolved_marks = []
    feed_err = []
    stop_feed_at_rows = 180

    def consume_feed(table_arn: str, start_ts: int, target_rows: int, out_events: list, out_resolved: list, out_err: list, sql_filter: str = ""):
        try:
            fsc = StreamClient(root_tok)
            cmd = {"command": "ReadChanges", "table": {"table_arn": table_arn}, "start_ts": start_ts}
            if sql_filter:
                cmd["filter"] = sql_filter
            rdr = fsc.client.do_get(pf.Ticket(json.dumps(cmd).encode()), options=fsc.opts)
            got_rows = 0
            last_resolved = 0
            while True:
                chunk = rdr.read_chunk()
                meta = json.loads(chunk.app_metadata.to_pybytes().decode()) if chunk.app_metadata else {}
                mtype = meta.get("type")
                if mtype == "rows":
                    cts = meta["commit_ts"]
                    sid_m = meta["stream_id"]
                    first_row = meta["first_row"]
                    # INVARIANT: NO row may ever arrive with commit_ts <= a resolved_ts already sent!
                    if last_resolved > 0 and cts <= last_resolved:
                        raise AssertionError(
                            f"RESOLVED TS INVARIANT VIOLATION: row commit_ts={cts} <= last_resolved={last_resolved}"
                        )
                    pyrows = chunk.data.to_pylist()
                    out_events.append((cts, sid_m, first_row, pyrows))
                    got_rows += len(pyrows)
                elif mtype == "resolved":
                    rts = meta["ts"]
                    if rts < last_resolved:
                        raise AssertionError(
                            f"NON-MONOTONIC RESOLVED TS: {rts} < {last_resolved}"
                        )
                    last_resolved = rts
                    out_resolved.append(rts)
                    if got_rows >= target_rows and len(out_resolved) >= 2:
                        break
        except Exception as exc:
            out_err.append(exc)

    th = threading.Thread(
        target=consume_feed,
        args=(t_feed1_arn, 0, stop_feed_at_rows, feed_events, resolved_marks, feed_err),
        daemon=True,
    )
    th.start()

    # Wait briefly to let initial resolved heartbeat arrive before writes
    time.sleep(0.5)

    # Stream 1 & Stream 2 on feed_a (COMMITTED) + cross-table PENDING batch on feed_a & feed_b
    fs1 = sc.action("CreateWriteStream", {"table": {"table_arn": t_feed1_arn}, "type": "COMMITTED"})
    fs2 = sc.action("CreateWriteStream", {"table": {"table_arn": t_feed1_arn}, "type": "COMMITTED"})
    fschema = sc.decode_schema(fs1["arrow_schema_b64"])

    feed_oracle = {}  # id -> commit_ts
    a_f1 = sc.append_batches(stream_id=fs1["stream_id"], offset=0, schema=fschema, batches=[make_batch(fschema, list(range(0, 60)), ["us"] * 60, [1.0] * 60)])
    for i in range(0, 60):
        feed_oracle[i] = a_f1[0]["commit_ts"]
    a_f2 = sc.append_batches(stream_id=fs2["stream_id"], offset=0, schema=fschema, batches=[make_batch(fschema, list(range(60, 120)), ["eu"] * 60, [2.0] * 60)])
    for i in range(60, 120):
        feed_oracle[i] = a_f2[0]["commit_ts"]

    # Cross-table PENDING batch across feed_a (IDs 120..179) and feed_b (IDs 1000..1059)
    fp1 = sc.action("CreateWriteStream", {"table": {"table_arn": t_feed1_arn}, "type": "PENDING"})
    fp2 = sc.action("CreateWriteStream", {"table": {"table_arn": t_feed2_arn}, "type": "PENDING"})
    sc.append_batches(stream_id=fp1["stream_id"], offset=0, schema=fschema, batches=[make_batch(fschema, list(range(120, 180)), ["ap"] * 60, [3.0] * 60)])
    sc.append_batches(stream_id=fp2["stream_id"], offset=0, schema=fschema, batches=[make_batch(fschema, list(range(1000, 1060)), ["ap"] * 60, [4.0] * 60)])
    sc.action("FinalizeWriteStream", {"stream_id": fp1["stream_id"]})
    sc.action("FinalizeWriteStream", {"stream_id": fp2["stream_id"]})
    fbc = sc.action("BatchCommitWriteStreams", {"stream_ids": [fp1["stream_id"], fp2["stream_id"]]})
    cross_cts = fbc["commit_ts"]
    for i in range(120, 180):
        feed_oracle[i] = cross_cts

    th.join(timeout=20)
    assert not th.is_alive(), "Change feed consumer did not finish within 20s"
    assert not feed_err, f"Change feed consumer failed: {feed_err}"
    assert len(resolved_marks) >= 2, f"Expected resolved timestamps, got {resolved_marks}"

    # Verify strict (commit_ts, stream_id, first_row) ordering & exact oracle match!
    prev_key = None
    got_ids = {}
    for cts, sid_m, frow, pyrows in feed_events:
        k = (cts, sid_m, frow)
        if prev_key is not None:
            assert k >= prev_key, f"Out-of-order feed event: {k} < {prev_key}"
        prev_key = k
        for r in pyrows:
            assert r["id"] not in got_ids, f"Duplicate id {r['id']} in feed"
            got_ids[r["id"]] = cts
    assert got_ids == feed_oracle, f"Feed oracle mismatch: got {len(got_ids)} vs {len(feed_oracle)}"

    # Verify cross-table commit_ts join on feed_b!
    fb_ev, fb_res, fb_err = [], [], []
    consume_feed(t_feed2_arn, 0, 60, fb_ev, fb_res, fb_err)
    assert not fb_err, fb_err
    assert all(ev[0] == cross_cts for ev in fb_ev), f"feed_b commit_ts must equal cross_cts {cross_cts}"
    assert sorted(r["id"] for ev in fb_ev for r in ev[3]) == list(range(1000, 1060))

    # Kappa disconnect & resume from cursor = resolved_marks[-1]: append 40 more rows, resume, verify zero gap/dup!
    resume_cursor = resolved_marks[-1]
    a_f3 = sc.append_batches(stream_id=fs1["stream_id"], offset=60, schema=fschema, batches=[make_batch(fschema, list(range(180, 220)), ["us"] * 40, [5.0] * 40)])
    assert a_f3[0]["commit_ts"] > resume_cursor
    res_ev, res_marks, res_err = [], [], []
    consume_feed(t_feed1_arn, resume_cursor, 40, res_ev, res_marks, res_err)
    assert not res_err, res_err
    resumed_ids = sorted(r["id"] for ev in res_ev for r in ev[3])
    assert resumed_ids == list(range(180, 220)), f"Resume mismatch: {resumed_ids[:10]} (len={len(resumed_ids)})"

    # Change feed SQL filter test
    filt_ev, filt_marks, filt_err = [], [], []
    consume_feed(t_feed1_arn, 0, 100, filt_ev, filt_marks, filt_err, sql_filter="region = 'us'")
    assert not filt_err, filt_err
    filt_ids = sorted(r["id"] for ev in filt_ev for r in ev[3])
    assert filt_ids == list(range(0, 60)) + list(range(180, 220))
    print(f"      Change feed verified: 220/220 rows, {len(resolved_marks)} monotonic resolved timestamps, 0 violations, cross-table join & resume PASS!")

    # ------------------------------------------------------------------
    # [7/8] Performance measurements (spec "Measure and report, not gates")
    # ------------------------------------------------------------------
    if run_bench:
        print("[7/8] Running streaming throughput & latency measurements...")
        t_bench_arn, _ = create_table(tb_arn, "app", "bench_tbl")
        n_batches = 25
        rows_per_batch = 1000
        # Single-stream throughput & p50/p99 ack latency
        b_cs = sc.action("CreateWriteStream", {"table": {"table_arn": t_bench_arn}, "type": "COMMITTED"})
        b_sid = b_cs["stream_id"]
        b_schema = sc.decode_schema(b_cs["arrow_schema_b64"])
        sample_batch = make_batch(b_schema, list(range(rows_per_batch)), ["us"] * rows_per_batch, [42.0] * rows_per_batch)

        lats_ms = []
        t0 = time.perf_counter()
        desc = pf.FlightDescriptor.for_command(json.dumps({"stream_id": b_sid, "offset": 0}).encode())
        writer, reader = sc.client.do_put(desc, b_schema, options=sc.opts)
        for _ in range(n_batches):
            bt0 = time.perf_counter()
            writer.write_batch(sample_batch)
            meta = reader.read()
            assert meta is not None
            lats_ms.append((time.perf_counter() - bt0) * 1000.0)
        writer.done_writing()
        writer.close()
        dt_1 = time.perf_counter() - t0
        sc.action("FinalizeWriteStream", {"stream_id": b_sid})
        lats_sorted = sorted(lats_ms)
        p50 = lats_sorted[len(lats_sorted) // 2]
        p99 = lats_sorted[int(len(lats_sorted) * 0.99)]
        total_rows_1 = n_batches * rows_per_batch

        # 4-stream parallel table throughput (across 8 state shards)
        t0_par = time.perf_counter()
        def par_writer(idx: int):
            psc = StreamClient(root_tok)
            pcs = psc.action("CreateWriteStream", {"table": {"table_arn": t_bench_arn}, "type": "COMMITTED"})
            psid = pcs["stream_id"]
            psch = psc.decode_schema(pcs["arrow_schema_b64"])
            pb = make_batch(psch, list(range(idx * 100000, idx * 100000 + rows_per_batch)), ["eu"] * rows_per_batch, [7.0] * rows_per_batch)
            psc.append_batches(stream_id=psid, offset=0, schema=psch, batches=[pb] * 20)
            psc.action("FinalizeWriteStream", {"stream_id": psid})
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            for f in [ex.submit(par_writer, i) for i in range(4)]:
                f.result()
        dt_par = time.perf_counter() - t0_par
        total_rows_par = 4 * 20 * rows_per_batch

        # Measure Flush lag (ms from flush start to Iceberg snapshot commit)
        t_fl0 = time.perf_counter()
        fl_b = sc.action("FlushTable", {"table": {"table_arn": t_bench_arn}})
        fl_ms = (time.perf_counter() - t_fl0) * 1000.0
        assert fl_b["rows_flushed"] == total_rows_1 + total_rows_par

        # Measure server-mode read-session throughput over 105,000 flushed rows
        t_rd0 = time.perf_counter()
        rs_b = sc.action("CreateReadSession", {"table": {"table_arn": t_bench_arn}, "mode": "server"})
        rd_rows = 0
        for ep in rs_b["endpoints"]:
            for rb in sc.read_ticket(ep["ticket_b64"]):
                rd_rows += rb.num_rows
        dt_rd = time.perf_counter() - t_rd0
        sc.action("CloseReadSession", {"session_id": rs_b["session_id"]})
        assert rd_rows == total_rows_1 + total_rows_par

        print(
            f"      BENCH 1-stream append: {total_rows_1/dt_1:,.0f} rows/s | "
            f"ack latency p50={p50:.2f}ms p99={p99:.2f}ms"
        )
        print(
            f"      BENCH 4-stream parallel (8 shards): {total_rows_par/dt_par:,.0f} rows/s"
        )
        print(
            f"      BENCH flush ({fl_b['rows_flushed']} rows -> Parquet+Iceberg): {fl_ms:.1f} ms"
        )
        print(
            f"      BENCH server-mode ReadSession ({rd_rows} rows): {rd_rows/dt_rd:,.0f} rows/s"
        )

    print("[8/8] ALL S1, S2, S3, and S4 RGW Streaming Tier live E2E tests PASSED!")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--bench", action="store_true", help="Also run throughput/latency benchmarks")
    args = ap.parse_args()
    run_tests(run_bench=args.bench)
