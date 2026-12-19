"""AWS Smithy-driven conformance test suite for S3, IAM, and STS.

Tests are dynamically parametrized from the AWS Smithy 2.0 models published in
https://github.com/aws/api-models-aws. By default, runs offline against the
vendored snapshot (`s3tests/smithy/aws_models_snapshot.json`). To run directly
against the latest upstream AWS Smithy models, pass `--smithy-live` (or update
the snapshot with `python3 -m s3tests.smithy.update` / `--smithy-update`).

Test families:
  1. S3 bucket & object sub-resource dispatch safety (all modeled sub-resources)
  2. S3 conditional headers & RFC 7232 ETag matching (modeled `If-Match`/`If-None-Match`)
  3. S3 modeled error-code & HTTP status conformance
  4. IAM modeled error-code & status conformance (driven by IAM Smithy AST)
  5. STS modeled error-code & status conformance (driven by STS Smithy AST)
"""

from __future__ import annotations

import concurrent.futures
import json
import urllib.parse
import xml.etree.ElementTree as ET
from typing import Dict, Mapping, Optional, Tuple

import pytest
import requests
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials
from botocore.exceptions import ClientError

from . import (
    configfile,
    setup_teardown,
    get_client,
    get_config_endpoint,
    get_config_ssl_verify,
    get_iam_path_prefix,
    get_iam_root_account_id,
    get_iam_root_client,
    get_main_aws_access_key,
    get_main_aws_secret_key,
    get_new_bucket,
    get_new_bucket_name,
    get_sts_client,
    make_iam_name,
)
from .iam import iam_root, nuke_group, nuke_role, nuke_user
from .utils import _get_status_and_error_code, assert_raises

SENTINEL_KEY = "smithy-sentinel"
SENTINEL_BODY = b"smithy-conformance-sentinel-payload"
PROBE_XML = b"<SmithyConformanceProbe/>"


# ---------------------------------------------------------------------------
# Helpers: raw SigV4 requests & Smithy error assertions
# ---------------------------------------------------------------------------

def _get_body_bytes(resp) -> bytes:
    return resp["Body"].read()


def _parse_s3_error_code(body: bytes) -> Optional[str]:
    if not body:
        return None
    try:
        root = ET.fromstring(body)
    except ET.ParseError:
        return None
    code_el = root.find("Code")
    if code_el is not None and code_el.text:
        return code_el.text.strip()
    return None


def _build_subresource_query(op: Mapping) -> str:
    """Build a deterministic query string for a modeled S3 sub-resource op."""
    parts = list(op.get("subresources", []))
    present_keys = {p.split("=", 1)[0] for p in parts}
    # Supply benign placeholder values for any required query parameters
    # (e.g., `id` on *MetricsConfiguration, `uploadId`, `partNumber`).
    for qname, is_req in sorted(op.get("query_params", {}).items()):
        if not is_req or qname in present_keys:
            continue
        if qname.lower() in ("partnumber", "max-parts", "max-keys", "max-uploads"):
            val = "1"
        else:
            val = "smithy-conformance"
        parts.append(f"{urllib.parse.quote(qname, safe='')}={urllib.parse.quote(val, safe='')}")
    return "&".join(parts)


def _send_signed_s3_request(
    method: str,
    path: str,
    query: str = "",
    body: bytes = b"",
    extra_headers: Optional[Dict[str, str]] = None,
) -> requests.Response:
    """Send a SigV4-signed raw HTTP request directly to the configured S3 endpoint."""
    endpoint = get_config_endpoint().rstrip("/")
    url = f"{endpoint}{path}"
    if query:
        url = f"{url}?{query}"

    headers: Dict[str, str] = {}
    if extra_headers:
        headers.update(extra_headers)

    creds = Credentials(get_main_aws_access_key(), get_main_aws_secret_key())
    aws_req = AWSRequest(method=method, url=url, data=body, headers=headers)
    S3SigV4Auth(creds, "s3", "us-east-1").add_auth(aws_req)
    prepared = aws_req.prepare()

    return requests.request(
        method=prepared.method,
        url=prepared.url,
        headers=dict(prepared.headers),
        data=prepared.body,
        verify=get_config_ssl_verify(),
        timeout=30,
    )


def _assert_query_error_modeled(smithy_models, service: str, op_name: str, exc: ClientError):
    """Assert that a ClientError's Code (and HTTP status when modeled) is valid
    according to the service's Smithy model + AWS common query errors."""
    status, code = _get_status_and_error_code(exc.response)
    allowed = smithy_models.allowed_query_errors(service, op_name, include_common=True)
    assert code in allowed, (
        f"{service}.{op_name} returned unmodeled error {code!r} (HTTP {status}); "
        f"Smithy modeled errors: {sorted(smithy_models.operations(service)[op_name]['errors'])}"
    )
    expected_status = allowed[code]
    if expected_status is not None:
        assert status == expected_status, (
            f"{service}.{op_name} returned HTTP {status} for {code!r}, "
            f"expected HTTP {expected_status} per Smithy model"
        )
    return status, code


def _require_iam_root():
    try:
        account_id = get_iam_root_account_id()
    except Exception:
        account_id = None
    if not account_id:
        pytest.skip("requires [iam root] configured in s3tests.conf")
    try:
        client = get_iam_root_client()
    except Exception as exc:
        pytest.skip(f"unable to initialize iam_root client: {exc}")
    return client, account_id


# ---------------------------------------------------------------------------
# 1. S3 Bucket Sub-Resource Dispatch Safety (dynamically generated from Smithy)
# ---------------------------------------------------------------------------

@pytest.mark.smithy
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/80921 (PR #72114)
def test_smithy_s3_bucket_delete_subresource_keeps_bucket(smithy_bucket_delete_op):
    """Every modeled DELETE /{Bucket}?<subresource> must never fall through to DeleteBucket."""
    client = get_client()
    bucket = get_new_bucket(client)
    query = _build_subresource_query(smithy_bucket_delete_op)

    resp = _send_signed_s3_request("DELETE", f"/{bucket}", query=query)

    # Regardless of whether the sub-resource is implemented (204/404) or
    # unimplemented (405/501), the bucket itself must still exist.
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as exc:
        pytest.fail(
            f"{smithy_bucket_delete_op['name']} (DELETE /{bucket}?{query}) "
            f"deleted the bucket! HTTP {resp.status_code}, HeadBucket failed: {exc}"
        )


@pytest.mark.smithy
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/80921 https://tracker.ceph.com/issues/84193
def test_smithy_s3_bucket_put_subresource_not_create_bucket(smithy_bucket_put_op):
    """Every modeled PUT /{Bucket}?<subresource> against a nonexistent bucket must
    never fall through to CreateBucket and create the bucket."""
    client = get_client()
    bucket = get_new_bucket_name()
    query = _build_subresource_query(smithy_bucket_put_op)

    resp = _send_signed_s3_request("PUT", f"/{bucket}", query=query, body=b"")

    created = False
    try:
        client.head_bucket(Bucket=bucket)
        created = True
    except ClientError:
        pass
    finally:
        if created:
            try:
                client.delete_bucket(Bucket=bucket)
            except ClientError:
                pass

    assert not created, (
        f"{smithy_bucket_put_op['name']} (PUT /{bucket}?{query}) fell through to "
        f"CreateBucket and created nonexistent bucket {bucket!r} (HTTP {resp.status_code})"
    )


@pytest.mark.smithy
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/80921 https://tracker.ceph.com/issues/84193
def test_smithy_s3_bucket_get_subresource_not_list_objects(smithy_bucket_get_op):
    """Every modeled non-listing GET /{Bucket}?<subresource> must not silently fall
    through to ListObjects and return a ListBucketResult XML listing."""
    client = get_client()
    bucket = get_new_bucket(client)
    client.put_object(Bucket=bucket, Key=SENTINEL_KEY, Body=SENTINEL_BODY)
    query = _build_subresource_query(smithy_bucket_get_op)

    resp = _send_signed_s3_request("GET", f"/{bucket}", query=query)

    if resp.status_code == 200:
        body_text = resp.content.decode("utf-8", errors="replace")
        assert not ("<ListBucketResult" in body_text and SENTINEL_KEY in body_text), (
            f"{smithy_bucket_get_op['name']} (GET /{bucket}?{query}) fell through to "
            f"ListObjects and returned ListBucketResult containing {SENTINEL_KEY!r}"
        )


@pytest.mark.smithy
def test_smithy_s3_bucket_post_subresource_keeps_objects(smithy_bucket_post_op):
    """Every modeled non-delete POST /{Bucket}?<subresource> must not corrupt or delete
    existing objects in the bucket."""
    client = get_client()
    bucket = get_new_bucket(client)
    client.put_object(Bucket=bucket, Key=SENTINEL_KEY, Body=SENTINEL_BODY)
    query = _build_subresource_query(smithy_bucket_post_op)

    resp = _send_signed_s3_request(
        "POST",
        f"/{bucket}",
        query=query,
        body=PROBE_XML,
        extra_headers={"Content-Type": "application/xml"},
    )
    assert resp.status_code != 200, (
        f"{smithy_bucket_post_op['name']} (POST /{bucket}?{query}) accepted bogus XML "
        f"with HTTP 200"
    )
    assert _get_body_bytes(client.get_object(Bucket=bucket, Key=SENTINEL_KEY)) == SENTINEL_BODY


# ---------------------------------------------------------------------------
# 2. S3 Object Sub-Resource Dispatch Safety (dynamically generated from Smithy)
# ---------------------------------------------------------------------------

@pytest.mark.smithy
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/80921 (PR #72114)
def test_smithy_s3_object_delete_subresource_keeps_object(smithy_object_delete_op):
    """Every modeled DELETE /{Bucket}/{Key}?<subresource> must never fall through to DeleteObject."""
    client = get_client()
    bucket = get_new_bucket(client)
    client.put_object(Bucket=bucket, Key=SENTINEL_KEY, Body=SENTINEL_BODY)
    query = _build_subresource_query(smithy_object_delete_op)

    resp = _send_signed_s3_request("DELETE", f"/{bucket}/{SENTINEL_KEY}", query=query)

    try:
        actual = _get_body_bytes(client.get_object(Bucket=bucket, Key=SENTINEL_KEY))
    except ClientError as exc:
        pytest.fail(
            f"{smithy_object_delete_op['name']} (DELETE /{bucket}/{SENTINEL_KEY}?{query}) "
            f"deleted the object! HTTP {resp.status_code}, GetObject failed: {exc}"
        )
    assert actual == SENTINEL_BODY


@pytest.mark.smithy
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/80921 (PR #72114)
def test_smithy_s3_object_put_subresource_keeps_data(smithy_object_put_op):
    """Every modeled PUT /{Bucket}/{Key}?<subresource> must never fall through to PutObject
    and overwrite the object's data."""
    client = get_client()
    bucket = get_new_bucket(client)
    client.put_object(Bucket=bucket, Key=SENTINEL_KEY, Body=SENTINEL_BODY)
    query = _build_subresource_query(smithy_object_put_op)

    resp = _send_signed_s3_request(
        "PUT",
        f"/{bucket}/{SENTINEL_KEY}",
        query=query,
        body=PROBE_XML,
        extra_headers={"Content-Type": "application/xml"},
    )

    actual = _get_body_bytes(client.get_object(Bucket=bucket, Key=SENTINEL_KEY))
    assert actual == SENTINEL_BODY, (
        f"{smithy_object_put_op['name']} (PUT /{bucket}/{SENTINEL_KEY}?{query}, "
        f"HTTP {resp.status_code}) overwrote object data with {actual!r}"
    )


@pytest.mark.smithy
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/80921 (PR #72114)
def test_smithy_s3_object_get_subresource_not_get_object(smithy_object_get_op):
    """Every modeled GET /{Bucket}/{Key}?<subresource> must not silently fall through to
    GetObject and return the object's raw payload."""
    client = get_client()
    bucket = get_new_bucket(client)
    client.put_object(Bucket=bucket, Key=SENTINEL_KEY, Body=SENTINEL_BODY)
    query = _build_subresource_query(smithy_object_get_op)

    resp = _send_signed_s3_request("GET", f"/{bucket}/{SENTINEL_KEY}", query=query)

    if resp.status_code == 200:
        assert resp.content != SENTINEL_BODY, (
            f"{smithy_object_get_op['name']} (GET /{bucket}/{SENTINEL_KEY}?{query}) "
            f"fell through to GetObject and returned the raw object payload"
        )


@pytest.mark.smithy
def test_smithy_s3_object_post_subresource_keeps_data(smithy_object_post_op):
    """Every modeled POST /{Bucket}/{Key}?<subresource> must never overwrite or delete the object."""
    client = get_client()
    bucket = get_new_bucket(client)
    client.put_object(Bucket=bucket, Key=SENTINEL_KEY, Body=SENTINEL_BODY)
    query = _build_subresource_query(smithy_object_post_op)

    _send_signed_s3_request(
        "POST",
        f"/{bucket}/{SENTINEL_KEY}",
        query=query,
        body=PROBE_XML,
        extra_headers={"Content-Type": "application/xml"},
    )

    actual = _get_body_bytes(client.get_object(Bucket=bucket, Key=SENTINEL_KEY))
    assert actual == SENTINEL_BODY


@pytest.mark.smithy
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/84194 https://tracker.ceph.com/issues/83897
def test_smithy_s3_get_part_active_upload_not_list_parts(smithy_models):
    """Modeled GetPart (GET /{Bucket}/{Key}?part&uploadId=...&partNumber=1) on an active
    multipart upload must not silently fall through to ListParts and return ListPartsResult XML."""
    s3_ops = smithy_models.operations("s3")
    if "GetPart" not in s3_ops:
        pytest.skip("GetPart not present in active Smithy model")
    client = get_client()
    bucket = get_new_bucket(client)
    key = "getpart-target"
    part_payload = b"getpart-conformance-payload"

    uid = client.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
    try:
        client.upload_part(Bucket=bucket, Key=key, UploadId=uid, PartNumber=1, Body=part_payload)
        query = f"part&uploadId={urllib.parse.quote(uid, safe='')}&partNumber=1"
        resp = _send_signed_s3_request("GET", f"/{bucket}/{key}", query=query)

        if resp.status_code == 200:
            body_text = resp.content.decode("utf-8", errors="replace")
            assert "<ListPartsResult" not in body_text, (
                f"GetPart (GET /{bucket}/{key}?{query}) fell through to ListParts "
                f"and returned ListPartsResult XML with HTTP 200"
            )
            assert resp.content == part_payload
    finally:
        try:
            client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=uid)
        except ClientError:
            pass


# ---------------------------------------------------------------------------
# 3. S3 Conditional Headers & RFC 7232 ETag Conformance
# ---------------------------------------------------------------------------

def _invoke_if_match(client, bucket: str, key: str, op_name: str, if_match_value: str):
    """Invoke a Smithy-modeled If-Match operation with `if_match_value`."""
    if op_name == "GetObject":
        return client.get_object(Bucket=bucket, Key=key, IfMatch=if_match_value)
    if op_name == "HeadObject":
        return client.head_object(Bucket=bucket, Key=key, IfMatch=if_match_value)
    if op_name == "PutObject":
        return client.put_object(Bucket=bucket, Key=key, Body=b"updated", IfMatch=if_match_value)
    if op_name == "DeleteObject":
        return client.delete_object(Bucket=bucket, Key=key, IfMatch=if_match_value)
    if op_name == "CopyObject":
        src_key = f"{key}-src"
        client.put_object(Bucket=bucket, Key=src_key, Body=b"copied")
        # Pass If-Match via event hook so older botocore versions still transmit it
        def _inject_hdr(**kwargs):
            kwargs["params"]["headers"]["If-Match"] = if_match_value
        hook_id = "before-call.s3.CopyObject"
        client.meta.events.register(hook_id, _inject_hdr)
        try:
            return client.copy_object(
                Bucket=bucket,
                Key=key,
                CopySource={"Bucket": bucket, "Key": src_key},
            )
        finally:
            client.meta.events.unregister(hook_id, _inject_hdr)
    if op_name == "CompleteMultipartUpload":
        uid = client.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
        try:
            part_etag = client.upload_part(
                Bucket=bucket, Key=key, UploadId=uid, PartNumber=1, Body=b"mp-body"
            )["ETag"]
            return client.complete_multipart_upload(
                Bucket=bucket,
                Key=key,
                UploadId=uid,
                MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part_etag}]},
                IfMatch=if_match_value,
            )
        except ClientError:
            try:
                client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=uid)
            except ClientError:
                pass
            raise
    raise AssertionError(f"Unsupported op_name: {op_name}")


@pytest.mark.smithy
@pytest.mark.conditional_write
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/80924 (PR #72117)
def test_smithy_s3_if_match_whole_etag_exact_and_suffix(smithy_etag_match_op):
    """Per RFC 7232 & Smithy If-Match modeling, an exact quoted ETag must match, while
    a different string with the object's ETag as a prefix (quoted or unquoted) must fail 412."""
    op_name = smithy_etag_match_op["name"]
    client = get_client()
    bucket = get_new_bucket(client)
    key = "etag-target"

    quoted_etag = client.put_object(Bucket=bucket, Key=key, Body=SENTINEL_BODY)["ETag"]
    raw_etag = quoted_etag.strip('"')

    # 1. Quoted ETag with trailing suffix must NOT match (must return 412)
    exc = assert_raises(
        ClientError, _invoke_if_match, client, bucket, key, op_name, f'"{raw_etag}x"'
    )
    status, _ = _get_status_and_error_code(exc.response)
    assert status == 412, (
        f"{op_name} with quoted suffix If-Match returned HTTP {status}, expected 412"
    )
    assert _get_body_bytes(client.get_object(Bucket=bucket, Key=key)) == SENTINEL_BODY

    # 2. Unquoted ETag with trailing suffix must NOT match (must return 412)
    exc = assert_raises(
        ClientError, _invoke_if_match, client, bucket, key, op_name, f"{raw_etag}x"
    )
    status, _ = _get_status_and_error_code(exc.response)
    assert status == 412, (
        f"{op_name} with unquoted suffix If-Match returned HTTP {status}, expected 412"
    )
    assert _get_body_bytes(client.get_object(Bucket=bucket, Key=key)) == SENTINEL_BODY

    # 3. Exact quoted ETag must match and succeed (2xx)
    resp = _invoke_if_match(client, bucket, key, op_name, quoted_etag)
    assert 200 <= resp["ResponseMetadata"]["HTTPStatusCode"] < 300, (
        f"{op_name} rejected exact quoted If-Match={quoted_etag}"
    )


@pytest.mark.smithy
@pytest.mark.conditional_write
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/80924 (PR #72117)
def test_smithy_s3_get_if_match_etag_list_and_weak():
    """RFC 7232 entity-tag list and weak-comparison checks on GetObject If-Match / If-None-Match."""
    client = get_client()
    bucket = get_new_bucket(client)
    key = "etag-rfc7232"
    quoted_etag = client.put_object(Bucket=bucket, Key=key, Body=SENTINEL_BODY)["ETag"]
    raw_etag = quoted_etag.strip('"')

    # Comma-separated list where the matching ETag is NOT first must match
    etag_list = f'"00000000000000000000000000000000", {quoted_etag}'
    resp = client.get_object(Bucket=bucket, Key=key, IfMatch=etag_list)
    assert _get_body_bytes(resp) == SENTINEL_BODY

    # If-None-Match with a list containing the object's ETag second must return 304
    exc = assert_raises(ClientError, client.get_object, Bucket=bucket, Key=key, IfNoneMatch=etag_list)
    assert exc.response["ResponseMetadata"]["HTTPStatusCode"] == 304

    # If-None-Match with suffix must NOT match (must return 200)
    resp = client.get_object(Bucket=bucket, Key=key, IfNoneMatch=f'"{raw_etag}x"')
    assert _get_body_bytes(resp) == SENTINEL_BODY

    # If-None-Match uses weak comparison per RFC 7232 -> W/"<etag>" matches -> 304
    exc = assert_raises(
        ClientError, client.get_object, Bucket=bucket, Key=key, IfNoneMatch=f'W/{quoted_etag}'
    )
    assert exc.response["ResponseMetadata"]["HTTPStatusCode"] == 304


@pytest.mark.smithy
@pytest.mark.conditional_write
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/80922 (PR #72115)
def test_smithy_s3_conditional_delete_missing_object_404(smithy_models):
    """Per S3 conditional delete spec & Smithy DeleteObject If-Match modeling, a
    conditional DeleteObject targeting a missing key must return 404, not 204."""
    assert "If-Match" in smithy_models.operations("s3")["DeleteObject"]["conditional_headers"]
    client = get_client()
    bucket = get_new_bucket(client)
    key = "missing-lease"

    etag = client.put_object(Bucket=bucket, Key=key, Body=b"holder")["ETag"]
    client.delete_object(Bucket=bucket, Key=key)

    for hdr in (etag, "*"):
        exc = assert_raises(ClientError, client.delete_object, Bucket=bucket, Key=key, IfMatch=hdr)
        status, _ = _get_status_and_error_code(exc.response)
        assert status == 404, (
            f"DeleteObject(IfMatch={hdr!r}) on missing key answered HTTP {status}, expected 404"
        )


def _invoke_if_none_match(client, bucket: str, key: str, op_name: str, if_none_match_value: str):
    if op_name == "GetObject":
        return client.get_object(Bucket=bucket, Key=key, IfNoneMatch=if_none_match_value)
    if op_name == "HeadObject":
        return client.head_object(Bucket=bucket, Key=key, IfNoneMatch=if_none_match_value)
    if op_name == "PutObject":
        return client.put_object(Bucket=bucket, Key=key, Body=b"updated", IfNoneMatch=if_none_match_value)
    if op_name == "CopyObject":
        src_key = f"{key}-src"
        client.put_object(Bucket=bucket, Key=src_key, Body=b"copied")
        def _inject_hdr(**kwargs):
            kwargs["params"]["headers"]["If-None-Match"] = if_none_match_value
        hook_id = "before-call.s3.CopyObject"
        client.meta.events.register(hook_id, _inject_hdr)
        try:
            return client.copy_object(
                Bucket=bucket,
                Key=key,
                CopySource={"Bucket": bucket, "Key": src_key},
            )
        finally:
            client.meta.events.unregister(hook_id, _inject_hdr)
    if op_name == "CompleteMultipartUpload":
        uid = client.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
        try:
            part_etag = client.upload_part(
                Bucket=bucket, Key=key, UploadId=uid, PartNumber=1, Body=b"mp-body"
            )["ETag"]
            return client.complete_multipart_upload(
                Bucket=bucket,
                Key=key,
                UploadId=uid,
                MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part_etag}]},
                IfNoneMatch=if_none_match_value,
            )
        except ClientError:
            try:
                client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=uid)
            except ClientError:
                pass
            raise
    raise AssertionError(f"Unsupported op_name: {op_name}")


@pytest.mark.smithy
@pytest.mark.conditional_write
def test_smithy_s3_if_none_match_star_on_existing(smithy_if_none_match_op):
    """Per Smithy If-None-Match modeling & RFC 7232, If-None-Match: * on an existing
    object must fail with 412 for write operations and 304 for GET/HEAD."""
    op_name = smithy_if_none_match_op["name"]
    client = get_client()
    bucket = get_new_bucket(client)
    key = "inm-target"
    client.put_object(Bucket=bucket, Key=key, Body=SENTINEL_BODY)

    exc = assert_raises(ClientError, _invoke_if_none_match, client, bucket, key, op_name, "*")
    status = exc.response["ResponseMetadata"]["HTTPStatusCode"]
    expected = 304 if op_name in ("GetObject", "HeadObject") else 412
    assert status == expected, (
        f"{op_name}(If-None-Match: *) on existing object answered HTTP {status}, expected {expected}"
    )
    assert _get_body_bytes(client.get_object(Bucket=bucket, Key=key)) == SENTINEL_BODY


@pytest.mark.smithy
@pytest.mark.conditional_write
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/80924 https://tracker.ceph.com/issues/82230
def test_smithy_s3_copy_source_if_match_and_none_match(smithy_copy_source_cond_op):
    """Per Smithy x-amz-copy-source-if-{match,none-match} & RFC 7232, suffix ETags must not
    match and a failed x-amz-copy-source-if-none-match on PUT must return 412 (not 304)."""
    op_name = smithy_copy_source_cond_op["name"]
    client = get_client()
    bucket = get_new_bucket(client)
    src_key = "copy-cond-src"
    dst_key = "copy-cond-dst"
    quoted_etag = client.put_object(Bucket=bucket, Key=src_key, Body=SENTINEL_BODY)["ETag"]
    raw_etag = quoted_etag.strip('"')
    suffix_etag = f'"{raw_etag}x"'

    def _run(extra_kw):
        if op_name == "CopyObject":
            return client.copy_object(
                Bucket=bucket,
                Key=dst_key,
                CopySource={"Bucket": bucket, "Key": src_key},
                **extra_kw,
            )
        uid = client.create_multipart_upload(Bucket=bucket, Key=dst_key)["UploadId"]
        try:
            return client.upload_part_copy(
                Bucket=bucket,
                Key=dst_key,
                UploadId=uid,
                PartNumber=1,
                CopySource={"Bucket": bucket, "Key": src_key},
                **extra_kw,
            )
        finally:
            try:
                client.abort_multipart_upload(Bucket=bucket, Key=dst_key, UploadId=uid)
            except ClientError:
                pass

    # 1. CopySourceIfMatch with suffix ETag must NOT match -> 412
    exc = assert_raises(ClientError, _run, {"CopySourceIfMatch": suffix_etag})
    assert exc.response["ResponseMetadata"]["HTTPStatusCode"] == 412

    # 2. CopySourceIfNoneMatch with suffix ETag must NOT match -> succeeds (200)
    resp = _run({"CopySourceIfNoneMatch": suffix_etag})
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == 200

    # 3. CopySourceIfNoneMatch with exact ETag on PUT must return 412 (not 304)
    exc = assert_raises(ClientError, _run, {"CopySourceIfNoneMatch": quoted_etag})
    status = exc.response["ResponseMetadata"]["HTTPStatusCode"]
    assert status == 412, (
        f"{op_name}(CopySourceIfNoneMatch={quoted_etag}) returned HTTP {status}, expected 412"
    )


# ---------------------------------------------------------------------------
# 4. S3 Modeled Error-Code & HTTP Status Conformance
# ---------------------------------------------------------------------------

@pytest.mark.smithy
def test_smithy_s3_modeled_errors(smithy_models):
    """Verify canonical S3 errors match error code and HTTP status in the Smithy model."""
    s3_ops = smithy_models.operations("s3")
    client = get_client()
    bucket = get_new_bucket(client)

    # GetObject on missing key -> NoSuchKey (404)
    exc = assert_raises(ClientError, client.get_object, Bucket=bucket, Key="does-not-exist")
    status, code = _get_status_and_error_code(exc.response)
    assert code in s3_ops["GetObject"]["errors"]
    assert code == "NoSuchKey"
    assert status == 404

    # AbortMultipartUpload on nonexistent upload -> NoSuchUpload (404)
    exc = assert_raises(
        ClientError,
        client.abort_multipart_upload,
        Bucket=bucket,
        Key="does-not-exist",
        UploadId="no-such-upload",
    )
    status, code = _get_status_and_error_code(exc.response)
    assert code in s3_ops["AbortMultipartUpload"]["errors"]
    assert code == "NoSuchUpload"
    assert status == 404

    # HeadObject on missing key -> 404
    exc = assert_raises(ClientError, client.head_object, Bucket=bucket, Key="does-not-exist")
    assert exc.response["ResponseMetadata"]["HTTPStatusCode"] == 404

    # GetObject on missing bucket -> NoSuchBucket (404)
    missing_bucket = get_new_bucket_name()
    exc = assert_raises(ClientError, client.get_object, Bucket=missing_bucket, Key="k")
    status, code = _get_status_and_error_code(exc.response)
    assert code == "NoSuchBucket"
    assert status == 404


@pytest.mark.smithy
def test_smithy_s3_success_http_status_codes(smithy_models):
    """Core S3 lifecycle operations must return the HTTP status code declared by Smithy."""
    s3_ops = smithy_models.operations("s3")
    client = get_client()
    bucket = get_new_bucket_name()

    resp = client.create_bucket(Bucket=bucket)
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == s3_ops["CreateBucket"]["http_code"]

    resp = client.head_bucket(Bucket=bucket)
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == s3_ops["HeadBucket"]["http_code"]

    resp = client.put_object(Bucket=bucket, Key="k", Body=SENTINEL_BODY)
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == s3_ops["PutObject"]["http_code"]

    resp = client.head_object(Bucket=bucket, Key="k")
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == s3_ops["HeadObject"]["http_code"]

    resp = client.get_object(Bucket=bucket, Key="k")
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == s3_ops["GetObject"]["http_code"]
    _get_body_bytes(resp)

    uid = client.create_multipart_upload(Bucket=bucket, Key="mp")["UploadId"]
    part_etag = client.upload_part(
        Bucket=bucket, Key="mp", UploadId=uid, PartNumber=1, Body=b"mp-part"
    )["ETag"]
    resp = client.complete_multipart_upload(
        Bucket=bucket,
        Key="mp",
        UploadId=uid,
        MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part_etag}]},
    )
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == s3_ops["CompleteMultipartUpload"]["http_code"]

    uid2 = client.create_multipart_upload(Bucket=bucket, Key="mp2")["UploadId"]
    resp = client.abort_multipart_upload(Bucket=bucket, Key="mp2", UploadId=uid2)
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == s3_ops["AbortMultipartUpload"]["http_code"]

    for k in ("k", "mp"):
        resp = client.delete_object(Bucket=bucket, Key=k)
        assert resp["ResponseMetadata"]["HTTPStatusCode"] == s3_ops["DeleteObject"]["http_code"]

    resp = client.delete_bucket(Bucket=bucket)
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == s3_ops["DeleteBucket"]["http_code"]


@pytest.mark.smithy
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/83845
def test_smithy_s3_list_parts_bad_upload_id_no_such_upload():
    """ListParts with a nonexistent UploadId must return 404 NoSuchUpload (matching
    UploadPart, CompleteMultipartUpload, and AbortMultipartUpload)."""
    client = get_client()
    bucket = get_new_bucket(client)

    exc = assert_raises(
        ClientError, client.list_parts, Bucket=bucket, Key="mp", UploadId="no-such-upload"
    )
    status, code = _get_status_and_error_code(exc.response)
    assert (status, code) == (404, "NoSuchUpload"), (
        f"ListParts(UploadId='no-such-upload') returned {(status, code)}, expected (404, 'NoSuchUpload')"
    )


# ---------------------------------------------------------------------------
# 5. IAM Smithy Error-Surface Conformance
# ---------------------------------------------------------------------------

@pytest.mark.smithy
@pytest.mark.iam_account
def test_smithy_iam_missing_entity_errors(smithy_models, iam_root):
    """IAM operations on missing entities must return Smithy-modeled NoSuchEntity (404)."""
    client, _ = _require_iam_root()
    missing = make_iam_name("smithy-missing-")

    checks = [
        ("GetRole", lambda: client.get_role(RoleName=missing)),
        ("DeleteRole", lambda: client.delete_role(RoleName=missing)),
        ("GetUser", lambda: client.get_user(UserName=missing)),
        ("DeleteUser", lambda: client.delete_user(UserName=missing)),
        ("GetGroup", lambda: client.get_group(GroupName=missing)),
        ("DeleteGroup", lambda: client.delete_group(GroupName=missing)),
        (
            "PutRolePolicy",
            lambda: client.put_role_policy(
                RoleName=missing,
                PolicyName="p",
                PolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": []}),
            ),
        ),
        (
            "AttachRolePolicy",
            lambda: client.attach_role_policy(
                RoleName=missing,
                PolicyArn="arn:aws:iam::aws:policy/ReadOnlyAccess",
            ),
        ),
        (
            "DetachRolePolicy",
            lambda: client.detach_role_policy(
                RoleName=missing,
                PolicyArn="arn:aws:iam::aws:policy/ReadOnlyAccess",
            ),
        ),
        (
            "AddUserToGroup",
            lambda: client.add_user_to_group(GroupName=missing, UserName=missing),
        ),
        (
            "RemoveUserFromGroup",
            lambda: client.remove_user_from_group(GroupName=missing, UserName=missing),
        ),
        (
            "PutUserPolicy",
            lambda: client.put_user_policy(
                UserName=missing,
                PolicyName="p",
                PolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": []}),
            ),
        ),
        (
            "DeleteUserPolicy",
            lambda: client.delete_user_policy(UserName=missing, PolicyName="p"),
        ),
        (
            "PutGroupPolicy",
            lambda: client.put_group_policy(
                GroupName=missing,
                PolicyName="p",
                PolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": []}),
            ),
        ),
        (
            "DeleteGroupPolicy",
            lambda: client.delete_group_policy(GroupName=missing, PolicyName="p"),
        ),
        (
            "CreateAccessKey",
            lambda: client.create_access_key(UserName=missing),
        ),
        (
            "DeleteAccessKey",
            lambda: client.delete_access_key(
                UserName=missing, AccessKeyId="AKIAIOSFODNN7EXAMPLE"
            ),
        ),
    ]

    for op_name, fn in checks:
        exc = assert_raises(ClientError, fn)
        status, code = _assert_query_error_modeled(smithy_models, "iam", op_name, exc)
        assert (status, code) == (404, "NoSuchEntity"), (
            f"iam.{op_name} on missing entity returned {(status, code)}, expected (404, 'NoSuchEntity')"
        )


@pytest.mark.smithy
@pytest.mark.iam_account
def test_smithy_iam_duplicate_and_malformed_errors(smithy_models, iam_root):
    """Duplicate creates and malformed policies must return Smithy-modeled errors."""
    client, account_id = _require_iam_root()
    path = get_iam_path_prefix()
    role_name = make_iam_name("smithy-role-")
    user_name = make_iam_name("smithy-user-")
    group_name = make_iam_name("smithy-group-")
    trust = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": [f"arn:aws:iam::{account_id}:root"]},
            "Action": ["sts:AssumeRole"],
        }],
    })

    try:
        client.create_role(Path=path, RoleName=role_name, AssumeRolePolicyDocument=trust)
        exc = assert_raises(
            ClientError, client.create_role, Path=path, RoleName=role_name, AssumeRolePolicyDocument=trust
        )
        _, code = _assert_query_error_modeled(smithy_models, "iam", "CreateRole", exc)
        assert code == "EntityAlreadyExists"

        client.create_user(Path=path, UserName=user_name)
        exc = assert_raises(ClientError, client.create_user, Path=path, UserName=user_name)
        _, code = _assert_query_error_modeled(smithy_models, "iam", "CreateUser", exc)
        assert code == "EntityAlreadyExists"

        client.create_group(Path=path, GroupName=group_name)
        exc = assert_raises(ClientError, client.create_group, Path=path, GroupName=group_name)
        _, code = _assert_query_error_modeled(smithy_models, "iam", "CreateGroup", exc)
        assert code == "EntityAlreadyExists"

        exc = assert_raises(
            ClientError,
            client.put_role_policy,
            RoleName=role_name,
            PolicyName="bad",
            PolicyDocument="not-valid-json",
        )
        _, code = _assert_query_error_modeled(smithy_models, "iam", "PutRolePolicy", exc)
        assert code == "MalformedPolicyDocument"

        # UpdateUser rename onto an existing user name -> EntityAlreadyExists (409)
        other_user = make_iam_name("smithy-user2-")
        client.create_user(Path=path, UserName=other_user)
        try:
            exc = assert_raises(
                ClientError, client.update_user, UserName=other_user, NewUserName=user_name
            )
            status, code = _assert_query_error_modeled(smithy_models, "iam", "UpdateUser", exc)
            assert (status, code) == (409, "EntityAlreadyExists")
        finally:
            try:
                nuke_user(client, other_user)
            except Exception:
                pass
    finally:
        for cleanup in (
            lambda: nuke_role(client, role_name),
            lambda: nuke_user(client, user_name),
            lambda: nuke_group(client, group_name),
        ):
            try:
                cleanup()
            except Exception:
                pass


@pytest.mark.smithy
@pytest.mark.iam_account
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/81353 (PR #72501)
def test_smithy_iam_delete_conflict_errors(smithy_models, iam_root):
    """Deleting a non-empty role, group, or user-in-group must return Smithy DeleteConflict (409)."""
    client, account_id = _require_iam_root()
    path = get_iam_path_prefix()
    role_name = make_iam_name("smithy-delrole-")
    user_name = make_iam_name("smithy-deluser-")
    group_name = make_iam_name("smithy-delgroup-")
    trust = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": [f"arn:aws:iam::{account_id}:root"]},
            "Action": ["sts:AssumeRole"],
        }],
    })
    allow_all = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Action": "s3:*", "Resource": "*"}],
    })

    try:
        # 1. DeleteRole with inline policy -> DeleteConflict (409)
        client.create_role(Path=path, RoleName=role_name, AssumeRolePolicyDocument=trust)
        client.put_role_policy(RoleName=role_name, PolicyName="p1", PolicyDocument=allow_all)
        exc = assert_raises(ClientError, client.delete_role, RoleName=role_name)
        status, code = _assert_query_error_modeled(smithy_models, "iam", "DeleteRole", exc)
        assert (status, code) == (409, "DeleteConflict")

        # 2. DeleteGroup with member -> DeleteConflict (409)
        client.create_user(Path=path, UserName=user_name)
        client.create_group(Path=path, GroupName=group_name)
        client.add_user_to_group(GroupName=group_name, UserName=user_name)
        exc = assert_raises(ClientError, client.delete_group, GroupName=group_name)
        status, code = _assert_query_error_modeled(smithy_models, "iam", "DeleteGroup", exc)
        assert (status, code) == (409, "DeleteConflict")

        # 3. DeleteUser while still in a group -> DeleteConflict (409) (#81353)
        exc = assert_raises(ClientError, client.delete_user, UserName=user_name)
        status, code = _assert_query_error_modeled(smithy_models, "iam", "DeleteUser", exc)
        assert (status, code) == (409, "DeleteConflict")
    finally:
        for cleanup in (
            lambda: nuke_group(client, group_name),
            lambda: nuke_user(client, user_name),
            lambda: nuke_role(client, role_name),
        ):
            try:
                cleanup()
            except Exception:
                pass


@pytest.mark.smithy
@pytest.mark.iam_account
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/81354
def test_smithy_iam_concurrent_put_role_policy_only_modeled_errors(smithy_models, iam_root):
    """Concurrent PutRolePolicy calls must only return errors declared in PutRolePolicy's
    Smithy model (catches unlisted ConcurrentModification, #81354)."""
    assert "ConcurrentModification" not in smithy_models.allowed_query_errors("iam", "PutRolePolicy")
    client, account_id = _require_iam_root()
    path = get_iam_path_prefix()
    role_name = make_iam_name("smithy-race-")
    trust = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": [f"arn:aws:iam::{account_id}:root"]},
            "Action": ["sts:AssumeRole"],
        }],
    })
    policy_doc = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Action": "s3:GetObject", "Resource": "*"}],
    })

    client.create_role(Path=path, RoleName=role_name, AssumeRolePolicyDocument=trust)
    errors = []
    try:
        def _put(idx: int):
            c = get_iam_root_client()
            try:
                c.put_role_policy(RoleName=role_name, PolicyName=f"p{idx}", PolicyDocument=policy_doc)
            except ClientError as exc:
                errors.append(exc)

        with concurrent.futures.ThreadPoolExecutor(max_workers=24) as pool:
            futs = [pool.submit(_put, i) for i in range(48)]
            for f in futs:
                f.result()

        for exc in errors:
            _assert_query_error_modeled(smithy_models, "iam", "PutRolePolicy", exc)
    finally:
        try:
            nuke_role(client, role_name)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# 6. STS Smithy Error-Surface Conformance
# ---------------------------------------------------------------------------

@pytest.mark.smithy
@pytest.mark.test_of_sts
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/81352
def test_smithy_sts_assume_role_missing_role_error_modeled(smithy_models):
    """STS AssumeRole does NOT model NoSuchEntity in Smithy (#81352); assuming a
    missing role must return AccessDenied (403) or another modeled/common STS error."""
    assert "NoSuchEntity" not in smithy_models.allowed_query_errors("sts", "AssumeRole")
    sts = get_sts_client()
    missing_arn = "arn:aws:iam:::role/smithy-nonexistent-role"

    exc = assert_raises(
        ClientError,
        sts.assume_role,
        RoleArn=missing_arn,
        RoleSessionName="smithy-conformance",
    )
    status, code = _assert_query_error_modeled(smithy_models, "sts", "AssumeRole", exc)
    assert code == "AccessDenied" and status == 403, (
        f"sts.AssumeRole on missing role returned {(status, code)}, expected (403, 'AccessDenied')"
    )


@pytest.mark.smithy
@pytest.mark.test_of_sts
def test_smithy_sts_assume_role_malformed_policy_error(smithy_models, iam_root):
    """STS AssumeRole with a malformed session policy must return Smithy-modeled
    MalformedPolicyDocument (400)."""
    iam_client, account_id = _require_iam_root()
    path = get_iam_path_prefix()
    role_name = make_iam_name("smithy-sts-")
    trust = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": "*"},
            "Action": ["sts:AssumeRole"],
        }],
    })

    try:
        role_arn = iam_client.create_role(
            Path=path, RoleName=role_name, AssumeRolePolicyDocument=trust
        )["Role"]["Arn"]
        sts = get_sts_client()
        exc = assert_raises(
            ClientError,
            sts.assume_role,
            RoleArn=role_arn,
            RoleSessionName="smithy-bad-policy",
            Policy="not-valid-json",
        )
        status, code = _assert_query_error_modeled(smithy_models, "sts", "AssumeRole", exc)
        assert (status, code) == (400, "MalformedPolicyDocument")
    finally:
        try:
            nuke_role(iam_client, role_name)
        except Exception:
            pass


@pytest.mark.smithy
@pytest.mark.test_of_sts
def test_smithy_sts_invalid_duration_errors_modeled(smithy_models):
    """Out-of-range DurationSeconds on STS operations must return a modeled/common error."""
    sts = get_sts_client(config=Config(signature_version="s3v4", parameter_validation=False))

    exc = assert_raises(
        ClientError,
        sts.get_session_token,
        DurationSeconds=10,  # below AWS minimum of 900s
    )
    _assert_query_error_modeled(smithy_models, "sts", "GetSessionToken", exc)


@pytest.mark.smithy
@pytest.mark.test_of_sts
@pytest.mark.fails_on_rgw  # https://tracker.ceph.com/issues/84195
def test_smithy_sts_assume_role_malformed_arn_error_modeled(smithy_models):
    """STS AssumeRole with a malformed RoleArn must return a modeled/common STS error
    (e.g. ValidationError), not an unmodeled S3 error such as InvalidArgument."""
    sts = get_sts_client(config=Config(signature_version="s3v4", parameter_validation=False))

    exc = assert_raises(
        ClientError,
        sts.assume_role,
        RoleArn="not-a-valid-arn",
        RoleSessionName="smithy-bad-arn",
    )
    _assert_query_error_modeled(smithy_models, "sts", "AssumeRole", exc)
