#!/usr/bin/env python3

"""Compare bounded SALAD GETs with the ordinary SAL path on a vstart RGW."""

import base64
import hashlib
import json
import os
import subprocess
import threading
import time
import urllib.parse
from datetime import datetime, timedelta, timezone

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

from catalog_authority_test_support import transition_catalog_authority


ENDPOINT = os.environ.get("RGW_SALAD_ENDPOINT", "http://127.0.0.1:8000")
ENDPOINT_PORT = urllib.parse.urlparse(ENDPOINT).port
ADMIN_SOCKET = os.environ.get(
    "RGW_SALAD_ADMIN_SOCKET", f"out/radosgw.{ENDPOINT_PORT}.asok"
)
ACCESS_KEY = "0555b35654ad1656d804"
SECRET_KEY = "h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q=="
BUCKET = "salad-bounded-get-gate"
FDB_BUCKET = "salad-fdb-bounded-get-gate"
ROUTE = "rgw_salad_route_get_object"
TIMEOUT = "rgw_salad_object_read_timeout_msec"
TEST_FDB_AUTHORITY = os.environ.get(
    "RGW_SALAD_TEST_FDB_AUTHORITY", "false"
).lower() in {"1", "true", "yes"}
TRANSITION_TIMEOUT = float(
    os.environ.get("RGW_SALAD_TRANSITION_TIMEOUT_SECONDS", "30")
)


def client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            max_pool_connections=32,
            retries={"max_attempts": 2, "mode": "standard"},
        ),
    )


def set_option(name, value):
    subprocess.run(
        [
            "./bin/ceph",
            "--admin-daemon",
            ADMIN_SOCKET,
            "config",
            "set",
            name,
            value,
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    time.sleep(0.1)


def set_route(enabled):
    set_option(ROUTE, "true" if enabled else "false")


def invoke_object_request(operation, key, bucket, **arguments):
    try:
        response = operation(Bucket=bucket, Key=key, **arguments)
        body = response["Body"].read() if "Body" in response else None
        last_modified = response.get("LastModified")

        return {
            "status": response["ResponseMetadata"]["HTTPStatusCode"],
            "accept_ranges": response.get("AcceptRanges"),
            "body_sha256": hashlib.sha256(body).hexdigest()
            if body is not None else None,
            "body_length": len(body) if body is not None else None,
            "checksum_sha256": response.get("ChecksumSHA256"),
            "checksum_type": response.get("ChecksumType"),
            "content_length": response.get("ContentLength"),
            "content_range": response.get("ContentRange"),
            "content_type": response.get("ContentType"),
            "etag": response.get("ETag"),
            "last_modified": last_modified.isoformat()
            if last_modified else None,
            "metadata": response.get("Metadata"),
            "parts_count": response.get("PartsCount"),
            "sse_customer_algorithm": response.get("SSECustomerAlgorithm"),
            "sse_customer_key_md5": response.get("SSECustomerKeyMD5"),
            "version_id": response.get("VersionId"),
        }
    except ClientError as error:
        response = error.response
        headers = response["ResponseMetadata"].get("HTTPHeaders", {})

        return {
            "status": response["ResponseMetadata"]["HTTPStatusCode"],
            "code": response.get("Error", {}).get("Code"),
            "delete_marker": headers.get("x-amz-delete-marker"),
            "last_modified": headers.get("last-modified"),
            "version_id": headers.get("x-amz-version-id"),
        }


def get(s3, key, bucket=BUCKET, **arguments):
    return invoke_object_request(
        s3.get_object, key, bucket, **arguments
    )


def head_object(s3, key, bucket=BUCKET, **arguments):
    return invoke_object_request(
        s3.head_object, key, bucket, **arguments
    )


def compare(s3, label, key, bucket=BUCKET, operation=get, **arguments):
    set_route(False)
    sal = operation(s3, key, bucket=bucket, **arguments)
    set_route(True)
    salad = operation(s3, key, bucket=bucket, **arguments)
    assert sal == salad, json.dumps(
        {"case": label, "sal": sal, "salad": salad}, indent=2
    )

    return salad


def concurrent_overwrite_check(bucket=BUCKET):
    key = "concurrent"
    a = b"A" * (6 * 1024 * 1024)
    b = b"B" * (6 * 1024 * 1024)
    failures = []
    finished = threading.Event()
    writer_client = client()
    reader_client = client()

    def write():
        try:
            for index in range(20):
                body = a if 0 == index % 2 else b
                generation = body[:1].decode()
                writer_client.put_object(
                    Bucket=bucket,
                    Key=key,
                    Body=body,
                    Metadata={"generation": generation},
                )
        except Exception as error:
            failures.append(f"writer: {error}")
        finally:
            finished.set()

    def read():
        reads = 0

        try:
            while reads < 20 or not finished.is_set():
                response = reader_client.get_object(Bucket=bucket, Key=key)
                body = response["Body"].read()
                generation = response["Metadata"]["generation"].encode()
                expected = a if b"A" == generation else b

                if body != expected:
                    failures.append(
                        f"metadata/body mismatch: {generation!r}, {body[:1]!r}"
                    )
                    return

                etag = response["ETag"].strip('"')
                digest = hashlib.md5(body, usedforsecurity=False).hexdigest()

                if etag != digest:
                    failures.append("etag/body mismatch")
                    return

                reads += 1
        except Exception as error:
            failures.append(f"reader: {error}")

    set_route(True)
    writer_client.put_object(
        Bucket=bucket, Key=key, Body=a, Metadata={"generation": "A"}
    )
    writer = threading.Thread(target=write)
    reader = threading.Thread(target=read)
    writer.start()
    reader.start()
    writer.join()
    reader.join()
    assert not failures, failures


def deadline_check(s3):
    set_route(True)
    set_option(TIMEOUT, "1")
    failed = False

    try:
        outcome = get(s3, "large")
        failed = outcome["status"] != 200
    except Exception:
        # A deadline after response headers appears as an incomplete stream:
        failed = True
    finally:
        set_option(TIMEOUT, "0")

    assert failed, "the one-millisecond SALAD deadline did not stop a 12 MB GET"


def client_disconnect_check(s3):
    set_route(True)
    url = s3.generate_presigned_url(
        "get_object", Params={"Bucket": BUCKET, "Key": "large"}
    )
    request = subprocess.run(
        [
            "curl",
            "--silent",
            "--limit-rate",
            "1024",
            "--max-time",
            "0.25",
            "--output",
            "/dev/null",
            url,
        ],
        check=False,
        stderr=subprocess.DEVNULL,
    )

    assert request.returncode == 28, (
        f"the client-disconnect probe returned {request.returncode}, not a timeout"
    )
    assert get(s3, "small")["status"] == 200, "RGW failed after client disconnect"


def remove_bucket(s3, bucket=BUCKET):
    try:
        versions = s3.list_object_versions(Bucket=bucket)
    except ClientError:
        return

    objects = [
        {"Key": item["Key"], "VersionId": item["VersionId"]}
        for group in (versions.get("Versions", []), versions.get("DeleteMarkers", []))
        for item in group
    ]

    if objects:
        s3.delete_objects(Bucket=bucket, Delete={"Objects": objects})

    s3.delete_bucket(Bucket=bucket)


def populate_supported_bucket(s3, bucket):
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(
        Bucket=bucket, VersioningConfiguration={"Status": "Enabled"}
    )

    first = s3.put_object(
        Bucket=bucket,
        Key="small",
        Body=b"first-version",
        ContentType="text/plain",
        Metadata={"generation": "first"},
    )
    current_body = b"current-version-body"
    current = s3.put_object(
        Bucket=bucket,
        Key="small",
        Body=current_body,
        ContentType="text/example",
        Metadata={"generation": "current"},
    )
    s3.put_object(Bucket=bucket, Key="empty", Body=b"")
    s3.put_object(Bucket=bucket, Key="deleted", Body=b"deleted-version")
    delete_marker = s3.delete_object(Bucket=bucket, Key="deleted")

    large_body = bytes(range(251)) * 48000
    s3.put_object(Bucket=bucket, Key="large", Body=large_body)

    upload = s3.create_multipart_upload(Bucket=bucket, Key="multipart")
    upload_id = upload["UploadId"]
    part_bodies = [b"M" * (5 * 1024 * 1024), b"N" * (5 * 1024 * 1024)]
    parts = []

    for number, body in enumerate(part_bodies, 1):
        part = s3.upload_part(
            Bucket=bucket,
            Key="multipart",
            UploadId=upload_id,
            PartNumber=number,
            Body=body,
        )
        parts.append({"ETag": part["ETag"], "PartNumber": number})

    multipart = s3.complete_multipart_upload(
        Bucket=bucket,
        Key="multipart",
        UploadId=upload_id,
        MultipartUpload={"Parts": parts},
    )

    checksum_body = b"checksum-data" * 4096
    checksum = s3.put_object(
        Bucket=bucket,
        Key="checksum",
        Body=checksum_body,
        ChecksumAlgorithm="SHA256",
    )
    assert checksum.get("ChecksumSHA256") == base64.b64encode(
        hashlib.sha256(checksum_body).digest()
    ).decode()

    return {
        "first": first,
        "current": current,
        "current_body": current_body,
        "delete_marker": delete_marker,
        "large_body": large_body,
        "multipart": multipart,
        "part_bodies": part_bodies,
    }


def main():
    s3 = client()
    results = {}
    fdb_authoritative = False

    try:
        fixture = populate_supported_bucket(s3, BUCKET)
        first = fixture["first"]
        current = fixture["current"]
        current_body = fixture["current_body"]
        delete_marker = fixture["delete_marker"]
        large_body = fixture["large_body"]
        part_bodies = fixture["part_bodies"]

        customer_key = "0123456789abcdef0123456789abcdef"
        encrypted_body = b"encrypted-data" * 65536
        s3.put_object(
            Bucket=BUCKET,
            Key="encrypted",
            Body=encrypted_body,
            SSECustomerAlgorithm="AES256",
            SSECustomerKey=customer_key,
        )

        results["small"] = compare(s3, "small", "small")
        results["exact_version"] = compare(
            s3, "exact-version", "small", VersionId=first["VersionId"]
        )
        results["missing_version"] = compare(
            s3,
            "missing-version",
            "small",
            VersionId="definitely-not-a-version",
        )
        results["current_delete_marker"] = compare(
            s3, "current-delete-marker", "deleted"
        )
        results["exact_delete_marker"] = compare(
            s3,
            "exact-delete-marker",
            "deleted",
            VersionId=delete_marker["VersionId"],
        )
        results["range"] = compare(s3, "range", "small", Range="bytes=2-8")
        results["suffix"] = compare(s3, "suffix", "small", Range="bytes=-7")
        results["open_range"] = compare(
            s3, "open-range", "small", Range="bytes=8-"
        )
        results["unsatisfiable_range"] = compare(
            s3, "unsatisfiable-range", "small", Range="bytes=999-1000"
        )
        results["multiple_ranges"] = compare(
            s3, "multiple-ranges", "small", Range="bytes=0-1,3-4"
        )
        results["if_match"] = compare(
            s3, "if-match", "small", IfMatch=current["ETag"]
        )
        results["if_none_match"] = compare(
            s3, "if-none-match", "small", IfNoneMatch=current["ETag"]
        )
        results["if_modified_since"] = compare(
            s3,
            "if-modified-since",
            "small",
            IfModifiedSince=datetime.now(timezone.utc) + timedelta(days=1),
        )
        results["if_unmodified_since"] = compare(
            s3,
            "if-unmodified-since",
            "small",
            IfUnmodifiedSince=datetime.now(timezone.utc) - timedelta(days=1),
        )
        results["empty"] = compare(s3, "empty", "empty")
        results["empty_range"] = compare(
            s3, "empty-range", "empty", Range="bytes=0-1"
        )
        results["missing"] = compare(s3, "missing", "missing")
        results["large"] = compare(s3, "large", "large")
        results["large_tail"] = compare(
            s3, "large-tail", "large", Range="bytes=9000000-9004095"
        )
        results["multipart"] = compare(s3, "multipart", "multipart")
        results["multipart_tail"] = compare(
            s3, "multipart-tail", "multipart", Range="bytes=8000000-8004095"
        )
        results["multipart_part"] = compare(
            s3, "multipart-part", "multipart", PartNumber=1
        )
        results["multipart_part_two"] = compare(
            s3, "multipart-part-two", "multipart", PartNumber=2
        )
        results["multipart_part_head"] = compare(
            s3, "multipart-part-head", "multipart",
            operation=head_object, PartNumber=1
        )
        results["multipart_part_exact"] = compare(
            s3, "multipart-part-exact", "multipart", PartNumber=1,
            VersionId=fixture["multipart"]["VersionId"]
        )
        results["multipart_part_exact_head"] = compare(
            s3, "multipart-part-exact-head", "multipart",
            operation=head_object, PartNumber=1,
            VersionId=fixture["multipart"]["VersionId"]
        )
        results["multipart_part_missing"] = compare(
            s3, "multipart-part-missing", "multipart", PartNumber=3
        )
        results["ordinary_part_one"] = compare(
            s3, "ordinary-part-one", "small", PartNumber=1
        )
        results["checksum"] = compare(
            s3, "checksum", "checksum", ChecksumMode="ENABLED"
        )
        results["encrypted"] = compare(
            s3,
            "encrypted",
            "encrypted",
            SSECustomerAlgorithm="AES256",
            SSECustomerKey=customer_key,
        )
        results["encrypted_range"] = compare(
            s3,
            "encrypted-range",
            "encrypted",
            Range="bytes=11-4097",
            SSECustomerAlgorithm="AES256",
            SSECustomerKey=customer_key,
        )
        deadline_check(s3)
        results["deadline"] = "stopped"
        client_disconnect_check(s3)
        results["client_disconnect"] = "survived"
        concurrent_overwrite_check()
        results["concurrent_overwrite"] = "consistent"

        if TEST_FDB_AUTHORITY:
            fdb_fixture = populate_supported_bucket(s3, FDB_BUCKET)
            foundationdb_expected = {
                "small": compare(
                    s3, "fdb-small", "small", bucket=FDB_BUCKET
                ),
                "exact_version": compare(
                    s3, "fdb-exact-version", "small", bucket=FDB_BUCKET,
                    VersionId=fdb_fixture["first"]["VersionId"]
                ),
                "current_delete_marker": compare(
                    s3, "fdb-current-delete-marker", "deleted",
                    bucket=FDB_BUCKET
                ),
                "exact_delete_marker": compare(
                    s3, "fdb-exact-delete-marker", "deleted",
                    bucket=FDB_BUCKET,
                    VersionId=fdb_fixture["delete_marker"]["VersionId"]
                ),
                "range": compare(
                    s3, "fdb-range", "small", bucket=FDB_BUCKET,
                    Range="bytes=2-8"
                ),
                "suffix": compare(
                    s3, "fdb-suffix", "small", bucket=FDB_BUCKET,
                    Range="bytes=-7"
                ),
                "open_range": compare(
                    s3, "fdb-open-range", "small", bucket=FDB_BUCKET,
                    Range="bytes=8-"
                ),
                "empty": compare(
                    s3, "fdb-empty", "empty", bucket=FDB_BUCKET
                ),
                "missing": compare(
                    s3, "fdb-missing", "missing", bucket=FDB_BUCKET
                ),
                "large": compare(
                    s3, "fdb-large", "large", bucket=FDB_BUCKET
                ),
                "large_tail": compare(
                    s3, "fdb-large-tail", "large", bucket=FDB_BUCKET,
                    Range="bytes=9000000-9004095"
                ),
                "multipart": compare(
                    s3, "fdb-multipart", "multipart", bucket=FDB_BUCKET
                ),
                "multipart_tail": compare(
                    s3, "fdb-multipart-tail", "multipart",
                    bucket=FDB_BUCKET, Range="bytes=8000000-8004095"
                ),
                "multipart_part": compare(
                    s3, "fdb-multipart-part", "multipart",
                    bucket=FDB_BUCKET, PartNumber=1
                ),
                "multipart_part_two": compare(
                    s3, "fdb-multipart-part-two", "multipart",
                    bucket=FDB_BUCKET, PartNumber=2
                ),
                "multipart_part_head": compare(
                    s3, "fdb-multipart-part-head", "multipart",
                    bucket=FDB_BUCKET, operation=head_object, PartNumber=1
                ),
                "multipart_part_missing": compare(
                    s3, "fdb-multipart-part-missing", "multipart",
                    bucket=FDB_BUCKET, PartNumber=3
                ),
                "ordinary_part_one": compare(
                    s3, "fdb-ordinary-part-one", "small",
                    bucket=FDB_BUCKET, PartNumber=1
                ),
                "checksum": compare(
                    s3, "fdb-checksum", "checksum", bucket=FDB_BUCKET,
                    ChecksumMode="ENABLED"
                )
            }
            results["foundationdb_transition"] = transition_catalog_authority(
                FDB_BUCKET, "foundationdb", timeout=TRANSITION_TIMEOUT
            )
            fdb_authoritative = True
            set_route(True)
            foundationdb = {
                "small": get(s3, "small", bucket=FDB_BUCKET),
                "exact_version": get(
                    s3, "small", bucket=FDB_BUCKET,
                    VersionId=fdb_fixture["first"]["VersionId"]
                ),
                "current_delete_marker": get(
                    s3, "deleted", bucket=FDB_BUCKET
                ),
                "exact_delete_marker": get(
                    s3, "deleted", bucket=FDB_BUCKET,
                    VersionId=fdb_fixture["delete_marker"]["VersionId"]
                ),
                "range": get(
                    s3, "small", bucket=FDB_BUCKET, Range="bytes=2-8"
                ),
                "suffix": get(
                    s3, "small", bucket=FDB_BUCKET, Range="bytes=-7"
                ),
                "open_range": get(
                    s3, "small", bucket=FDB_BUCKET, Range="bytes=8-"
                ),
                "empty": get(s3, "empty", bucket=FDB_BUCKET),
                "missing": get(s3, "missing", bucket=FDB_BUCKET),
                "large": get(s3, "large", bucket=FDB_BUCKET),
                "large_tail": get(
                    s3, "large", bucket=FDB_BUCKET,
                    Range="bytes=9000000-9004095"
                ),
                "multipart": get(s3, "multipart", bucket=FDB_BUCKET),
                "multipart_tail": get(
                    s3, "multipart", bucket=FDB_BUCKET,
                    Range="bytes=8000000-8004095"
                ),
                "multipart_part": get(
                    s3, "multipart", bucket=FDB_BUCKET, PartNumber=1
                ),
                "multipart_part_two": get(
                    s3, "multipart", bucket=FDB_BUCKET, PartNumber=2
                ),
                "multipart_part_head": head_object(
                    s3, "multipart", bucket=FDB_BUCKET, PartNumber=1
                ),
                "multipart_part_missing": get(
                    s3, "multipart", bucket=FDB_BUCKET, PartNumber=3
                ),
                "ordinary_part_one": get(
                    s3, "small", bucket=FDB_BUCKET, PartNumber=1
                ),
                "checksum": get(
                    s3, "checksum", bucket=FDB_BUCKET,
                    ChecksumMode="ENABLED"
                )
            }

            for name, observed in foundationdb.items():
                assert foundationdb_expected[name] == observed, {
                    "case": name,
                    "rados": foundationdb_expected[name],
                    "foundationdb": observed
                }

            unsupported = {
                "conditional": get(
                    s3, "small", bucket=FDB_BUCKET,
                    IfMatch=foundationdb_expected["small"]["etag"]
                )
            }

            for name, observed in unsupported.items():
                assert 500 <= observed["status"], {
                    "case": name,
                    "unexpected_foundationdb_response": observed
                }

            conditional_missing = get(
                s3, "missing", bucket=FDB_BUCKET,
                IfMatch=foundationdb_expected["small"]["etag"]
            )
            assert foundationdb_expected["missing"] == conditional_missing

            concurrent_overwrite_check(FDB_BUCKET)
            results["foundationdb_concurrent_overwrite"] = "consistent"
            results["foundationdb"] = foundationdb
            results["foundationdb_conditional_missing"] = conditional_missing
            results["foundationdb_unsupported"] = unsupported

        assert results["small"]["body_length"] == len(current_body)
        assert results["large"]["body_length"] == len(large_body)
        assert results["large_tail"]["body_length"] == 4096
        assert results["multipart"]["body_length"] == sum(map(len, part_bodies))
        assert results["multipart_part"]["body_length"] == len(part_bodies[0])
        assert results["multipart_part"]["parts_count"] == len(part_bodies)
        assert results["multipart_part_two"]["body_length"] == len(part_bodies[1])
        assert results["multipart_part_two"]["parts_count"] == len(part_bodies)
        assert results["multipart_part_head"]["content_length"] == len(part_bodies[0])
        assert results["multipart_part_head"]["parts_count"] == len(part_bodies)
        assert results["multipart_part_exact"]["body_length"] == len(part_bodies[0])
        assert results["multipart_part_exact_head"]["content_length"] == len(part_bodies[0])
        for name in ("multipart_part", "multipart_part_two", "multipart_part_head",
                     "multipart_part_exact", "multipart_part_exact_head"):
            assert results[name]["version_id"] is None
        assert results["multipart_part_missing"]["status"] == 400
        assert results["multipart_part_missing"]["code"] == "InvalidPart"
        assert results["ordinary_part_one"]["body_length"] == len(current_body)
        assert results["ordinary_part_one"]["parts_count"] is None
        assert results["multipart_tail"]["body_length"] == 4096
        assert results["empty_range"]["status"] == 416
        assert results["if_none_match"]["status"] == 304
        assert results["if_modified_since"]["status"] == 304
        assert results["if_unmodified_since"]["status"] == 412
        assert results["unsatisfiable_range"]["status"] == 416

        print(json.dumps({"cases": sorted(results), "status": "passed"}))
    finally:
        set_route(False)

        # The optional FDB-authority case runs in a disposable vstart cluster.
        # Leave its enrolled bucket for cluster teardown rather than changing
        # authority merely for cleanup:
        remove_bucket(s3)

        if not fdb_authoritative:
            remove_bucket(s3, FDB_BUCKET)


if __name__ == "__main__":
    main()
