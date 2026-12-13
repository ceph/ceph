#!/usr/bin/env python3

"""Compare ordinary S3 HEAD behavior on the SAL and SALAD paths.

Run from a vstart build directory. Environment variables can override the
default RGW endpoint on port 8000 and its derived admin socket.
"""

import json
import os
import subprocess
import time
import urllib.parse

import boto3
from botocore import UNSIGNED
from botocore.client import Config
from botocore.exceptions import ClientError


ENDPOINT = os.environ.get("RGW_SALAD_ENDPOINT", "http://127.0.0.1:8000")
ENDPOINT_PORT = urllib.parse.urlparse(ENDPOINT).port
ADMIN_SOCKET = os.environ.get(
    "RGW_SALAD_ADMIN_SOCKET", f"out/radosgw.{ENDPOINT_PORT}.asok"
)
ACCESS_KEY = "0555b35654ad1656d804"
SECRET_KEY = "h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q=="
BUCKET = "salad-head-gate"
ROUTE = "rgw_salad_route_object_metadata"
FDB_ROUTE = "rgw_salad_fdb_metadata_authoritative_head"
SSE_ALGORITHM = "rgw_crypt_sse_algorithm"


def client(unsigned=False):
    signature = UNSIGNED if unsigned else "s3v4"

    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=None if unsigned else ACCESS_KEY,
        aws_secret_access_key=None if unsigned else SECRET_KEY,
        region_name="us-east-1",
        config=Config(
            signature_version=signature,
            s3={"addressing_style": "path"},
            retries={"max_attempts": 1, "mode": "standard"}
        )
    )


def set_option(name, value):
    subprocess.run(
        ["./bin/ceph", "--admin-daemon", ADMIN_SOCKET,
         "config", "set", name, value],
        check=True,
        stdout=subprocess.DEVNULL
    )
    time.sleep(0.1)


def set_route(enabled):
    set_option(ROUTE, "true" if enabled else "false")


def selected_headers(metadata):
    headers = metadata.get("HTTPHeaders", {})

    return {
        name: headers[name]
        for name in ("content-range", "x-amz-delete-marker", "x-amz-version-id")
        if name in headers
    }


def outcome(operation):
    try:
        response = operation()
    except ClientError as error:
        response = error.response
        metadata = response["ResponseMetadata"]

        return {
            "error": response["Error"]["Code"],
            "headers": selected_headers(metadata),
            "status": metadata["HTTPStatusCode"]
        }

    metadata = response["ResponseMetadata"]

    return {
        "checksum": response.get("ChecksumSHA256"),
        "content_length": response["ContentLength"],
        "content_type": response.get("ContentType"),
        "delete_marker": response.get("DeleteMarker"),
        "etag": response.get("ETag"),
        "headers": selected_headers(metadata),
        "last_modified": response["LastModified"].isoformat(),
        "metadata": response.get("Metadata"),
        "parts_count": response.get("PartsCount"),
        "sse_customer_algorithm": response.get("SSECustomerAlgorithm"),
        "sse_customer_key_md5": response.get("SSECustomerKeyMD5"),
        "status": metadata["HTTPStatusCode"],
        "version_id": response.get("VersionId")
    }


def compare(s3, name, arguments):
    set_route(False)
    sal = outcome(lambda: s3.head_object(**arguments))
    set_route(True)
    salad = outcome(lambda: s3.head_object(**arguments))
    assert sal == salad, {"case": name, "sal": sal, "salad": salad}

    return salad


def cleanup(s3):
    set_route(False)

    try:
        versions = s3.list_object_versions(Bucket=BUCKET)
    except ClientError:
        return

    objects = [
        {"Key": item["Key"], "VersionId": item["VersionId"]}
        for group in (versions.get("Versions", []),
                      versions.get("DeleteMarkers", []))
        for item in group
    ]

    if objects:
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objects})

    s3.delete_bucket(Bucket=BUCKET)


def main():
    s3 = client()
    anonymous = client(unsigned=True)
    results = {}

    try:
        set_option(FDB_ROUTE, "false")
        set_option(SSE_ALGORITHM, "aes-256-gcm")
        s3.create_bucket(Bucket=BUCKET)
        s3.put_bucket_versioning(
            Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"}
        )
        first = s3.put_object(Bucket=BUCKET, Key="object", Body=b"first")
        second = s3.put_object(
            Bucket=BUCKET,
            Key="object",
            Body=b"second value",
            ContentType="text/plain",
            Metadata={"salad-test": "present"},
            ChecksumAlgorithm="SHA256"
        )
        customer_key = "0123456789abcdef0123456789abcdef"
        s3.put_object(
            Bucket=BUCKET,
            Key="encrypted",
            Body=b"encrypted value",
            SSECustomerAlgorithm="AES256",
            SSECustomerKey=customer_key
        )
        upload = s3.create_multipart_upload(
            Bucket=BUCKET, Key="multipart"
        )
        part = s3.upload_part(
            Bucket=BUCKET,
            Key="multipart",
            UploadId=upload["UploadId"],
            PartNumber=1,
            Body=b"multipart value"
        )
        s3.complete_multipart_upload(
            Bucket=BUCKET,
            Key="multipart",
            UploadId=upload["UploadId"],
            MultipartUpload={
                "Parts": [{"ETag": part["ETag"], "PartNumber": 1}]
            }
        )
        s3.put_object(
            Bucket=BUCKET,
            Key="tag-authorized",
            Body=b"public through object tag",
            Tagging="access=allowed"
        )
        s3.put_object(
            Bucket=BUCKET,
            Key="tag-denied",
            Body=b"private through object tag",
            Tagging="access=denied"
        )
        policy = {
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": "*",
                "Action": "s3:GetObject",
                "Resource": f"arn:aws:s3:::{BUCKET}/*",
                "Condition": {
                    "StringEquals": {
                        "s3:ExistingObjectTag/access": "allowed"
                    }
                }
            }]
        }
        s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))

        cases = {
            "current": {"Bucket": BUCKET, "Key": "object"},
            "exact_version": {
                "Bucket": BUCKET,
                "Key": "object",
                "VersionId": first["VersionId"]
            },
            "range": {
                "Bucket": BUCKET,
                "Key": "object",
                "Range": "bytes=2-5"
            },
            "matching_etag": {
                "Bucket": BUCKET,
                "Key": "object",
                "IfMatch": second["ETag"]
            },
            "nonmatching_etag": {
                "Bucket": BUCKET,
                "Key": "object",
                "IfMatch": '"not-the-etag"'
            },
            "not_modified": {
                "Bucket": BUCKET,
                "Key": "object",
                "IfNoneMatch": second["ETag"]
            },
            "checksum": {
                "Bucket": BUCKET,
                "Key": "object",
                "ChecksumMode": "ENABLED"
            },
            "encrypted": {
                "Bucket": BUCKET,
                "Key": "encrypted",
                "SSECustomerAlgorithm": "AES256",
                "SSECustomerKey": customer_key
            },
            "multipart_fallback": {
                "Bucket": BUCKET,
                "Key": "multipart"
            },
            "wrong_expected_owner": {
                "Bucket": BUCKET,
                "Key": "object",
                "ExpectedBucketOwner": "not-the-owner"
            },
            "part_number_fallback": {
                "Bucket": BUCKET,
                "Key": "object",
                "PartNumber": 1
            },
            "missing": {"Bucket": BUCKET, "Key": "missing"},
            "missing_version": {
                "Bucket": BUCKET,
                "Key": "object",
                "VersionId": "missing-version"
            }
        }

        for name, arguments in cases.items():
            results[name] = compare(s3, name, arguments)

        results["tag_policy_allowed"] = compare(
            anonymous,
            "tag_policy_allowed",
            {"Bucket": BUCKET, "Key": "tag-authorized"}
        )
        results["tag_policy_denied"] = compare(
            anonymous,
            "tag_policy_denied",
            {"Bucket": BUCKET, "Key": "tag-denied"}
        )

        deletion = s3.delete_object(Bucket=BUCKET, Key="object")
        results["current_delete_marker"] = compare(
            s3, "current_delete_marker", {"Bucket": BUCKET, "Key": "object"}
        )
        results["exact_delete_marker"] = compare(
            s3,
            "exact_delete_marker",
            {
                "Bucket": BUCKET,
                "Key": "object",
                "VersionId": deletion["VersionId"]
            }
        )

        print(json.dumps({"results": results, "status": "passed"},
                         sort_keys=True))
    finally:
        cleanup(s3)
        set_option(SSE_ALGORITHM, "aes-256-cbc")


if __name__ == "__main__":
    main()
