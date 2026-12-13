#!/usr/bin/env python3

"""Check mandatory native bucket-versioning operations."""

import concurrent.futures
import json
import os

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError


ENDPOINT = os.environ.get("RGW_SALAD_ENDPOINT", "http://127.0.0.1:8000")
ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "0555b35654ad1656d804")
SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q==")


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
            max_pool_connections=16,
            retries={"max_attempts": 1, "mode": "standard"}
        )
    )


def error_status(operation):
    try:
        operation()
    except ClientError as error:
        return error.response["ResponseMetadata"]["HTTPStatusCode"]

    return 200


def visible_configuration(s3, bucket):
    response = s3.get_bucket_versioning(Bucket=bucket)

    return {
        key: response[key]
        for key in ("Status", "MFADelete")
        if key in response
    }


def exercise_path(s3, name):
    s3.create_bucket(Bucket=name)

    try:
        initial = visible_configuration(s3, name)
        enabled_response = s3.put_bucket_versioning(
            Bucket=name,
            VersioningConfiguration={"Status": "Enabled"}
        )
        enabled_state = visible_configuration(s3, name)
        suspended_response = s3.put_bucket_versioning(
            Bucket=name,
            VersioningConfiguration={"Status": "Suspended"}
        )
        suspended_state = visible_configuration(s3, name)

        missing = f"{name}-missing"
        missing_get = error_status(
            lambda: s3.get_bucket_versioning(Bucket=missing)
        )
        missing_put = error_status(lambda: s3.put_bucket_versioning(
            Bucket=missing,
            VersioningConfiguration={"Status": "Enabled"}
        ))

        return {
            "initial": initial,
            "enable_status": enabled_response["ResponseMetadata"][
                "HTTPStatusCode"
            ],
            "enabled": enabled_state,
            "suspend_status": suspended_response["ResponseMetadata"][
                "HTTPStatusCode"
            ],
            "suspended": suspended_state,
            "missing_get": missing_get,
            "missing_put": missing_put
        }
    finally:
        s3.delete_bucket(Bucket=name)


def object_lock_case(s3, name):
    s3.create_bucket(Bucket=name, ObjectLockEnabledForBucket=True)

    try:
        return error_status(lambda: s3.put_bucket_versioning(
            Bucket=name,
            VersioningConfiguration={"Status": "Suspended"}
        ))
    finally:
        s3.delete_bucket(Bucket=name)


def concurrent_case(s3, name):
    s3.create_bucket(Bucket=name)

    def update(index):
        status = "Enabled" if 0 == index % 2 else "Suspended"

        return client().put_bucket_versioning(
            Bucket=name,
            VersioningConfiguration={"Status": status}
        )["ResponseMetadata"]["HTTPStatusCode"]

    try:
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=8
        ) as executor:
            statuses = list(executor.map(update, range(24)))

        assert all(200 == status for status in statuses), statuses
        assert visible_configuration(s3, name)["Status"] in (
            "Enabled", "Suspended"
        )
    finally:
        s3.delete_bucket(Bucket=name)


def main():
    s3 = client()
    native = exercise_path(s3, "salad-versioning-gate")
    assert native["initial"] == {}
    assert native["enable_status"] == native["suspend_status"] == 200
    assert native["enabled"]["Status"] == "Enabled"
    assert native["suspended"]["Status"] == "Suspended"
    assert native["missing_get"] == native["missing_put"] == 404
    lock_status = object_lock_case(s3, "salad-versioning-lock")
    assert lock_status == 409
    concurrent_case(s3, "salad-versioning-concurrent")
    print(json.dumps({
        "path": "salad", "native": native, "object_lock_status": lock_status,
        "concurrent_updates": 24
    }, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
