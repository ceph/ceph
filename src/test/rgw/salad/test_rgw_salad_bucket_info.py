#!/usr/bin/env python3

"""Check native HeadBucket and location GET, preserving the separate statistics form."""

import json
import os
import subprocess
import time

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError


ENDPOINT = os.environ.get("RGW_SALAD_ENDPOINT", "http://127.0.0.1:8000")
ACCESS_KEY = "0555b35654ad1656d804"
SECRET_KEY = "h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q=="
OTHER_ACCESS_KEY = "salad-bucket-info-access"
OTHER_SECRET_KEY = "salad-bucket-info-secret"


def client(access_key=ACCESS_KEY, secret_key=SECRET_KEY):
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            max_pool_connections=16,
            retries={"max_attempts": 1, "mode": "standard"}
        )
    )


def create_user(uid):
    subprocess.run(
        ["./bin/radosgw-admin", "-c", "ceph.conf", "user", "create",
         "--uid", uid, "--display-name", uid,
         "--access-key", OTHER_ACCESS_KEY,
         "--secret-key", OTHER_SECRET_KEY],
        check=True,
        stdout=subprocess.DEVNULL
    )


def remove_user(uid):
    subprocess.run(
        ["./bin/radosgw-admin", "-c", "ceph.conf", "user", "rm",
         "--uid", uid, "--purge-data"],
        check=True,
        stdout=subprocess.DEVNULL
    )


def result_of(operation):
    try:
        response = operation()
    except ClientError as error:
        return {
            "status": error.response["ResponseMetadata"]["HTTPStatusCode"],
            "code": error.response["Error"]["Code"]
        }

    metadata = response["ResponseMetadata"]
    headers = metadata.get("HTTPHeaders", {})

    return {
        "status": metadata["HTTPStatusCode"],
        "code": None,
        "location": response.get("LocationConstraint"),
        "quota": {
            name: value for name, value in headers.items()
            if name.startswith("x-rgw-quota-")
        }
    }


def signed_stats_head(bucket):
    completed = subprocess.run(
        ["curl", "--silent", "--show-error", "--head",
         "--aws-sigv4", "aws:amz:us-east-1:s3",
         "--user", f"{ACCESS_KEY}:{SECRET_KEY}",
         "--write-out", "status:%{http_code}\n",
         f"{ENDPOINT}/{bucket}?read-stats"],
        check=True,
        capture_output=True,
        text=True
    )
    lines = completed.stdout.splitlines()
    headers = {}

    for line in lines:
        if ":" not in line:
            continue

        name, value = line.split(":", 1)
        headers[name.lower()] = value.strip()

    status = next(
        int(line.removeprefix("status:"))
        for line in reversed(lines)
        if line.startswith("status:")
    )

    return {
        "status": status,
        "objects": headers.get("x-rgw-object-count"),
        "bytes": headers.get("x-rgw-bytes-used")
    }


def exercise_path(owner, other, bucket, missing):
    return {
        "head": result_of(lambda: owner.head_bucket(Bucket=bucket)),
        "location": result_of(
            lambda: owner.get_bucket_location(Bucket=bucket)
        ),
        "missing_head": result_of(
            lambda: owner.head_bucket(Bucket=missing)
        ),
        "missing_location": result_of(
            lambda: owner.get_bucket_location(Bucket=missing)
        ),
        "unauthorized_head": result_of(
            lambda: other.head_bucket(Bucket=bucket)
        ),
        "unauthorized_location": result_of(
            lambda: other.get_bucket_location(Bucket=bucket)
        ),
        "read_stats": signed_stats_head(bucket)
    }


def main():
    owner = client()
    other = client(OTHER_ACCESS_KEY, OTHER_SECRET_KEY)
    suffix = f"{os.getpid()}-{time.time_ns()}"
    bucket = f"salad-bucket-info-{suffix}"
    missing = f"{bucket}-missing"
    other_uid = f"salad-bucket-info-user-{suffix}"
    user_created = False
    bucket_created = False

    try:
        create_user(other_uid)
        user_created = True
        owner.create_bucket(Bucket=bucket)
        bucket_created = True

        result = exercise_path(owner, other, bucket, missing)

        assert 200 == result["head"]["status"]
        assert 200 == result["location"]["status"]
        assert 404 == result["missing_head"]["status"]
        assert 404 == result["missing_location"]["status"]
        assert 403 == result["unauthorized_head"]["status"]
        assert 403 == result["unauthorized_location"]["status"]
        assert result["read_stats"] == {
            "status": 200,
            "objects": "0",
            "bytes": "0"
        }, result["read_stats"]

        print(json.dumps(result, indent=2, sort_keys=True))
    finally:

        if bucket_created:
            owner.delete_bucket(Bucket=bucket)

        if user_created:
            remove_user(other_uid)


if __name__ == "__main__":
    main()
