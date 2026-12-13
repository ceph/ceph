#!/usr/bin/env python3

"""Check mandatory native S3 GetBucketPolicy behavior."""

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
OTHER_ACCESS_KEY = "salad-bucket-policy-access"
OTHER_SECRET_KEY = "salad-bucket-policy-secret"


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


def delete_policy(s3, bucket):
    try:
        s3.delete_bucket_policy(Bucket=bucket)
    except ClientError as error:
        if error.response["Error"]["Code"] != "NoSuchBucketPolicy":
            raise


def policy_for(bucket):
    return json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": "*"},
            "Action": "s3:ListBucket",
            "Resource": f"arn:aws:s3:::{bucket}",
            "Condition": {
                "IpAddress": {"aws:SourceIp": "10.0.0.0/32"}
            }
        }]
    })


def result_of(operation):
    try:
        response = operation()

        return {
            "status": response["ResponseMetadata"]["HTTPStatusCode"],
            "policy": response["Policy"]
        }
    except ClientError as error:
        return {
            "status": error.response["ResponseMetadata"]["HTTPStatusCode"],
            "code": error.response["Error"]["Code"]
        }


def main():
    owner = client()
    other = client(OTHER_ACCESS_KEY, OTHER_SECRET_KEY)
    suffix = f"{os.getpid()}-{time.time_ns()}"
    bucket = f"salad-bucket-policy-{suffix}"
    missing = f"salad-missing-policy-{suffix}"
    user = f"salad-bucket-policy-user-{suffix}"
    created_user = False
    created_bucket = False
    results = {}

    try:
        create_user(user)
        created_user = True
        owner.create_bucket(Bucket=bucket)
        created_bucket = True

        results["absent"] = result_of(
            lambda: owner.get_bucket_policy(Bucket=bucket))

        owner.put_bucket_policy(Bucket=bucket, Policy=policy_for(bucket))
        results["present"] = result_of(
            lambda: owner.get_bucket_policy(Bucket=bucket))
        results["missing_bucket"] = result_of(
            lambda: owner.get_bucket_policy(Bucket=missing))
        results["unauthorized"] = result_of(
            lambda: other.get_bucket_policy(Bucket=bucket))

        assert results["absent"] == {
            "status": 404,
            "code": "NoSuchBucketPolicy"
        }
        assert results["present"] == {
            "status": 200,
            "policy": policy_for(bucket)
        }
        assert 404 == results["missing_bucket"]["status"]
        assert "NoSuchBucket" == results["missing_bucket"]["code"]
        assert 403 == results["unauthorized"]["status"]

        print(json.dumps(results, indent=2, sort_keys=True))
    finally:
        if created_bucket:
            delete_policy(owner, bucket)
            owner.delete_bucket(Bucket=bucket)

        if created_user:
            remove_user(user)


if __name__ == "__main__":
    main()
