#!/usr/bin/env python3

"""Check mandatory native S3 bucket policy-status behavior."""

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
OTHER_ACCESS_KEY = "salad-policy-status-access"
OTHER_SECRET_KEY = "salad-policy-status-secret"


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


def policy(bucket, public):
    statement = {
        "Effect": "Allow",
        "Principal": {"AWS": "*"},
        "Action": "s3:ListBucket",
        "Resource": f"arn:aws:s3:::{bucket}"
    }

    if not public:
        statement["Condition"] = {
            "IpAddress": {"aws:SourceIp": "10.0.0.0/32"}
        }

    return json.dumps({
        "Version": "2012-10-17",
        "Statement": [statement]
    })


def result_of(operation):
    try:
        response = operation()

        return {
            "status": response["ResponseMetadata"]["HTTPStatusCode"],
            "public": response["PolicyStatus"]["IsPublic"]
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
    bucket = f"salad-policy-status-{suffix}"
    missing = f"{bucket}-missing"
    other_uid = f"salad-policy-status-user-{suffix}"
    user_created = False
    bucket_created = False

    try:
        create_user(other_uid)
        user_created = True
        owner.create_bucket(Bucket=bucket)
        bucket_created = True

        owner.put_bucket_policy(Bucket=bucket, Policy=policy(bucket, False))
        private = {
            "owner": result_of(
                lambda: owner.get_bucket_policy_status(Bucket=bucket)
            ),
            "missing": result_of(
                lambda: owner.get_bucket_policy_status(Bucket=missing)
            ),
            "unauthorized": result_of(
                lambda: other.get_bucket_policy_status(Bucket=bucket)
            )
        }
        assert private["owner"] == {"status": 200, "public": False}
        assert 404 == private["missing"]["status"]
        assert 403 == private["unauthorized"]["status"]

        owner.put_bucket_policy(Bucket=bucket, Policy=policy(bucket, True))
        public_policy = result_of(
            lambda: owner.get_bucket_policy_status(Bucket=bucket)
        )
        assert public_policy == {"status": 200, "public": True}

        delete_policy(owner, bucket)
        owner.put_bucket_acl(Bucket=bucket, ACL="public-read")
        public_acl = result_of(
            lambda: owner.get_bucket_policy_status(Bucket=bucket)
        )
        assert public_acl == {"status": 200, "public": True}

        print(json.dumps({
            "private": private,
            "public_acl": public_acl,
            "public_policy": public_policy
        }, indent=2, sort_keys=True))
    finally:
        if bucket_created:
            owner.put_bucket_acl(Bucket=bucket, ACL="private")
            delete_policy(owner, bucket)
            owner.delete_bucket(Bucket=bucket)

        if user_created:
            remove_user(other_uid)


if __name__ == "__main__":
    main()
