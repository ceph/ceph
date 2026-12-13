#!/usr/bin/env python3

"""Check mandatory native S3 GetBucketReplication behavior."""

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
OTHER_ACCESS_KEY = "salad-bucket-replication-access"
OTHER_SECRET_KEY = "salad-bucket-replication-secret"
ENABLED_GROUP = "s3-bucket-replication:enabled"
DISABLED_GROUP = "s3-bucket-replication:disabled"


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


def admin(*arguments):
    subprocess.run(
        ["./bin/radosgw-admin", "-c", "ceph.conf", *arguments],
        check=True,
        stdout=subprocess.DEVNULL
    )


def seed_replication(source, destination):
    admin(
        "sync", "group", "create", "--bucket", source,
        "--group-id", ENABLED_GROUP, "--status", "enabled"
    )
    admin(
        "sync", "group", "pipe", "create", "--bucket", source,
        "--group-id", ENABLED_GROUP, "--pipe-id", "enabled-rule",
        "--source-zone-ids", "*", "--dest-zone-ids", "*",
        "--dest-bucket", destination, "--prefix", "objects/",
        "--priority", "1", "--storage-class", "STANDARD"
    )
    admin(
        "sync", "group", "create", "--bucket", source,
        "--group-id", DISABLED_GROUP, "--status", "allowed"
    )
    admin(
        "sync", "group", "pipe", "create", "--bucket", source,
        "--group-id", DISABLED_GROUP, "--pipe-id", "disabled-rule",
        "--source-zone-ids", "*", "--dest-zone-ids", "*",
        "--dest-bucket", destination, "--prefix", "archive/",
        "--priority", "2"
    )


def result_of(operation):
    try:
        response = operation()

        return {
            "status": response["ResponseMetadata"]["HTTPStatusCode"],
            "value": {
                name: value for name, value in response.items()
                if "ResponseMetadata" != name
            }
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
    source = f"salad-bucket-replication-source-{suffix}"
    destination = f"salad-bucket-replication-destination-{suffix}"
    missing = f"salad-bucket-replication-missing-{suffix}"
    user = f"salad-bucket-replication-user-{suffix}"
    created_user = False
    created_source = False
    created_destination = False
    results = {}

    try:
        create_user(user)
        created_user = True
        owner.create_bucket(Bucket=source)
        created_source = True
        owner.create_bucket(Bucket=destination)
        created_destination = True

        results["absent"] = result_of(
            lambda: owner.get_bucket_replication(Bucket=source)
        )

        # A single-zone vstart cluster uses the legacy zonegroup policy, so
        # seed the bucket-local policy that GetBucketReplication reads.
        seed_replication(source, destination)

        results["present"] = result_of(
            lambda: owner.get_bucket_replication(Bucket=source)
        )
        results["missing_bucket"] = result_of(
            lambda: owner.get_bucket_replication(Bucket=missing)
        )
        results["unauthorized"] = result_of(
            lambda: other.get_bucket_replication(Bucket=source)
        )

        assert results["present"]["status"] == 200
        configuration = results["present"]["value"]["ReplicationConfiguration"]
        assert len(configuration["Rules"]) == 2
        assert results["missing_bucket"] == {
            "status": 404,
            "code": "NoSuchBucket"
        }
        assert results["unauthorized"] == {
            "status": 403,
            "code": "AccessDenied"
        }

        print(json.dumps(results, indent=2, sort_keys=True))
    finally:
        if created_source:
            owner.delete_bucket(Bucket=source)

        if created_destination:
            owner.delete_bucket(Bucket=destination)

        if created_user:
            remove_user(user)


if __name__ == "__main__":
    main()
