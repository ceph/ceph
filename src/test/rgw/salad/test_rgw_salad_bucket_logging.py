#!/usr/bin/env python3

"""Check mandatory SALAD GetBucketLogging and its retained enclosing services."""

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
OTHER_ACCESS_KEY = "salad-bucket-logging-access"
OTHER_SECRET_KEY = "salad-bucket-logging-secret"


def client(access_key=ACCESS_KEY, secret_key=SECRET_KEY, connections=16):
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            max_pool_connections=connections,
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


def remove_nonempty_bucket(s3, bucket):
    for _ in range(50):
        objects = s3.list_objects_v2(Bucket=bucket).get("Contents", [])

        if objects:
            s3.delete_objects(
                Bucket=bucket,
                Delete={"Objects": [{"Key": obj["Key"]} for obj in objects]}
            )

        try:
            s3.delete_bucket(Bucket=bucket)
            return
        except ClientError as error:
            if "BucketNotEmpty" != error.response["Error"]["Code"]:
                raise

            time.sleep(0.1)

    s3.delete_bucket(Bucket=bucket)


def put_target_policy(s3, target, source, prefix):
    source_account = s3.get_bucket_acl(Bucket=source)["Owner"]["ID"]
    policy = {
        "Version": "2012-10-17",
        "Statement": [{
            "Sid": "S3ServerAccessLogsPolicy",
            "Effect": "Allow",
            "Principal": {"Service": "logging.s3.amazonaws.com"},
            "Action": ["s3:PutObject"],
            "Resource": f"arn:aws:s3:::{target}/{prefix}",
            "Condition": {
                "ArnLike": {"aws:SourceArn": f"arn:aws:s3:::{source}"},
                "StringEquals": {"aws:SourceAccount": source_account}
            }
        }]
    }
    s3.put_bucket_policy(Bucket=target, Policy=json.dumps(policy))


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
    source = f"salad-bucket-logging-source-{suffix}"
    target = f"salad-bucket-logging-target-{suffix}"
    missing = f"salad-bucket-logging-missing-{suffix}"
    user = f"salad-bucket-logging-user-{suffix}"
    prefix = "logs/"
    created_user = False
    created_source = False
    created_target = False
    policy_created = False
    logging_enabled = False
    results = {}

    try:
        create_user(user)
        created_user = True
        owner.create_bucket(Bucket=source)
        created_source = True
        owner.create_bucket(Bucket=target)
        created_target = True

        results["absent"] = result_of(
            lambda: owner.get_bucket_logging(Bucket=source)
        )

        put_target_policy(owner, target, source, prefix)
        policy_created = True
        owner.put_bucket_logging(
            Bucket=source,
            BucketLoggingStatus={
                "LoggingEnabled": {
                    "TargetBucket": target,
                    "TargetPrefix": prefix
                }
            })
        logging_enabled = True

        results["present"] = result_of(
            lambda: owner.get_bucket_logging(Bucket=source)
        )
        results["missing_bucket"] = result_of(
            lambda: owner.get_bucket_logging(Bucket=missing)
        )
        results["unauthorized"] = result_of(
            lambda: other.get_bucket_logging(Bucket=source)
        )

        assert results["absent"] == {"status": 200, "value": {}}
        assert results["present"]["status"] == 200
        assert results["present"]["value"]["LoggingEnabled"][
            "TargetBucket"] == target
        assert results["present"]["value"]["LoggingEnabled"][
            "TargetPrefix"] == prefix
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
        if logging_enabled:
            owner.put_bucket_logging(
                Bucket=source, BucketLoggingStatus={})

        if policy_created:
            owner.delete_bucket_policy(Bucket=target)

        if created_source:
            owner.delete_bucket(Bucket=source)

        if created_target:
            remove_nonempty_bucket(owner, target)

        if created_user:
            remove_user(user)


if __name__ == "__main__":
    main()
