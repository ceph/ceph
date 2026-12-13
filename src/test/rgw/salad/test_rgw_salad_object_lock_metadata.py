#!/usr/bin/env python3

"""Check mandatory SALAD current and exact object-lock metadata operations."""

import datetime
import json
import os
import subprocess
import time
from urllib.parse import urlsplit

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError


ENDPOINT = os.environ.get("RGW_SALAD_ENDPOINT", "http://127.0.0.1:8000")
ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "0555b35654ad1656d804")
SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q==")
OTHER_ACCESS_KEY = "salad-object-lock-access"
OTHER_SECRET_KEY = "salad-object-lock-secret"
ADMIN_SOCKET = os.environ.get(
    "RGW_SALAD_ADMIN_SOCKET", f"out/radosgw.{urlsplit(ENDPOINT).port or 80}.asok")


def set_option(name, value):
    subprocess.run(
        ["./bin/ceph", "--admin-daemon", ADMIN_SOCKET, "config", "set", name, value],
        check=True, stdout=subprocess.DEVNULL)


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


def error_result(error):
    return {
        "status": error.response["ResponseMetadata"]["HTTPStatusCode"],
        "code": error.response["Error"]["Code"]
    }


def retention_result(operation):
    try:
        response = operation()
        retention = response["Retention"]

        return {
            "status": response["ResponseMetadata"]["HTTPStatusCode"],
            "mode": retention["Mode"],
            "until": retention["RetainUntilDate"].isoformat()
        }
    except ClientError as error:
        return error_result(error)


def legal_hold_result(operation):
    try:
        response = operation()

        return {
            "status": response["ResponseMetadata"]["HTTPStatusCode"],
            "legal_hold": response["LegalHold"]["Status"]
        }
    except ClientError as error:
        return error_result(error)


def exercise_path(owner, other, locked_bucket, unlocked_bucket,
                  object_name, unconfigured_name, unlocked_name,
                  old_version):

    def retention(bucket, key, version_id=None, target=owner):
        arguments = {"Bucket": bucket, "Key": key}

        if version_id:
            arguments["VersionId"] = version_id

        return retention_result(lambda: target.get_object_retention(**arguments))

    def legal_hold(bucket, key, version_id=None, target=owner):
        arguments = {"Bucket": bucket, "Key": key}

        if version_id:
            arguments["VersionId"] = version_id

        return legal_hold_result(
            lambda: target.get_object_legal_hold(**arguments)
        )

    return {
        "retention": {
            "current": retention(locked_bucket, object_name),
            "exact": retention(locked_bucket, object_name, old_version),
            "unconfigured": retention(locked_bucket, unconfigured_name),
            "unlocked_bucket": retention(unlocked_bucket, unlocked_name),
            "missing_version": retention(
                locked_bucket, object_name, "missing-version"
            ),
            "missing": retention(locked_bucket, "missing"),
            "unauthorized": retention(
                locked_bucket, object_name, target=other
            )
        },
        "legal_hold": {
            "current": legal_hold(locked_bucket, object_name),
            "exact": legal_hold(locked_bucket, object_name, old_version),
            "unconfigured": legal_hold(locked_bucket, unconfigured_name),
            "unlocked_bucket": legal_hold(unlocked_bucket, unlocked_name),
            "missing_version": legal_hold(
                locked_bucket, object_name, "missing-version"
            ),
            "missing": legal_hold(locked_bucket, "missing"),
            "unauthorized": legal_hold(
                locked_bucket, object_name, target=other
            )
        }
    }


def remove_all_versions(s3, bucket):
    response = s3.list_object_versions(Bucket=bucket)

    for group in ("Versions", "DeleteMarkers"):
        for item in response.get(group, []):
            s3.delete_object(
                Bucket=bucket,
                Key=item["Key"],
                VersionId=item["VersionId"],
                BypassGovernanceRetention=True
            )


def main():
    owner = client()
    other = client(OTHER_ACCESS_KEY, OTHER_SECRET_KEY)
    suffix = f"{os.getpid()}-{time.time_ns()}"
    locked_bucket = f"salad-object-lock-{suffix}"
    unlocked_bucket = f"salad-object-lock-disabled-{suffix}"
    object_name = "versioned-object"
    unconfigured_name = "unconfigured"
    unlocked_name = "unlocked"
    other_uid = f"salad-object-lock-user-{suffix}"
    now = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
    old_until = now + datetime.timedelta(days=2)
    current_until = now + datetime.timedelta(days=3)
    user_created = False
    locked_bucket_created = False
    unlocked_bucket_created = False
    old_version = None

    try:
        create_user(other_uid)
        user_created = True
        owner.create_bucket(
            Bucket=locked_bucket, ObjectLockEnabledForBucket=True
        )
        locked_bucket_created = True
        owner.create_bucket(Bucket=unlocked_bucket)
        unlocked_bucket_created = True
        owner.put_bucket_versioning(
            Bucket=locked_bucket,
            VersioningConfiguration={"Status": "Enabled"}
        )
        old = owner.put_object(
            Bucket=locked_bucket, Key=object_name, Body=b"old object"
        )
        old_version = old["VersionId"]
        owner.put_object_retention(
            Bucket=locked_bucket,
            Key=object_name,
            VersionId=old_version,
            Retention={
                "Mode": "GOVERNANCE",
                "RetainUntilDate": old_until
            }
        )
        owner.put_object_legal_hold(
            Bucket=locked_bucket,
            Key=object_name,
            VersionId=old_version,
            LegalHold={"Status": "ON"}
        )
        owner.put_object(
            Bucket=locked_bucket, Key=object_name, Body=b"current object"
        )
        owner.put_object_retention(
            Bucket=locked_bucket,
            Key=object_name,
            Retention={
                "Mode": "GOVERNANCE",
                "RetainUntilDate": current_until
            }
        )
        owner.put_object_legal_hold(
            Bucket=locked_bucket,
            Key=object_name,
            LegalHold={"Status": "OFF"}
        )
        owner.put_object(
            Bucket=locked_bucket,
            Key=unconfigured_name,
            Body=b"no object-lock attributes"
        )
        owner.put_object(
            Bucket=unlocked_bucket, Key=unlocked_name, Body=b"unlocked"
        )

        reads = exercise_path(
            owner, other, locked_bucket, unlocked_bucket, object_name,
            unconfigured_name, unlocked_name, old_version
        )
        assert "GOVERNANCE" == reads["retention"]["current"]["mode"]
        assert (
            current_until.isoformat() ==
            reads["retention"]["current"]["until"]
        )
        assert (
            old_until.isoformat() ==
            reads["retention"]["exact"]["until"]
        )
        assert "OFF" == reads["legal_hold"]["current"]["legal_hold"]
        assert "ON" == reads["legal_hold"]["exact"]["legal_hold"]

        for operation in ("retention", "legal_hold"):
            assert 404 == reads[operation]["unconfigured"]["status"]
            assert 400 == reads[operation]["unlocked_bucket"]["status"]
            assert 404 == reads[operation]["missing_version"]["status"]
            assert 404 == reads[operation]["missing"]["status"]
            assert 403 == reads[operation]["unauthorized"]["status"]

        print(json.dumps({
            "salad": reads
        }, indent=2, sort_keys=True))
    finally:
        if old_version:
            owner.put_object_legal_hold(
                Bucket=locked_bucket,
                Key=object_name,
                VersionId=old_version,
                LegalHold={"Status": "OFF"}
            )

        if locked_bucket_created:
            remove_all_versions(owner, locked_bucket)
            owner.delete_bucket(Bucket=locked_bucket)

        if unlocked_bucket_created:
            remove_all_versions(owner, unlocked_bucket)
            owner.delete_bucket(Bucket=unlocked_bucket)

        if user_created:
            remove_user(other_uid)


if __name__ == "__main__":
    main()
