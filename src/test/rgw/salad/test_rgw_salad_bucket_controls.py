#!/usr/bin/env python3

"""Check mandatory S3 bucket controls; requires rgw_enable_static_website=true."""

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
OTHER_ACCESS_KEY = "salad-bucket-controls-access"
OTHER_SECRET_KEY = "salad-bucket-controls-secret"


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


def result_of(operation, response_fields=None):
    try:
        response = operation()
        result = {
            "status": response["ResponseMetadata"]["HTTPStatusCode"]
        }

        if isinstance(response_fields, str):
            result["value"] = response[response_fields]

        if isinstance(response_fields, tuple):
            result["value"] = {
                field: response[field] for field in response_fields
            }

        return result
    except ClientError as error:
        return {
            "status": error.response["ResponseMetadata"]["HTTPStatusCode"],
            "code": error.response["Error"]["Code"]
        }


def main():
    owner = client()
    other = client(OTHER_ACCESS_KEY, OTHER_SECRET_KEY)
    suffix = f"{os.getpid()}-{time.time_ns()}"
    bucket = f"salad-bucket-controls-{suffix}"
    locked_bucket = f"salad-locked-bucket-controls-{suffix}"
    missing = f"salad-missing-controls-{suffix}"
    user = f"salad-bucket-controls-user-{suffix}"
    ownership = {
        "Rules": [{"ObjectOwnership": "BucketOwnerEnforced"}]
    }
    encryption = {
        "Rules": [{
            "ApplyServerSideEncryptionByDefault": {
                "SSEAlgorithm": "AES256"
            }
        }]
    }
    website = {
        "ErrorDocument": {"Key": "error.html"},
        "IndexDocument": {"Suffix": "index.html"}
    }
    object_lock = {
        "ObjectLockEnabled": "Enabled",
        "Rule": {
            "DefaultRetention": {
                "Mode": "GOVERNANCE",
                "Days": 1
            }
        }
    }
    created_user = False
    created_bucket = False
    created_locked_bucket = False
    ownership_created = False
    encryption_created = False
    website_created = False
    results = {
        "ownership": {},
        "encryption": {},
        "website": {},
        "object_lock": {}
    }

    try:
        create_user(user)
        created_user = True
        owner.create_bucket(Bucket=bucket)
        created_bucket = True
        owner.create_bucket(
            Bucket=locked_bucket, ObjectLockEnabledForBucket=True)
        created_locked_bucket = True

        results["ownership"]["absent"] = result_of(
            lambda: owner.get_bucket_ownership_controls(Bucket=bucket)
        )
        results["encryption"]["absent"] = result_of(
            lambda: owner.get_bucket_encryption(Bucket=bucket)
        )
        results["website"]["absent"] = result_of(
            lambda: owner.get_bucket_website(Bucket=bucket)
        )
        results["object_lock"]["absent"] = result_of(
            lambda: owner.get_object_lock_configuration(Bucket=bucket)
        )

        owner.put_bucket_ownership_controls(
            Bucket=bucket, OwnershipControls=ownership)
        ownership_created = True
        owner.put_bucket_encryption(
            Bucket=bucket,
            ServerSideEncryptionConfiguration=encryption)
        encryption_created = True
        owner.put_bucket_website(
            Bucket=bucket, WebsiteConfiguration=website)
        website_created = True
        owner.put_object_lock_configuration(
            Bucket=locked_bucket, ObjectLockConfiguration=object_lock)

        results["ownership"]["present"] = result_of(
            lambda: owner.get_bucket_ownership_controls(Bucket=bucket),
            "OwnershipControls"
        )
        results["encryption"]["present"] = result_of(
            lambda: owner.get_bucket_encryption(Bucket=bucket),
            "ServerSideEncryptionConfiguration"
        )
        results["website"]["present"] = result_of(
            lambda: owner.get_bucket_website(Bucket=bucket),
            ("ErrorDocument", "IndexDocument")
        )
        results["object_lock"]["present"] = result_of(
            lambda: owner.get_object_lock_configuration(Bucket=locked_bucket),
            "ObjectLockConfiguration"
        )
        results["ownership"]["missing_bucket"] = result_of(
            lambda: owner.get_bucket_ownership_controls(Bucket=missing)
        )
        results["encryption"]["missing_bucket"] = result_of(
            lambda: owner.get_bucket_encryption(Bucket=missing)
        )
        results["website"]["missing_bucket"] = result_of(
            lambda: owner.get_bucket_website(Bucket=missing)
        )
        results["object_lock"]["missing_bucket"] = result_of(
            lambda: owner.get_object_lock_configuration(Bucket=missing)
        )
        results["ownership"]["unauthorized"] = result_of(
            lambda: other.get_bucket_ownership_controls(Bucket=bucket)
        )
        results["encryption"]["unauthorized"] = result_of(
            lambda: other.get_bucket_encryption(Bucket=bucket)
        )
        results["website"]["unauthorized"] = result_of(
            lambda: other.get_bucket_website(Bucket=bucket)
        )
        results["object_lock"]["unauthorized"] = result_of(
            lambda: other.get_object_lock_configuration(Bucket=locked_bucket)
        )

        assert results["ownership"]["absent"] == {
            "status": 404,
            "code": "OwnershipControlsNotFoundError"
        }
        assert results["encryption"]["absent"] == {
            "status": 404,
            "code": "ServerSideEncryptionConfigurationNotFoundError"
        }
        assert results["ownership"]["present"] == {
            "status": 200,
            "value": ownership
        }
        assert results["encryption"]["present"] == {
            "status": 200,
            "value": encryption
        }
        assert results["website"]["absent"] == {
            "status": 404,
            "code": "NoSuchWebsiteConfiguration"
        }
        assert results["object_lock"]["absent"] == {
            "status": 404,
            "code": "ObjectLockConfigurationNotFoundError"
        }
        assert results["website"]["present"] == {
            "status": 200,
            "value": website
        }
        assert results["object_lock"]["present"] == {
            "status": 200,
            "value": object_lock
        }

        for control in ("ownership", "encryption", "website", "object_lock"):
            assert results[control]["missing_bucket"] == {
                "status": 404,
                "code": "NoSuchBucket"
            }
            assert results[control]["unauthorized"] == {
                "status": 403,
                "code": "AccessDenied"
            }

        print(json.dumps(results, indent=2, sort_keys=True))
    finally:
        if created_locked_bucket:
            owner.delete_bucket(Bucket=locked_bucket)

        if website_created:
            owner.delete_bucket_website(Bucket=bucket)

        if encryption_created:
            owner.delete_bucket_encryption(Bucket=bucket)

        if ownership_created:
            owner.delete_bucket_ownership_controls(Bucket=bucket)

        if created_bucket:
            owner.delete_bucket(Bucket=bucket)

        if created_user:
            remove_user(user)


if __name__ == "__main__":
    main()
