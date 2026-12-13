#!/usr/bin/env python3

"""Check mandatory SALAD bucket and object ACL readers."""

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
OTHER_ACCESS_KEY = "salad-bucket-acl-access"
OTHER_SECRET_KEY = "salad-bucket-acl-secret"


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


def canonical_acl(response):
    owner = response["Owner"]
    grants = []

    for grant in response["Grants"]:
        grantee = grant["Grantee"]
        grants.append({
            "permission": grant["Permission"],
            "type": grantee["Type"],
            "id": grantee.get("ID"),
            "uri": grantee.get("URI")
        })

    return {
        "status": response["ResponseMetadata"]["HTTPStatusCode"],
        "owner": {"id": owner.get("ID"), "name": owner.get("DisplayName")},
        "grants": sorted(
            grants,
            key=lambda grant: json.dumps(grant, sort_keys=True)
        )
    }


def result_of(operation):
    try:
        return canonical_acl(operation())
    except ClientError as error:
        result = {
            "status": error.response["ResponseMetadata"]["HTTPStatusCode"],
            "code": error.response["Error"]["Code"]
        }
        headers = error.response["ResponseMetadata"].get("HTTPHeaders", {})

        if "x-amz-delete-marker" in headers:
            result["delete_marker"] = headers["x-amz-delete-marker"]

        return result


def remove_all_versions(s3, bucket):
    response = s3.list_object_versions(Bucket=bucket)
    objects = [
        {"Key": item["Key"], "VersionId": item["VersionId"]}
        for group in ("Versions", "DeleteMarkers")
        for item in response.get(group, [])
    ]

    if objects:
        s3.delete_objects(Bucket=bucket, Delete={"Objects": objects})


def exercise_path(owner, other, bucket, object_name, version_id, missing):

    return {
        "bucket": result_of(lambda: owner.get_bucket_acl(Bucket=bucket)),
        "object": result_of(
            lambda: owner.get_object_acl(Bucket=bucket, Key=object_name)
        ),
        "object_version": result_of(
            lambda: owner.get_object_acl(
                Bucket=bucket, Key=object_name, VersionId=version_id
            )
        ),
        "missing_bucket": result_of(
            lambda: owner.get_bucket_acl(Bucket=missing)
        ),
        "missing_object": result_of(
            lambda: owner.get_object_acl(Bucket=bucket, Key="missing")
        ),
        "unauthorized_bucket": result_of(
            lambda: other.get_bucket_acl(Bucket=bucket)
        ),
        "unauthorized_object": result_of(
            lambda: other.get_object_acl(Bucket=bucket, Key=object_name)
        )
    }


def main():
    owner = client()
    other = client(OTHER_ACCESS_KEY, OTHER_SECRET_KEY)
    suffix = f"{os.getpid()}-{time.time_ns()}"
    bucket = f"salad-bucket-acl-{suffix}"
    missing = f"{bucket}-missing"
    object_name = "object-with-public-read-acl"
    other_uid = f"salad-bucket-acl-user-{suffix}"
    user_created = False
    bucket_created = False
    version_id = None

    try:
        create_user(other_uid)
        user_created = True
        owner.create_bucket(Bucket=bucket)
        bucket_created = True
        owner.put_bucket_versioning(
            Bucket=bucket,
            VersioningConfiguration={"Status": "Enabled"}
        )
        object_result = owner.put_object(
            Bucket=bucket,
            Key=object_name,
            Body=b"public exact-version ACL",
            ACL="public-read"
        )
        version_id = object_result["VersionId"]
        owner.put_object(
            Bucket=bucket,
            Key=object_name,
            Body=b"private current ACL"
        )

        reads = exercise_path(
            owner, other, bucket, object_name, version_id, missing
        )
        assert 200 == reads["bucket"]["status"]
        assert 200 == reads["object"]["status"]
        assert 200 == reads["object_version"]["status"]
        assert not any(
            grant["permission"] == "READ" and grant["type"] == "Group"
            for grant in reads["object"]["grants"]
        ), reads["object"]
        assert any(
            grant["permission"] == "READ" and grant["type"] == "Group"
            for grant in reads["object_version"]["grants"]
        ), reads["object_version"]
        assert 404 == reads["missing_bucket"]["status"]
        assert 404 == reads["missing_object"]["status"]
        assert "false" == reads["missing_object"]["delete_marker"]
        assert 403 == reads["unauthorized_bucket"]["status"]
        assert 403 == reads["unauthorized_object"]["status"]

        print(json.dumps({
            "salad": reads
        }, indent=2, sort_keys=True))
    finally:
        if bucket_created:
            remove_all_versions(owner, bucket)
            owner.delete_bucket(Bucket=bucket)

        if user_created:
            remove_user(other_uid)


if __name__ == "__main__":
    main()
