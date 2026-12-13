#!/usr/bin/env python3

"""Check mandatory native bucket-tag operations."""

import concurrent.futures
import json
import os

import boto3
from botocore import UNSIGNED
from botocore.client import Config
from botocore.exceptions import ClientError


ENDPOINT = os.environ.get("RGW_SALAD_ENDPOINT", "http://127.0.0.1:8000")
ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "0555b35654ad1656d804")
SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q==")
TAGS_A = {
    "TagSet": [
        {"Key": "department", "Value": "engineering"},
        {"Key": "project", "Value": "salad"}
    ]
}
TAGS_B = {
    "TagSet": [
        {"Key": "department", "Value": "operations"},
        {"Key": "project", "Value": "salad"}
    ]
}
DUPLICATE_TAGS = {
    "TagSet": [
        {"Key": "department", "Value": "engineering"},
        {"Key": "department", "Value": "operations"}
    ]
}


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
            max_pool_connections=16,
            retries={"max_attempts": 1, "mode": "standard"}
        )
    )


def error_result(operation):
    try:
        response = operation()
    except ClientError as error:
        return {
            "status": error.response["ResponseMetadata"]["HTTPStatusCode"],
            "code": error.response["Error"]["Code"]
        }

    return {
        "status": response["ResponseMetadata"]["HTTPStatusCode"],
        "code": None
    }


def visible_tags(s3, bucket):
    response = s3.get_bucket_tagging(Bucket=bucket)

    return sorted(
        (tag["Key"], tag["Value"]) for tag in response["TagSet"]
    )


def exercise_path(s3, name):
    s3.create_bucket(Bucket=name)

    try:
        initial = error_result(lambda: s3.get_bucket_tagging(Bucket=name))
        empty_status = s3.put_bucket_tagging(
            Bucket=name, Tagging={"TagSet": []}
        )["ResponseMetadata"]["HTTPStatusCode"]
        empty = visible_tags(s3, name)
        duplicate_status = s3.put_bucket_tagging(
            Bucket=name, Tagging=DUPLICATE_TAGS
        )["ResponseMetadata"]["HTTPStatusCode"]
        duplicates = visible_tags(s3, name)
        replacement_status = s3.put_bucket_tagging(
            Bucket=name, Tagging=TAGS_A
        )["ResponseMetadata"]["HTTPStatusCode"]
        replacement = visible_tags(s3, name)
        delete_status = s3.delete_bucket_tagging(
            Bucket=name
        )["ResponseMetadata"]["HTTPStatusCode"]
        absent = error_result(lambda: s3.get_bucket_tagging(Bucket=name))
        missing = f"{name}-missing"

        return {
            "initial": initial,
            "empty_status": empty_status,
            "empty": empty,
            "duplicate_status": duplicate_status,
            "duplicates": duplicates,
            "replacement_status": replacement_status,
            "replacement": replacement,
            "delete_status": delete_status,
            "absent": absent,
            "missing_get": error_result(
                lambda: s3.get_bucket_tagging(Bucket=missing)
            ),
            "missing_put": error_result(
                lambda: s3.put_bucket_tagging(
                    Bucket=missing, Tagging=TAGS_A
                )
            ),
            "missing_delete": error_result(
                lambda: s3.delete_bucket_tagging(Bucket=missing)
            )
        }
    finally:
        s3.delete_bucket(Bucket=name)


def authorization_case(s3, anonymous, name):
    s3.create_bucket(Bucket=name)

    policy = {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": "*",
            "Action": "s3:GetBucketTagging",
            "Resource": f"arn:aws:s3:::{name}",
            "Condition": {
                "StringEquals": {
                    "s3:ResourceTag/department": "engineering"
                }
            }
        }]
    }

    try:
        s3.put_bucket_tagging(Bucket=name, Tagging=TAGS_A)
        s3.put_bucket_policy(Bucket=name, Policy=json.dumps(policy))
        allowed = error_result(
            lambda: anonymous.get_bucket_tagging(Bucket=name)
        )
        s3.put_bucket_tagging(Bucket=name, Tagging=TAGS_B)
        denied = error_result(
            lambda: anonymous.get_bucket_tagging(Bucket=name)
        )

        return {"allowed": allowed, "denied": denied}
    finally:
        s3.delete_bucket_policy(Bucket=name)
        s3.delete_bucket(Bucket=name)


def expected_owner_case(s3, name):
    s3.create_bucket(Bucket=name)

    try:
        s3.put_bucket_tagging(Bucket=name, Tagging=TAGS_A)

        return error_result(lambda: s3.get_bucket_tagging(
            Bucket=name, ExpectedBucketOwner="not-the-owner"
        ))
    finally:
        s3.delete_bucket(Bucket=name)


def concurrent_case(s3, name):
    s3.create_bucket(Bucket=name)

    def update(index):
        tags = TAGS_A if 0 == index % 2 else TAGS_B

        return client().put_bucket_tagging(
            Bucket=name, Tagging=tags
        )["ResponseMetadata"]["HTTPStatusCode"]

    try:
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=8
        ) as executor:
            statuses = list(executor.map(update, range(24)))

        assert all(200 == status for status in statuses), statuses
        assert visible_tags(s3, name) in (
            visible_tag_set(TAGS_A), visible_tag_set(TAGS_B)
        )
    finally:
        s3.delete_bucket(Bucket=name)


def visible_tag_set(tags):
    return sorted((tag["Key"], tag["Value"]) for tag in tags["TagSet"])


def main():
    s3 = client()
    anonymous = client(unsigned=True)
    native = exercise_path(s3, "salad-bucket-tags-gate")
    assert native["initial"] == {"status": 404, "code": "NoSuchTagSet"}
    assert native["empty"] == []
    assert native["duplicates"] == visible_tag_set(DUPLICATE_TAGS)
    assert native["replacement"] == visible_tag_set(TAGS_A)
    assert all(native[key] == 200 for key in (
        "empty_status", "duplicate_status", "replacement_status"))
    assert native["delete_status"] == 204
    assert native["absent"] == native["initial"]
    assert all(native[key]["status"] == 404 for key in (
        "missing_get", "missing_put", "missing_delete"))
    authorization = authorization_case(s3, anonymous, "salad-bucket-tags-auth")
    assert authorization["allowed"]["status"] == 200
    assert authorization["denied"]["status"] == 403
    expected_owner = expected_owner_case(s3, "salad-bucket-tags-expected-owner")
    assert expected_owner["status"] == 403
    concurrent_case(s3, "salad-bucket-tags-concurrent")
    print(json.dumps({
        "path": "salad", "native": native, "authorization": authorization,
        "expected_owner": expected_owner, "concurrent_updates": 24
    }, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
