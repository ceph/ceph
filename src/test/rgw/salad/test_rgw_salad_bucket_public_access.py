#!/usr/bin/env python3

"""Check mandatory native public-access operations."""

import concurrent.futures
import json
import os

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError


ENDPOINT = os.environ.get("RGW_SALAD_ENDPOINT", "http://127.0.0.1:8000")
ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "0555b35654ad1656d804")
SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q==")
CONFIGURATION_A = {
    "BlockPublicAcls": True,
    "IgnorePublicAcls": False,
    "BlockPublicPolicy": True,
    "RestrictPublicBuckets": False
}
CONFIGURATION_B = {
    "BlockPublicAcls": False,
    "IgnorePublicAcls": True,
    "BlockPublicPolicy": False,
    "RestrictPublicBuckets": True
}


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


def visible_configuration(s3, bucket):
    response = s3.get_public_access_block(Bucket=bucket)

    return response["PublicAccessBlockConfiguration"]


def exercise_path(s3, name):
    s3.create_bucket(Bucket=name)

    try:
        initial = error_result(
            lambda: s3.get_public_access_block(Bucket=name)
        )
        put = s3.put_public_access_block(
            Bucket=name,
            PublicAccessBlockConfiguration=CONFIGURATION_A
        )["ResponseMetadata"]["HTTPStatusCode"]
        configured = visible_configuration(s3, name)
        deleted = s3.delete_public_access_block(
            Bucket=name
        )["ResponseMetadata"]["HTTPStatusCode"]
        absent = error_result(
            lambda: s3.get_public_access_block(Bucket=name)
        )

        missing = f"{name}-missing"

        return {
            "initial": initial,
            "put_status": put,
            "configured": configured,
            "delete_status": deleted,
            "absent": absent,
            "missing_get": error_result(
                lambda: s3.get_public_access_block(Bucket=missing)
            ),
            "missing_put": error_result(
                lambda: s3.put_public_access_block(
                    Bucket=missing,
                    PublicAccessBlockConfiguration=CONFIGURATION_A
                )
            ),
            "missing_delete": error_result(
                lambda: s3.delete_public_access_block(Bucket=missing)
            )
        }
    finally:
        s3.delete_bucket(Bucket=name)


def enforcement_case(s3, name):
    s3.create_bucket(Bucket=name)

    try:
        s3.put_public_access_block(
            Bucket=name,
            PublicAccessBlockConfiguration=CONFIGURATION_A
        )

        return error_result(
            lambda: s3.put_bucket_acl(Bucket=name, ACL="public-read")
        )
    finally:
        s3.delete_bucket(Bucket=name)


def concurrent_case(s3, name):
    s3.create_bucket(Bucket=name)

    def update(index):
        configuration = CONFIGURATION_A if 0 == index % 2 else CONFIGURATION_B

        return client().put_public_access_block(
            Bucket=name,
            PublicAccessBlockConfiguration=configuration
        )["ResponseMetadata"]["HTTPStatusCode"]

    try:
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=8
        ) as executor:
            statuses = list(executor.map(update, range(24)))

        assert all(200 == status for status in statuses), statuses
        assert visible_configuration(s3, name) in (
            CONFIGURATION_A, CONFIGURATION_B
        )
    finally:
        s3.delete_bucket(Bucket=name)


def main():
    s3 = client()
    native = exercise_path(s3, "salad-public-access-gate")
    assert native["initial"] == {
        "status": 404, "code": "NoSuchPublicAccessBlockConfiguration"}
    assert native["put_status"] == 200
    assert native["configured"] == CONFIGURATION_A
    assert native["delete_status"] == 204
    assert native["absent"] == native["initial"]
    assert all(native[key]["status"] == 404 for key in (
        "missing_get", "missing_put", "missing_delete"))
    enforcement = enforcement_case(s3, "salad-public-access-enforcement")
    assert enforcement["status"] == 403
    concurrent_case(s3, "salad-public-access-concurrent")
    print(json.dumps({
        "path": "salad", "native": native, "enforcement": enforcement,
        "concurrent_updates": 24
    }, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
