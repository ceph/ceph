#!/usr/bin/env python3

"""Compare ordinary local S3 CreateBucket behavior on SAL and SALAD."""

import concurrent.futures
import json
import os
import subprocess
import time
import urllib.parse

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError


ENDPOINT = os.environ.get("RGW_SALAD_ENDPOINT", "http://127.0.0.1:8000")
ENDPOINT_PORT = urllib.parse.urlparse(ENDPOINT).port
ADMIN_SOCKET = os.environ.get(
    "RGW_SALAD_ADMIN_SOCKET", f"out/radosgw.{ENDPOINT_PORT}.asok"
)
ACCESS_KEY = "0555b35654ad1656d804"
SECRET_KEY = "h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q=="
ROUTE = "rgw_salad_route_create_bucket"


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


def set_option(name, value):
    subprocess.run(
        ["./bin/ceph", "--admin-daemon", ADMIN_SOCKET,
         "config", "set", name, value],
        check=True,
        stdout=subprocess.DEVNULL
    )
    time.sleep(0.1)


def set_route(enabled):
    set_option(ROUTE, "true" if enabled else "false")


def create_user(uid, access_key, secret_key):
    subprocess.run(
        ["./bin/radosgw-admin", "-c", "ceph.conf", "user", "create",
         "--uid", uid, "--display-name", uid,
         "--access-key", access_key, "--secret-key", secret_key,
         "--max-buckets", "1"],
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


def create_account_user(name, uid, access_key, secret_key):
    created = subprocess.run(
        ["./bin/radosgw-admin", "-c", "ceph.conf", "account", "create",
         "--account-name", name],
        check=True,
        capture_output=True,
        text=True
    )
    account_id = json.loads(created.stdout[created.stdout.index("{"):])["id"]

    subprocess.run(
        ["./bin/radosgw-admin", "-c", "ceph.conf", "user", "create",
         "--uid", uid, "--display-name", uid,
         "--account-id", account_id, "--account-root",
         "--access-key", access_key, "--secret-key", secret_key],
        check=True,
        stdout=subprocess.DEVNULL
    )

    return account_id


def remove_account(account_id):
    subprocess.run(
        ["./bin/radosgw-admin", "-c", "ceph.conf", "account", "rm",
         "--account-id", account_id, "--purge-data"],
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

    return {
        "status": response["ResponseMetadata"]["HTTPStatusCode"],
        "code": None
    }


def ordinary_case(s3, enabled, bucket):
    set_route(enabled)
    created = result_of(lambda: s3.create_bucket(Bucket=bucket))
    duplicate = result_of(lambda: s3.create_bucket(Bucket=bucket))
    visible = bucket in {
        entry["Name"] for entry in s3.list_buckets()["Buckets"]
    }
    head = result_of(lambda: s3.head_bucket(Bucket=bucket))
    deleted = result_of(lambda: s3.delete_bucket(Bucket=bucket))
    missing = result_of(lambda: s3.head_bucket(Bucket=bucket))

    return {
        "created": created,
        "duplicate": duplicate,
        "visible": visible,
        "head": head,
        "deleted": deleted,
        "missing": missing
    }


def configured_case(s3, enabled, bucket):
    set_route(enabled)
    created = result_of(lambda: s3.create_bucket(
        Bucket=bucket,
        ObjectLockEnabledForBucket=True,
        ObjectOwnership="BucketOwnerEnforced"
    ))

    try:
        versioning = s3.get_bucket_versioning(Bucket=bucket).get("Status")
        ownership = s3.get_bucket_ownership_controls(Bucket=bucket)
        rule = ownership["OwnershipControls"]["Rules"][0]

        return {
            "created": created,
            "versioning": versioning,
            "ownership": rule["ObjectOwnership"]
        }
    finally:
        s3.delete_bucket(Bucket=bucket)


def conflicting_owner_case(primary, other, enabled, bucket):
    set_route(enabled)
    created = result_of(lambda: primary.create_bucket(Bucket=bucket))

    try:
        conflict = result_of(lambda: other.create_bucket(Bucket=bucket))
    finally:
        primary.delete_bucket(Bucket=bucket)

    return {"created": created, "conflict": conflict}


def bucket_limit_case(s3, enabled, first, second):
    set_route(enabled)
    created = result_of(lambda: s3.create_bucket(Bucket=first))

    try:
        limited = result_of(lambda: s3.create_bucket(Bucket=second))
    finally:
        if 200 == result_of(lambda: s3.head_bucket(Bucket=second))["status"]:
            s3.delete_bucket(Bucket=second)

        s3.delete_bucket(Bucket=first)

    return {"created": created, "limited": limited}


def concurrent_case(s3, enabled, bucket):
    set_route(enabled)

    def create(_):
        return result_of(lambda: client().create_bucket(Bucket=bucket))

    try:
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=8
        ) as executor:
            results = list(executor.map(create, range(16)))

        return {
            "results": results,
            "visible_count": sum(
                entry["Name"] == bucket
                for entry in s3.list_buckets()["Buckets"]
            )
        }
    finally:
        s3.delete_bucket(Bucket=bucket)


def incompatible_concurrent_case(s3, bucket):
    set_route(True)

    def create(index):
        request = {"Bucket": bucket}

        if index % 2:
            request["ObjectLockEnabledForBucket"] = True

        return result_of(lambda: client().create_bucket(**request))

    try:
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=8
        ) as executor:
            results = list(executor.map(create, range(16)))

        return {
            "successes": sum(result["status"] == 200 for result in results),
            "conflicts": sum(result["status"] == 409 for result in results)
        }
    finally:
        s3.delete_bucket(Bucket=bucket)


def create_delete_race(s3, enabled, bucket):
    set_route(enabled)

    def mutate(index):
        if 0 == index % 2:
            return result_of(lambda: client().create_bucket(Bucket=bucket))

        return result_of(lambda: client().delete_bucket(Bucket=bucket))

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(mutate, range(32)))

    visible_before_cleanup = sum(
        entry["Name"] == bucket
        for entry in s3.list_buckets()["Buckets"]
    )

    if visible_before_cleanup:
        s3.delete_bucket(Bucket=bucket)

    recreated = result_of(lambda: s3.create_bucket(Bucket=bucket))
    visible_after_recreate = sum(
        entry["Name"] == bucket
        for entry in s3.list_buckets()["Buckets"]
    )
    s3.delete_bucket(Bucket=bucket)

    return {
        "results": results,
        "visible_before_cleanup": visible_before_cleanup,
        "recreated": recreated,
        "visible_after_recreate": visible_after_recreate
    }


def main():
    s3 = client()
    suffix = f"{os.getpid()}-{time.time_ns()}"
    other_uid = f"salad-create-user-{suffix}"
    other_access_key = f"salad-create-{os.getpid()}"
    other_secret_key = f"salad-create-secret-{suffix}"
    other_created = False
    account_id = None

    try:
        create_user(other_uid, other_access_key, other_secret_key)
        other_created = True
        other = client(other_access_key, other_secret_key)

        sal = ordinary_case(s3, False, f"sal-create-{suffix}")
        salad = ordinary_case(s3, True, f"salad-create-{suffix}")
        assert sal == salad, {"sal": sal, "salad": salad}
        assert sal["visible"]
        assert 200 == sal["created"]["status"]
        assert 200 == sal["duplicate"]["status"]
        assert 404 == sal["missing"]["status"]

        account_access_key = f"salad-account-{os.getpid()}"
        account_secret_key = f"salad-account-secret-{suffix}"
        account_id = create_account_user(
            f"salad-account-{suffix}", f"salad-account-user-{suffix}",
            account_access_key, account_secret_key
        )
        account = client(account_access_key, account_secret_key)
        sal_account = ordinary_case(
            account, False, f"sal-account-create-{suffix}"
        )
        salad_account = ordinary_case(
            account, True, f"salad-account-create-{suffix}"
        )
        assert sal_account == salad_account, {
            "sal": sal_account,
            "salad": salad_account
        }

        sal_configured = configured_case(
            s3, False, f"sal-create-configured-{suffix}"
        )
        salad_configured = configured_case(
            s3, True, f"salad-create-configured-{suffix}"
        )
        assert sal_configured == salad_configured, {
            "sal": sal_configured,
            "salad": salad_configured
        }
        assert "Enabled" == salad_configured["versioning"]
        assert "BucketOwnerEnforced" == salad_configured["ownership"]

        sal_conflict = conflicting_owner_case(
            s3, other, False, f"sal-create-conflict-{suffix}"
        )
        salad_conflict = conflicting_owner_case(
            s3, other, True, f"salad-create-conflict-{suffix}"
        )
        assert sal_conflict == salad_conflict, {
            "sal": sal_conflict,
            "salad": salad_conflict
        }
        assert 409 == salad_conflict["conflict"]["status"]
        assert "BucketAlreadyExists" == salad_conflict["conflict"]["code"]

        sal_limit = bucket_limit_case(
            other, False,
            f"sal-create-limit-first-{suffix}",
            f"sal-create-limit-second-{suffix}"
        )
        salad_limit = bucket_limit_case(
            other, True,
            f"salad-create-limit-first-{suffix}",
            f"salad-create-limit-second-{suffix}"
        )
        assert sal_limit == salad_limit, {
            "sal": sal_limit,
            "salad": salad_limit
        }
        assert 400 == salad_limit["limited"]["status"]
        assert "TooManyBuckets" == salad_limit["limited"]["code"]

        sal_concurrent = concurrent_case(
            s3, False, f"sal-create-concurrent-{suffix}"
        )
        salad_concurrent = concurrent_case(
            s3, True, f"salad-create-concurrent-{suffix}"
        )
        assert sal_concurrent == salad_concurrent, {
            "sal": sal_concurrent,
            "salad": salad_concurrent
        }
        assert 1 == salad_concurrent["visible_count"]

        incompatible = incompatible_concurrent_case(
            s3, f"salad-create-incompatible-{suffix}"
        )
        assert {"successes": 8, "conflicts": 8} == incompatible, incompatible

        for enabled, name in (
            (False, f"sal-create-delete-race-{suffix}"),
            (True, f"salad-create-delete-race-{suffix}")
        ):
            raced = create_delete_race(s3, enabled, name)
            assert raced["visible_before_cleanup"] in (0, 1), raced
            assert 200 == raced["recreated"]["status"], raced
            assert 1 == raced["visible_after_recreate"], raced

        print("SALad CreateBucket differential checks passed")
    finally:
        set_route(False)

        if other_created:
            remove_user(other_uid)

        if account_id:
            remove_account(account_id)



if __name__ == "__main__":
    main()
