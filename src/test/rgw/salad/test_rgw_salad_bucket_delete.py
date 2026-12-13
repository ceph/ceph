#!/usr/bin/env python3

"""Compare ordinary local S3 DeleteBucket behavior on SAL and SALAD."""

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
ROUTE = "rgw_salad_route_delete_bucket"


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
    s3.create_bucket(Bucket=bucket)
    deleted = result_of(lambda: s3.delete_bucket(Bucket=bucket))
    missing = result_of(lambda: s3.head_bucket(Bucket=bucket))
    visible = bucket in {
        entry["Name"] for entry in s3.list_buckets()["Buckets"]
    }

    return {"deleted": deleted, "missing": missing, "visible": visible}


def missing_case(s3, enabled, bucket):
    set_route(enabled)
    return result_of(lambda: s3.delete_bucket(Bucket=bucket))


def nonempty_case(s3, enabled, bucket):
    set_route(enabled)
    s3.create_bucket(Bucket=bucket)
    s3.put_object(Bucket=bucket, Key="object", Body=b"value")

    try:
        return result_of(lambda: s3.delete_bucket(Bucket=bucket))
    finally:
        s3.delete_object(Bucket=bucket, Key="object")
        s3.delete_bucket(Bucket=bucket)


def multipart_case(s3, enabled, bucket):
    set_route(enabled)
    s3.create_bucket(Bucket=bucket)
    created = s3.create_multipart_upload(Bucket=bucket, Key="object")
    upload_id = created["UploadId"]

    try:
        return result_of(lambda: s3.delete_bucket(Bucket=bucket))
    finally:
        if 200 == result_of(lambda: s3.head_bucket(Bucket=bucket))["status"]:
            s3.abort_multipart_upload(
                Bucket=bucket, Key="object", UploadId=upload_id
            )
            s3.delete_bucket(Bucket=bucket)


def lifecycle_case(s3, enabled, bucket):
    set_route(enabled)
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_lifecycle_configuration(
        Bucket=bucket,
        LifecycleConfiguration={
            "Rules": [{
                "ID": "expire",
                "Status": "Enabled",
                "Filter": {"Prefix": ""},
                "Expiration": {"Days": 1}
            }]
        }
    )

    try:
        return result_of(lambda: s3.delete_bucket(Bucket=bucket))
    finally:
        if 200 == result_of(lambda: s3.head_bucket(Bucket=bucket))["status"]:
            s3.delete_bucket_lifecycle(Bucket=bucket)
            s3.delete_bucket(Bucket=bucket)


def concurrent_case(s3, enabled, bucket):
    set_route(enabled)
    s3.create_bucket(Bucket=bucket)

    def erase(_):
        return result_of(lambda: client().delete_bucket(Bucket=bucket))

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(erase, range(16)))

    visible_after_delete = bucket in {
        entry["Name"] for entry in s3.list_buckets()["Buckets"]
    }
    recreated = result_of(lambda: s3.create_bucket(Bucket=bucket))
    visible_after_recreate = sum(
        entry["Name"] == bucket for entry in s3.list_buckets()["Buckets"]
    )
    s3.delete_bucket(Bucket=bucket)

    return {
        "statuses": sorted(result["status"] for result in results),
        "visible_after_delete": visible_after_delete,
        "recreated": recreated,
        "visible_after_recreate": visible_after_recreate
    }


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


def main():
    s3 = client()
    suffix = f"{os.getpid()}-{time.time_ns()}"
    account_id = None

    try:

        sal = ordinary_case(s3, False, f"sal-delete-{suffix}")
        salad = ordinary_case(s3, True, f"salad-delete-{suffix}")
        assert sal == salad, {"sal": sal, "salad": salad}
        assert 204 == salad["deleted"]["status"]
        assert 404 == salad["missing"]["status"]
        assert not salad["visible"]

        sal_missing = missing_case(s3, False, f"sal-delete-missing-{suffix}")
        salad_missing = missing_case(
            s3, True, f"salad-delete-missing-{suffix}"
        )
        assert sal_missing == salad_missing, {
            "sal": sal_missing,
            "salad": salad_missing
        }

        sal_nonempty = nonempty_case(
            s3, False, f"sal-delete-nonempty-{suffix}"
        )
        salad_nonempty = nonempty_case(
            s3, True, f"salad-delete-nonempty-{suffix}"
        )
        assert sal_nonempty == salad_nonempty, {
            "sal": sal_nonempty,
            "salad": salad_nonempty
        }
        assert "BucketNotEmpty" == salad_nonempty["code"]

        sal_multipart = multipart_case(
            s3, False, f"sal-delete-multipart-{suffix}"
        )
        salad_multipart = multipart_case(
            s3, True, f"salad-delete-multipart-{suffix}"
        )
        assert sal_multipart == salad_multipart, {
            "sal": sal_multipart,
            "salad": salad_multipart
        }

        sal_lifecycle = lifecycle_case(
            s3, False, f"sal-delete-lifecycle-{suffix}"
        )
        salad_lifecycle = lifecycle_case(
            s3, True, f"salad-delete-lifecycle-{suffix}"
        )
        assert sal_lifecycle == salad_lifecycle, {
            "sal": sal_lifecycle,
            "salad": salad_lifecycle
        }

        account_access_key = f"salad-delete-account-{os.getpid()}"
        account_secret_key = f"salad-delete-account-secret-{suffix}"
        account_id = create_account_user(
            f"salad-delete-account-{suffix}",
            f"salad-delete-account-user-{suffix}",
            account_access_key,
            account_secret_key
        )
        account = client(account_access_key, account_secret_key)
        sal_account = ordinary_case(
            account, False, f"sal-delete-account-{suffix}"
        )
        salad_account = ordinary_case(
            account, True, f"salad-delete-account-{suffix}"
        )
        assert sal_account == salad_account, {
            "sal": sal_account,
            "salad": salad_account
        }

        for enabled, name in (
            (False, f"sal-delete-concurrent-{suffix}"),
            (True, f"salad-delete-concurrent-{suffix}")
        ):
            raced = concurrent_case(s3, enabled, name)
            assert not raced["visible_after_delete"], raced
            assert 204 in raced["statuses"], raced
            assert all(status in (204, 404) for status in raced["statuses"]), raced
            assert 200 == raced["recreated"]["status"], raced
            assert 1 == raced["visible_after_recreate"], raced

        print("SALad DeleteBucket differential checks passed")
    finally:
        set_route(False)

        if account_id:
            remove_account(account_id)



if __name__ == "__main__":
    main()
