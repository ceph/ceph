#!/usr/bin/env python3

"""Compare ordinary S3 MultiDelete behavior on the SAL and SALAD paths."""

import json
import os
import queue
import subprocess
import time
import urllib.parse
from datetime import datetime, timedelta, timezone

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

from rgw_salad_notification_test_support import (
    canonical_notification,
    notification_sink
)


ENDPOINT = os.environ.get("RGW_SALAD_ENDPOINT", "http://127.0.0.1:8000")
ENDPOINT_PORT = urllib.parse.urlparse(ENDPOINT).port
ADMIN_SOCKET = os.environ.get(
    "RGW_SALAD_ADMIN_SOCKET", f"out/radosgw.{ENDPOINT_PORT}.asok"
)
ACCESS_KEY = "0555b35654ad1656d804"
SECRET_KEY = "h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q=="
BUCKET = "salad-multi-delete-gate"
LOCK_BUCKET = "salad-multi-delete-lock-gate"
ROUTE = "rgw_salad_route_multi_delete"
ZONEGROUP = os.environ.get("RGW_SALAD_ZONEGROUP", "default")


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
            max_pool_connections=32,
            retries={"max_attempts": 1, "mode": "standard"}
        )
    )


def notification_client():
    return boto3.client(
        "sns",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        region_name=ZONEGROUP,
        config=Config(retries={"max_attempts": 1, "mode": "standard"})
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


def summarize(response):
    def deleted(item):
        return {
            "key": item["Key"],
            "version": bool(item.get("VersionId")),
            "delete_marker": item.get("DeleteMarker", False),
            "delete_marker_version": bool(item.get("DeleteMarkerVersionId"))
        }

    def failed(item):
        return {
            "key": item["Key"],
            "version": bool(item.get("VersionId")),
            "code": item["Code"]
        }

    return {
        "status": response["ResponseMetadata"]["HTTPStatusCode"],
        "deleted": sorted(
            (deleted(item) for item in response.get("Deleted", [])),
            key=lambda item: item["key"]
        ),
        "errors": sorted(
            (failed(item) for item in response.get("Errors", [])),
            key=lambda item: item["key"]
        )
    }


def missing(s3, key, bucket=BUCKET, **arguments):
    try:
        s3.head_object(Bucket=bucket, Key=key, **arguments)
    except ClientError as error:
        return 404 == error.response["ResponseMetadata"]["HTTPStatusCode"]

    return False


def erase(s3, objects, bucket=BUCKET, quiet=False, **arguments):
    response = s3.delete_objects(
        Bucket=bucket,
        Delete={"Objects": objects, "Quiet": quiet},
        **arguments
    )

    return summarize(response)


def ordinary_case(s3, enabled, prefix):
    set_route(enabled)
    keys = [f"{prefix}-first", f"{prefix}-second"]

    for key in keys:
        s3.put_object(Bucket=BUCKET, Key=key, Body=b"ordinary")

    response = erase(
        s3,
        [{"Key": keys[0]}, {"Key": f"{prefix}-missing"},
         {"Key": keys[1]}]
    )

    assert 200 == response["status"]
    assert not response["errors"]
    assert all(missing(s3, key) for key in keys)

    return response


def quiet_case(s3, enabled, prefix):
    set_route(enabled)
    keys = [f"{prefix}-first", f"{prefix}-second"]

    for key in keys:
        s3.put_object(Bucket=BUCKET, Key=key, Body=b"quiet")

    response = erase(
        s3,
        [{"Key": keys[0]}, {"Key": f"{prefix}-missing"},
         {"Key": keys[1]}],
        quiet=True
    )

    assert 200 == response["status"]
    assert not response["deleted"]
    assert not response["errors"]
    assert all(missing(s3, key) for key in keys)

    return response


def conditional_case(s3, enabled, prefix):
    set_route(enabled)
    etag_key = f"{prefix}-etag"
    size_key = f"{prefix}-size"
    time_key = f"{prefix}-time"
    etag = s3.put_object(
        Bucket=BUCKET, Key=etag_key, Body=b"etag"
    )["ETag"]
    s3.put_object(Bucket=BUCKET, Key=size_key, Body=b"12345")
    s3.put_object(Bucket=BUCKET, Key=time_key, Body=b"mtime")
    mtime = s3.head_object(Bucket=BUCKET, Key=time_key)["LastModified"]

    rejected = erase(
        s3,
        [
            {"Key": etag_key, "ETag": '"wrong"'},
            {"Key": size_key, "Size": 4},
            {
                "Key": time_key,
                "LastModifiedTime": mtime - timedelta(seconds=1)
            }
        ]
    )

    assert ["PreconditionFailed"] * 3 == [
        item["code"] for item in rejected["errors"]
    ]
    assert not missing(s3, etag_key)
    assert not missing(s3, size_key)
    assert not missing(s3, time_key)

    accepted = erase(
        s3,
        [
            {"Key": etag_key, "ETag": etag},
            {"Key": size_key, "Size": 5},
            {"Key": time_key, "LastModifiedTime": mtime}
        ]
    )

    assert not accepted["errors"]
    assert missing(s3, etag_key)
    assert missing(s3, size_key)
    assert missing(s3, time_key)

    return {"rejected": rejected, "accepted": accepted}


def versioned_case(s3, enabled, prefix):
    set_route(enabled)
    current_key = f"{prefix}-current"
    exact_key = f"{prefix}-exact"
    current = s3.put_object(Bucket=BUCKET, Key=current_key, Body=b"current")
    first = s3.put_object(Bucket=BUCKET, Key=exact_key, Body=b"first")
    second = s3.put_object(Bucket=BUCKET, Key=exact_key, Body=b"second")

    response = erase(
        s3,
        [
            {"Key": current_key},
            {"Key": exact_key, "VersionId": first["VersionId"]},
            {"Key": exact_key, "VersionId": second["VersionId"]},
            {"Key": f"{prefix}-missing"}
        ]
    )

    assert not response["errors"]
    assert missing(s3, current_key)
    assert not missing(s3, current_key, VersionId=current["VersionId"])
    assert missing(s3, exact_key, VersionId=first["VersionId"])
    assert missing(s3, exact_key, VersionId=second["VersionId"])

    return response


def object_lock_case(s3, enabled, prefix):
    set_route(enabled)
    key = f"{prefix}-retained"
    written = s3.put_object(
        Bucket=LOCK_BUCKET,
        Key=key,
        Body=b"retained",
        ObjectLockMode="GOVERNANCE",
        ObjectLockRetainUntilDate=(
            datetime.now(timezone.utc) + timedelta(hours=1)
        )
    )
    obj = {"Key": key, "VersionId": written["VersionId"]}
    rejected = erase(s3, [obj], bucket=LOCK_BUCKET)

    assert ["AccessDenied"] == [
        item["code"] for item in rejected["errors"]
    ]
    assert not missing(
        s3, key, bucket=LOCK_BUCKET, VersionId=written["VersionId"]
    )

    accepted = erase(
        s3,
        [obj],
        bucket=LOCK_BUCKET,
        BypassGovernanceRetention=True
    )

    assert not accepted["errors"]
    assert missing(
        s3, key, bucket=LOCK_BUCKET, VersionId=written["VersionId"]
    )

    return {"rejected": rejected, "accepted": accepted}


def precommit_failure_check(s3):
    set_route(True)
    key = "salad-injected-failure"
    s3.put_object(Bucket=BUCKET, Key=key, Body=b"preserved")
    set_option("rgw_debug_inject_set_olh_err", "5")

    try:
        response = erase(s3, [{"Key": key}])
    finally:
        set_option("rgw_debug_inject_set_olh_err", "0")

    assert response["errors"], response
    assert not missing(s3, key)


def notification_case(s3):
    with notification_sink() as (events, endpoint):
        sns = notification_client()
        topic = None

        try:
            topic = sns.create_topic(
                Name="salad-multi-delete-topic",
                Attributes={"push-endpoint": endpoint}
            )["TopicArn"]
            s3.put_bucket_notification_configuration(
                Bucket=BUCKET,
                NotificationConfiguration={
                    "TopicConfigurations": [{
                        "Id": "salad-multi-delete-notification",
                        "TopicArn": topic,
                        "Events": ["s3:ObjectRemoved:*"]
                    }]
                }
            )

            notifications = []
            keys = ["notification-first", "notification-second"]

            for enabled in (False, True):
                set_route(enabled)

                for key in keys:
                    s3.put_object(
                        Bucket=BUCKET,
                        Key=key,
                        Body=b"notification-body",
                        Metadata={"purpose": "salad-parity"},
                        Tagging="stage=multi-delete&route=parity"
                    )

                response = erase(s3, [{"Key": key} for key in keys])
                assert not response["errors"], response

                current = [
                    canonical_notification(events.get(timeout=10))
                    for _ in keys
                ]
                notifications.append(sorted(
                    current, key=lambda event: event["object"]["key"]
                ))

            assert notifications[0] == notifications[1], notifications

            # The available pre-commit fault injection targets the OLH path:
            s3.put_bucket_versioning(
                Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"}
            )

            failure_key = "notification-injected-failure"
            set_route(True)
            s3.put_object(Bucket=BUCKET, Key=failure_key, Body=b"preserved")
            set_option("rgw_debug_inject_set_olh_err", "5")

            try:
                response = erase(s3, [{"Key": failure_key}])
            finally:
                set_option("rgw_debug_inject_set_olh_err", "0")

            assert response["errors"], response
            assert not missing(s3, failure_key)

            try:
                unexpected = canonical_notification(events.get(timeout=2))
            except queue.Empty:
                unexpected = None

            assert unexpected is None, unexpected

            return notifications[1]
        finally:
            try:
                s3.put_bucket_notification_configuration(
                    Bucket=BUCKET, NotificationConfiguration={}
                )
            finally:
                if topic:
                    sns.delete_topic(TopicArn=topic)


def cleanup_bucket(s3, bucket, bypass=False):
    try:
        versions = s3.list_object_versions(Bucket=bucket)
    except ClientError:
        return

    objects = [
        {"Key": item["Key"], "VersionId": item["VersionId"]}
        for group in (versions.get("Versions", []),
                      versions.get("DeleteMarkers", []))
        for item in group
    ]

    set_route(False)
    if objects:
        s3.delete_objects(
            Bucket=bucket,
            Delete={"Objects": objects},
            BypassGovernanceRetention=bypass
        )

    s3.delete_bucket(Bucket=bucket)


def main():
    s3 = client()
    results = {}

    try:
        s3.create_bucket(Bucket=BUCKET)
        s3.create_bucket(
            Bucket=LOCK_BUCKET, ObjectLockEnabledForBucket=True
        )

        results["ordinary_sal"] = ordinary_case(s3, False, "ordinary")
        results["ordinary_salad"] = ordinary_case(s3, True, "ordinary")
        assert results["ordinary_sal"] == results["ordinary_salad"]

        results["quiet_sal"] = quiet_case(s3, False, "quiet")
        results["quiet_salad"] = quiet_case(s3, True, "quiet")
        assert results["quiet_sal"] == results["quiet_salad"]

        results["conditional_sal"] = conditional_case(
            s3, False, "conditional"
        )
        results["conditional_salad"] = conditional_case(
            s3, True, "conditional"
        )
        assert results["conditional_sal"] == results["conditional_salad"]

        results["notification"] = notification_case(s3)

        results["versioned_sal"] = versioned_case(s3, False, "versioned")
        results["versioned_salad"] = versioned_case(
            s3, True, "versioned"
        )
        assert results["versioned_sal"] == results["versioned_salad"]

        results["lock_sal"] = object_lock_case(s3, False, "lock")
        results["lock_salad"] = object_lock_case(s3, True, "lock")
        assert results["lock_sal"] == results["lock_salad"]

        precommit_failure_check(s3)
        print(json.dumps(results, indent=2, sort_keys=True))
    finally:
        set_option("rgw_debug_inject_set_olh_err", "0")
        cleanup_bucket(s3, LOCK_BUCKET, bypass=True)
        cleanup_bucket(s3, BUCKET)
        set_route(False)


if __name__ == "__main__":
    main()
