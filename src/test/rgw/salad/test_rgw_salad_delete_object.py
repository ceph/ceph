#!/usr/bin/env python3

"""Compare ordinary S3 DeleteObject behavior on the SAL and SALAD paths."""

import concurrent.futures
import json
import os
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
BUCKET = "salad-delete-object-gate"
LOCK_BUCKET = "salad-delete-object-lock-gate"
ROUTE = "rgw_salad_route_delete_object"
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
            retries={"max_attempts": 1, "mode": "standard"},
        ),
    )


def notification_client():
    return boto3.client(
        "sns",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        region_name=ZONEGROUP,
        config=Config(retries={"max_attempts": 1, "mode": "standard"}),
    )


def set_option(name, value):
    subprocess.run(
        ["./bin/ceph", "--admin-daemon", ADMIN_SOCKET,
         "config", "set", name, value],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    time.sleep(0.1)


def set_route(enabled):
    set_option(ROUTE, "true" if enabled else "false")


def delete(s3, key, bucket=BUCKET, **arguments):
    try:
        response = s3.delete_object(Bucket=bucket, Key=key, **arguments)
        return {
            "status": response["ResponseMetadata"]["HTTPStatusCode"],
            "delete_marker": response.get("DeleteMarker", False),
            "version_id": bool(response.get("VersionId")),
        }
    except ClientError as error:
        return {
            "status": error.response["ResponseMetadata"]["HTTPStatusCode"],
            "code": error.response.get("Error", {}).get("Code"),
        }


def object_is_missing(s3, key, bucket=BUCKET, **arguments):
    try:
        s3.head_object(Bucket=bucket, Key=key, **arguments)
    except ClientError as error:
        return 404 == error.response["ResponseMetadata"]["HTTPStatusCode"]

    return False


def unversioned_case(s3, enabled, key):
    set_route(enabled)
    s3.put_object(Bucket=BUCKET, Key=key, Body=b"delete-me")
    response = delete(s3, key)

    assert 204 == response["status"]
    assert object_is_missing(s3, key)
    return response


def conditional_case(s3, enabled, key):
    set_route(enabled)
    written = s3.put_object(Bucket=BUCKET, Key=key, Body=b"conditional")
    rejected = delete(s3, key, IfMatch='"wrong"')

    assert 412 == rejected["status"]
    assert not object_is_missing(s3, key)

    last_modified = s3.head_object(Bucket=BUCKET, Key=key)["LastModified"]
    rejected_time = delete(
        s3,
        key,
        IfMatchLastModifiedTime=last_modified - timedelta(seconds=1),
    )

    assert 412 == rejected_time["status"]
    assert not object_is_missing(s3, key)

    response = delete(
        s3,
        key,
        IfMatch=written["ETag"],
        IfMatchLastModifiedTime=last_modified,
        IfMatchSize=len(b"conditional"),
    )

    assert 204 == response["status"]
    assert object_is_missing(s3, key)

    return {
        "rejected_etag": rejected,
        "rejected_time": rejected_time,
        "success": response,
    }


def versioned_current_case(s3, enabled, key, preserves_written=True):
    set_route(enabled)
    written = s3.put_object(Bucket=BUCKET, Key=key, Body=b"versioned")
    response = delete(s3, key)

    assert 204 == response["status"]
    assert response["delete_marker"]
    assert object_is_missing(s3, key)

    if preserves_written:
        assert not object_is_missing(s3, key, VersionId=written["VersionId"])

    return response


def versioned_missing_case(s3, enabled, key):
    set_route(enabled)
    response = delete(s3, key)

    assert 204 == response["status"]
    assert response["delete_marker"]
    assert object_is_missing(s3, key)

    return response


def versioned_exact_case(s3, enabled, key):
    set_route(enabled)
    written = s3.put_object(Bucket=BUCKET, Key=key, Body=b"exact")
    response = delete(s3, key, VersionId=written["VersionId"])

    assert 204 == response["status"]
    assert object_is_missing(s3, key, VersionId=written["VersionId"])
    return response


def versioned_marker_restore_case(s3, enabled, key):
    set_route(enabled)
    written = s3.put_object(Bucket=BUCKET, Key=key, Body=b"restore")
    marker = s3.delete_object(Bucket=BUCKET, Key=key)

    assert marker.get("DeleteMarker")

    response = delete(s3, key, VersionId=marker["VersionId"])

    assert 204 == response["status"]
    assert response["delete_marker"]
    assert not object_is_missing(s3, key)
    assert not object_is_missing(s3, key, VersionId=written["VersionId"])

    return response


def suspended_exact_case(s3, enabled, key):
    set_route(enabled)
    s3.put_object(Bucket=BUCKET, Key=key, Body=b"null-version")
    response = delete(s3, key, VersionId="null")

    assert 204 == response["status"]
    assert object_is_missing(s3, key, VersionId="null")
    return response


def object_lock_case(s3, enabled, key):
    set_route(enabled)
    written = s3.put_object(
        Bucket=LOCK_BUCKET,
        Key=key,
        Body=b"retained",
        ObjectLockMode="GOVERNANCE",
        ObjectLockRetainUntilDate=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    rejected = delete(
        s3, key, bucket=LOCK_BUCKET, VersionId=written["VersionId"]
    )

    assert 403 == rejected["status"]
    assert not object_is_missing(
        s3, key, bucket=LOCK_BUCKET, VersionId=written["VersionId"]
    )

    response = delete(
        s3,
        key,
        bucket=LOCK_BUCKET,
        VersionId=written["VersionId"],
        BypassGovernanceRetention=True,
    )

    assert 204 == response["status"]
    assert object_is_missing(
        s3, key, bucket=LOCK_BUCKET, VersionId=written["VersionId"]
    )

    return {"rejected": rejected, "success": response}


def concurrent_exact_delete(s3):
    set_route(True)
    written = s3.put_object(Bucket=BUCKET, Key="concurrent", Body=b"value")
    version = written["VersionId"]

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(
            lambda _: delete(client(), "concurrent", VersionId=version),
            range(16),
        ))

    assert all(204 == result["status"] for result in results), results
    assert object_is_missing(s3, "concurrent", VersionId=version)


def precommit_failure_check(s3):
    set_route(True)
    s3.put_object(Bucket=BUCKET, Key="injected-failure", Body=b"preserved")
    set_option("rgw_debug_inject_set_olh_err", "5")

    try:
        response = delete(s3, "injected-failure")
    finally:
        set_option("rgw_debug_inject_set_olh_err", "0")

    assert 204 != response["status"], response
    assert not object_is_missing(s3, "injected-failure")


def notification_case(s3):
    with notification_sink() as (events, endpoint):
        sns = notification_client()
        topic = None

        try:
            topic = sns.create_topic(
                Name="salad-delete-object-topic",
                Attributes={"push-endpoint": endpoint}
            )["TopicArn"]
            s3.put_bucket_notification_configuration(
                Bucket=BUCKET,
                NotificationConfiguration={
                    "TopicConfigurations": [{
                        "Id": "salad-delete-object-notification",
                        "TopicArn": topic,
                        "Events": ["s3:ObjectRemoved:*"]
                    }]
                }
            )

            notifications = []

            for enabled in (False, True):
                set_route(enabled)
                s3.put_object(
                    Bucket=BUCKET,
                    Key="notification",
                    Body=b"notification-body",
                    Metadata={"purpose": "salad-parity"},
                    Tagging="stage=delete&route=parity"
                )
                response = delete(s3, "notification")

                assert 204 == response["status"]
                notifications.append(canonical_notification(
                    events.get(timeout=10)
                ))

            assert notifications[0] == notifications[1], notifications
            return notifications[1]
        finally:
            try:
                s3.put_bucket_notification_configuration(
                    Bucket=BUCKET, NotificationConfiguration={}
                )
            finally:
                if topic:
                    sns.delete_topic(TopicArn=topic)


def cleanup(s3):
    try:
        versions = s3.list_object_versions(Bucket=BUCKET)
    except ClientError:
        return

    objects = [
        {"Key": item["Key"], "VersionId": item["VersionId"]}
        for group in (versions.get("Versions", []),
                      versions.get("DeleteMarkers", []))
        for item in group
    ]

    if objects:
        set_route(False)
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objects})

    s3.delete_bucket(Bucket=BUCKET)


def cleanup_lock_bucket(s3):
    try:
        versions = s3.list_object_versions(Bucket=LOCK_BUCKET)
    except ClientError:
        return

    set_route(False)

    for group in (versions.get("Versions", []),
                  versions.get("DeleteMarkers", [])):
        for item in group:
            s3.delete_object(
                Bucket=LOCK_BUCKET,
                Key=item["Key"],
                VersionId=item["VersionId"],
                BypassGovernanceRetention=True,
            )

    s3.delete_bucket(Bucket=LOCK_BUCKET)


def main():
    s3 = client()
    results = {}

    try:
        s3.create_bucket(Bucket=BUCKET)
        s3.create_bucket(
            Bucket=LOCK_BUCKET, ObjectLockEnabledForBucket=True
        )

        results["unversioned_sal"] = unversioned_case(s3, False, "sal-u")
        results["unversioned_salad"] = unversioned_case(
            s3, True, "salad-u"
        )
        assert results["unversioned_sal"] == results["unversioned_salad"]

        results["conditional_sal"] = conditional_case(
            s3, False, "sal-conditional"
        )
        results["conditional_salad"] = conditional_case(
            s3, True, "salad-conditional"
        )
        assert results["conditional_sal"] == results["conditional_salad"]

        results["notification"] = notification_case(s3)

        set_route(True)
        results["missing"] = delete(s3, "missing")
        assert 204 == results["missing"]["status"]

        s3.put_bucket_versioning(
            Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"}
        )
        results["current_sal"] = versioned_current_case(
            s3, False, "sal-current"
        )
        results["current_salad"] = versioned_current_case(
            s3, True, "salad-current"
        )
        assert results["current_sal"] == results["current_salad"]

        results["versioned_missing_sal"] = versioned_missing_case(
            s3, False, "sal-missing"
        )
        results["versioned_missing_salad"] = versioned_missing_case(
            s3, True, "salad-missing"
        )
        assert (
            results["versioned_missing_sal"] ==
            results["versioned_missing_salad"]
        )

        results["exact_sal"] = versioned_exact_case(s3, False, "sal-exact")
        results["exact_salad"] = versioned_exact_case(
            s3, True, "salad-exact"
        )
        assert results["exact_sal"] == results["exact_salad"]

        results["marker_restore_sal"] = versioned_marker_restore_case(
            s3, False, "sal-marker-restore"
        )
        results["marker_restore_salad"] = versioned_marker_restore_case(
            s3, True, "salad-marker-restore"
        )
        assert (
            results["marker_restore_sal"] ==
            results["marker_restore_salad"]
        )

        concurrent_exact_delete(s3)
        results["concurrent_exact_delete"] = "consistent"

        precommit_failure_check(s3)
        results["precommit_failure"] = "preserved"

        s3.put_bucket_versioning(
            Bucket=BUCKET, VersioningConfiguration={"Status": "Suspended"}
        )
        results["suspended_sal"] = versioned_current_case(
            s3, False, "sal-suspended", preserves_written=False
        )
        results["suspended_salad"] = versioned_current_case(
            s3, True, "salad-suspended", preserves_written=False
        )
        assert results["suspended_sal"] == results["suspended_salad"]

        results["suspended_exact_sal"] = suspended_exact_case(
            s3, False, "sal-suspended-exact"
        )
        results["suspended_exact_salad"] = suspended_exact_case(
            s3, True, "salad-suspended-exact"
        )
        assert (
            results["suspended_exact_sal"] ==
            results["suspended_exact_salad"]
        )

        results["object_lock_sal"] = object_lock_case(
            s3, False, "sal-object-lock"
        )
        results["object_lock_salad"] = object_lock_case(
            s3, True, "salad-object-lock"
        )
        assert results["object_lock_sal"] == results["object_lock_salad"]

        print(json.dumps({"results": results, "status": "passed"},
                         sort_keys=True))
    finally:
        cleanup_lock_bucket(s3)
        cleanup(s3)


if __name__ == "__main__":
    main()
