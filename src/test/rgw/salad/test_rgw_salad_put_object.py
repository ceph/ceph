#!/usr/bin/env python3

"""Compare ordinary S3 PutObject behavior on the SAL and SALad paths.

Run from a vstart build directory. Environment variables can override the
default RGW endpoint on port 8000 and its derived admin socket.
"""

import concurrent.futures
import hashlib
import json
import os
import subprocess
import time
import urllib.parse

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
BUCKET = "salad-put-object-gate"
ROUTE = "rgw_salad_route_put_object"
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
        config=Config(retries={"max_attempts": 1, "mode": "standard"})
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


def set_bucket_quota(enabled):
    if enabled:
        subprocess.run(
            ["./bin/radosgw-admin", "quota", "set",
             f"--bucket={BUCKET}", "--max-size=1"],
            check=True,
            stdout=subprocess.DEVNULL
        )

    subprocess.run(
        ["./bin/radosgw-admin", "quota",
         "enable" if enabled else "disable", f"--bucket={BUCKET}"],
        check=True,
        stdout=subprocess.DEVNULL
    )


def error_status(operation):
    try:
        operation()
    except ClientError as error:
        return error.response["ResponseMetadata"]["HTTPStatusCode"]

    return 200


def write_case(s3, enabled, key, body):
    set_route(enabled)
    response = s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=body,
        ContentType="application/octet-stream",
        Metadata={"salad-test": "present"},
        Tagging="color=green",
        ChecksumAlgorithm="SHA256",
    )
    loaded = s3.get_object(Bucket=BUCKET, Key=key, ChecksumMode="ENABLED")
    head = s3.head_object(Bucket=BUCKET, Key=key, ChecksumMode="ENABLED")
    tags = s3.get_object_tagging(Bucket=BUCKET, Key=key)

    assert body == loaded["Body"].read()
    assert len(body) == head["ContentLength"]
    assert {"salad-test": "present"} == head["Metadata"]
    assert "application/octet-stream" == head["ContentType"]
    assert [{"Key": "color", "Value": "green"}] == tags["TagSet"]
    assert response["ETag"] == head["ETag"]
    assert response.get("ChecksumSHA256") == head.get("ChecksumSHA256")

    return {
        "status": response["ResponseMetadata"]["HTTPStatusCode"],
        "etag": response["ETag"],
        "checksum": response.get("ChecksumSHA256"),
        "versioned": bool(response.get("VersionId")),
    }


def conditional_case(s3, enabled, key):
    set_route(enabled)
    original = b"original"
    written = s3.put_object(Bucket=BUCKET, Key=key, Body=original)

    wrong_match = error_status(lambda: s3.put_object(
        Bucket=BUCKET, Key=key, Body=b"wrong", IfMatch='"wrong"'
    ))
    already_exists = error_status(lambda: s3.put_object(
        Bucket=BUCKET, Key=key, Body=b"wrong", IfNoneMatch="*"
    ))

    assert original == s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()

    replaced = s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=b"replacement",
        IfMatch=written["ETag"],
    )

    assert 412 == wrong_match
    assert 412 == already_exists
    assert b"replacement" == s3.get_object(
        Bucket=BUCKET, Key=key
    )["Body"].read()

    return {
        "wrong_match": wrong_match,
        "already_exists": already_exists,
        "replacement": replaced["ResponseMetadata"]["HTTPStatusCode"]
    }


def encrypted_case(s3, enabled, key):
    set_route(enabled)
    key_material = "0123456789abcdef" * 2
    body = b"encrypted object"
    arguments = {
        "SSECustomerAlgorithm": "AES256",
        "SSECustomerKey": key_material
    }
    response = s3.put_object(
        Bucket=BUCKET, Key=key, Body=body, **arguments
    )
    loaded = s3.get_object(Bucket=BUCKET, Key=key, **arguments)
    head = s3.head_object(Bucket=BUCKET, Key=key, **arguments)

    assert body == loaded["Body"].read()
    assert len(body) == head["ContentLength"]

    return {
        "status": response["ResponseMetadata"]["HTTPStatusCode"],
        "etag": response["ETag"],
        "algorithm": head["SSECustomerAlgorithm"]
    }


def notification_case(s3):
    with notification_sink() as (events, endpoint):
        sns = notification_client()
        topic = None

        try:
            topic = sns.create_topic(
                Name="salad-put-object-topic",
                Attributes={"push-endpoint": endpoint}
            )["TopicArn"]
            s3.put_bucket_notification_configuration(
                Bucket=BUCKET,
                NotificationConfiguration={
                    "TopicConfigurations": [{
                        "Id": "salad-put-object-notification",
                        "TopicArn": topic,
                        "Events": ["s3:ObjectCreated:Put"]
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
                    Tagging="stage=put&route=parity"
                )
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


def concurrent_case(s3):
    set_route(True)
    values = [f"value-{index}".encode() for index in range(16)]

    def write(value):
        return client().put_object(
            Bucket=BUCKET, Key="concurrent", Body=value
        )["ResponseMetadata"]["HTTPStatusCode"]

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
        statuses = list(executor.map(write, values))

    stored = s3.get_object(Bucket=BUCKET, Key="concurrent")["Body"].read()
    assert all(200 == status for status in statuses), statuses
    assert stored in values


def quota_case(s3):
    set_bucket_quota(True)

    try:
        set_route(False)
        sal = error_status(lambda: s3.put_object(
            Bucket=BUCKET, Key="sal-quota", Body=b"too large"
        ))
        set_route(True)
        salad = error_status(lambda: s3.put_object(
            Bucket=BUCKET, Key="salad-quota", Body=b"too large"
        ))
    finally:
        set_bucket_quota(False)

    assert 403 == sal
    assert sal == salad, {"sal": sal, "salad": salad}

    return salad


def cleanup(s3):
    set_route(False)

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
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objects})

    s3.delete_bucket(Bucket=BUCKET)


def main():
    s3 = client()
    results = {}

    try:
        s3.create_bucket(Bucket=BUCKET)

        for name, body in (
            ("empty", b""),
            ("small", b"small object"),
            ("striped", hashlib.sha256(b"salad").digest() * (9 << 15)),
        ):
            sal = write_case(s3, False, f"sal-{name}", body)
            salad = write_case(s3, True, f"salad-{name}", body)
            assert sal == salad
            results[name] = salad

        sal = conditional_case(s3, False, "sal-conditional")
        salad = conditional_case(s3, True, "salad-conditional")
        assert sal == salad
        results["conditional"] = salad

        sal = encrypted_case(s3, False, "sal-encrypted")
        salad = encrypted_case(s3, True, "salad-encrypted")
        assert sal == salad
        results["encrypted"] = salad

        results["notification"] = notification_case(s3)

        s3.put_bucket_versioning(
            Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"}
        )
        sal = write_case(s3, False, "sal-versioned", b"versioned")
        salad = write_case(s3, True, "salad-versioned", b"versioned")
        assert sal == salad
        results["versioned"] = salad

        concurrent_case(s3)
        results["concurrent"] = "consistent"
        results["quota"] = quota_case(s3)

        print(json.dumps({"results": results, "status": "passed"},
                         sort_keys=True))
    finally:
        cleanup(s3)


if __name__ == "__main__":
    main()
