#!/usr/bin/env python3

"""Compare ordinary local S3 CopyObject on the SAL and SALAD paths."""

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
BUCKET = "salad-copy-object-gate"
ROUTE = "rgw_salad_route_copy_object"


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
            max_pool_connections=32,
            retries={"max_attempts": 1, "mode": "standard"},
        ),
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


def error_status(operation):
    try:
        operation()
    except ClientError as error:
        return error.response["ResponseMetadata"]["HTTPStatusCode"]

    return 200


def copy_case(s3, enabled, source, destination, body):
    set_route(enabled)
    s3.put_object(
        Bucket=BUCKET,
        Key=source,
        Body=body,
        ContentType="application/octet-stream",
        Metadata={"source-metadata": "preserved"},
        Tagging="color=green",
    )
    response = s3.copy_object(
        Bucket=BUCKET,
        Key=destination,
        CopySource={"Bucket": BUCKET, "Key": source},
    )
    loaded = s3.get_object(Bucket=BUCKET, Key=destination)
    head = s3.head_object(Bucket=BUCKET, Key=destination)
    tags = s3.get_object_tagging(Bucket=BUCKET, Key=destination)

    assert body == loaded["Body"].read()
    assert len(body) == head["ContentLength"]
    assert {"source-metadata": "preserved"} == head["Metadata"]
    assert "application/octet-stream" == head["ContentType"]
    assert [{"Key": "color", "Value": "green"}] == tags["TagSet"]
    assert response["CopyObjectResult"]["ETag"] == head["ETag"]

    return {
        "status": response["ResponseMetadata"]["HTTPStatusCode"],
        "etag": response["CopyObjectResult"]["ETag"],
        "versioned": bool(response.get("VersionId")),
    }


def replace_metadata_case(s3, enabled, source, destination):
    set_route(enabled)
    body = b"replace metadata"
    s3.put_object(
        Bucket=BUCKET,
        Key=source,
        Body=body,
        Metadata={"old": "metadata"},
        Tagging="color=green",
    )
    response = s3.copy_object(
        Bucket=BUCKET,
        Key=destination,
        CopySource={"Bucket": BUCKET, "Key": source},
        MetadataDirective="REPLACE",
        Metadata={"new": "metadata"},
        ContentType="application/salad",
        TaggingDirective="REPLACE",
        Tagging="color=blue",
    )
    head = s3.head_object(Bucket=BUCKET, Key=destination)
    tags = s3.get_object_tagging(Bucket=BUCKET, Key=destination)

    assert body == s3.get_object(Bucket=BUCKET, Key=destination)["Body"].read()
    assert {"new": "metadata"} == head["Metadata"]
    assert "application/salad" == head["ContentType"]
    assert [{"Key": "color", "Value": "blue"}] == tags["TagSet"]

    return {
        "status": response["ResponseMetadata"]["HTTPStatusCode"],
        "etag": response["CopyObjectResult"]["ETag"],
    }


def conditional_case(s3, enabled, source, destination):
    set_route(enabled)
    written = s3.put_object(Bucket=BUCKET, Key=source, Body=b"conditional")
    rejected_match = error_status(lambda: s3.copy_object(
        Bucket=BUCKET,
        Key=destination,
        CopySource={"Bucket": BUCKET, "Key": source},
        CopySourceIfMatch='"wrong"',
    ))
    rejected_none_match = error_status(lambda: s3.copy_object(
        Bucket=BUCKET,
        Key=destination,
        CopySource={"Bucket": BUCKET, "Key": source},
        CopySourceIfNoneMatch=written["ETag"],
    ))

    assert 412 == rejected_match
    assert 304 == rejected_none_match

    response = s3.copy_object(
        Bucket=BUCKET,
        Key=destination,
        CopySource={"Bucket": BUCKET, "Key": source},
        CopySourceIfMatch=written["ETag"],
    )

    assert b"conditional" == s3.get_object(
        Bucket=BUCKET, Key=destination
    )["Body"].read()

    return {
        "rejected_match": rejected_match,
        "rejected_none_match": rejected_none_match,
        "success": response["ResponseMetadata"]["HTTPStatusCode"],
    }


def self_copy_case(s3, enabled, key):
    set_route(enabled)
    body = b"self copy"
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, Metadata={"old": "value"})
    response = s3.copy_object(
        Bucket=BUCKET,
        Key=key,
        CopySource={"Bucket": BUCKET, "Key": key},
        MetadataDirective="REPLACE",
        Metadata={"new": "value"},
    )
    head = s3.head_object(Bucket=BUCKET, Key=key)

    assert body == s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    assert {"new": "value"} == head["Metadata"]

    return response["ResponseMetadata"]["HTTPStatusCode"]


def versioned_case(s3, enabled, source, destination):
    set_route(enabled)
    first = s3.put_object(Bucket=BUCKET, Key=source, Body=b"first")
    s3.put_object(Bucket=BUCKET, Key=source, Body=b"second")
    response = s3.copy_object(
        Bucket=BUCKET,
        Key=destination,
        CopySource={
            "Bucket": BUCKET,
            "Key": source,
            "VersionId": first["VersionId"],
        },
    )
    loaded = s3.get_object(Bucket=BUCKET, Key=destination)
    versions = s3.list_object_versions(Bucket=BUCKET, Prefix=destination)

    assert response["VersionId"] == loaded["VersionId"]
    assert b"first" == loaded["Body"].read()
    assert any(
        destination == item["Key"]
        for item in versions.get("Versions", [])
    )

    return {
        "status": response["ResponseMetadata"]["HTTPStatusCode"],
        "versioned": bool(loaded.get("VersionId")),
    }


def null_version_case(s3, enabled, prefix):
    set_route(enabled)
    source = f"{prefix}-null-source"
    s3.put_bucket_versioning(
        Bucket=BUCKET, VersioningConfiguration={"Status": "Suspended"})
    s3.put_object(Bucket=BUCKET, Key=source, Body=b"null version")
    s3.put_bucket_versioning(
        Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"})
    s3.put_object(Bucket=BUCKET, Key=source, Body=b"current version")

    for label, selection, body in (
        ("null", {"VersionId": "null"}, b"null version"),
        ("current", {}, b"current version")
    ):
        destination = f"{prefix}-selected-{label}"
        response = s3.copy_object(
            Bucket=BUCKET, Key=destination,
            CopySource={"Bucket": BUCKET, "Key": source, **selection})
        loaded = s3.get_object(Bucket=BUCKET, Key=destination)
        assert body == loaded["Body"].read()
        assert len(body) == loaded["ContentLength"]
        assert response["VersionId"] == loaded["VersionId"]

    return {"null_selected": True, "current_selected": True}


def notification_case(s3, enabled, prefix, replace=False, encryption=None,
                      ignored_metadata=False):
    set_route(enabled)
    source, destination = f"{prefix}-notify-source", f"{prefix}-notify-destination"
    body = b"copy notification source"
    encryption = encryption or {}
    s3.put_object(Bucket=BUCKET, Key=source, Body=body,
                  Metadata={"original": "source"}, Tagging="color=green", **encryption)
    sns = boto3.client(
        "sns", endpoint_url=ENDPOINT, aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        region_name=os.environ.get("RGW_SALAD_ZONEGROUP", "default"),
        config=Config(retries={"max_attempts": 1, "mode": "standard"}),
    )
    with notification_sink() as (events, endpoint):
        topic = sns.create_topic(Name=f"salad-copy-{prefix}-{os.getpid()}",
                                 Attributes={"push-endpoint": endpoint})["TopicArn"]
        try:
            s3.put_bucket_notification_configuration(Bucket=BUCKET,
                NotificationConfiguration={"TopicConfigurations": [{
                    "Id": "salad-copy-notification", "TopicArn": topic,
                    "Events": ["s3:ObjectCreated:Copy"],
                }]})
            arguments = dict(Bucket=BUCKET, Key=destination,
                             CopySource={"Bucket": BUCKET, "Key": source},
                             MetadataDirective="COPY", TaggingDirective="COPY")
            if ignored_metadata:
                arguments["Metadata"] = {"original": "ignored", "extra": "ignored"}
            if encryption:
                arguments.update(CopySourceSSECustomerAlgorithm="AES256",
                                 CopySourceSSECustomerKey=encryption["SSECustomerKey"],
                                 **encryption)
            metadata, tag = {"original": "source"}, "green"
            if replace:
                metadata, tag = {"replacement": "destination"}, "blue"
                arguments.update(MetadataDirective="REPLACE", Metadata=metadata,
                                 TaggingDirective="REPLACE", Tagging="color=blue")
            assert 412 == error_status(lambda: s3.copy_object(
                **arguments, CopySourceIfMatch='"wrong"',
            ))
            assert events.empty()
            assert 404 == error_status(lambda: s3.head_object(
                Bucket=BUCKET, Key=destination, **encryption))
            response = s3.copy_object(**arguments)
            event = canonical_notification(events.get(timeout=10))
            assert "ObjectCreated:Copy" == event["event_name"]
            assert destination == event["object"]["key"]
            assert len(body) == event["object"]["size"]
            assert [{"key": "x-amz-meta-" + key, "val": value}
                    for key, value in metadata.items()] == event["object"]["metadata"], event
            assert [{"key": "color", "val": tag}] == event["object"]["tags"], event
            loaded = s3.get_object(Bucket=BUCKET, Key=destination, **encryption)
            assert body == loaded["Body"].read()
            assert metadata == loaded["Metadata"]
            assert response["VersionId"] == loaded["VersionId"] == event["object"]["versionId"]
            event["object"]["key"] = "destination"
            event["object"]["versionId"] = True
            return event
        finally:
            s3.put_bucket_notification_configuration(Bucket=BUCKET,
                                                     NotificationConfiguration={})
            sns.delete_topic(TopicArn=topic)


def destination_permission_case(s3):
    uid = f"salad-copy-reader-{os.getpid()}"
    access = f"salad-copy-{os.getpid()}"
    secret = "salad-copy-reader-secret"
    subprocess.run(["./bin/radosgw-admin", "-c", "ceph.conf", "user", "create",
                    "--uid", uid, "--display-name", uid,
                    "--access-key", access, "--secret-key", secret],
                   check=True, stdout=subprocess.DEVNULL)
    reader = client(access, secret)
    outcomes = []
    try:
        for enabled in (False, True):
            set_route(enabled)
            prefix = "native" if enabled else "sal"
            source, destination = prefix + "-policy-source", prefix + "-policy-destination"
            s3.put_object(Bucket=BUCKET, Key=source, Body=b"authorized copy",
                          Tagging="color=green")
            arguments = dict(Bucket=BUCKET, Key=destination,
                             CopySource={"Bucket": BUCKET, "Key": source})
            principal = {"AWS": f"arn:aws:iam:::user/{uid}"}
            policy = {"Version": "2012-10-17", "Statement": [
                {"Effect": "Allow", "Principal": principal,
                 "Action": "s3:GetObject", "Resource": f"arn:aws:s3:::{BUCKET}/{source}"},
                {"Effect": "Allow", "Principal": principal,
                 "Action": "s3:PutObject", "Resource": f"arn:aws:s3:::{BUCKET}/{destination}"},
            ]}
            s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
            assert 403 == error_status(lambda: reader.copy_object(**arguments))
            assert 404 == error_status(lambda: s3.head_object(Bucket=BUCKET, Key=destination))
            policy["Statement"].append({"Effect": "Allow", "Principal": principal,
                "Action": "s3:PutObjectTagging", "Resource": f"arn:aws:s3:::{BUCKET}/{destination}",
                "Condition": {"StringEquals": {"s3:RequestObjectTag/color": "green"}}})
            s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
            reader.copy_object(**arguments)
            assert b"authorized copy" == reader.get_object(Bucket=BUCKET, Key=destination)["Body"].read()
            assert 403 == error_status(lambda: reader.copy_object(
                **arguments, TaggingDirective="REPLACE", Tagging="color=blue"))
            assert [{"Key": "color", "Value": "green"}] == reader.get_object_tagging(
                Bucket=BUCKET, Key=destination)["TagSet"]
            s3.delete_bucket_policy(Bucket=BUCKET)
            outcomes.append({"arn_grant": True, "copied_tag_authorized": True,
                             "replacement_tag_denied": True})
        assert outcomes[0] == outcomes[1]
        return outcomes[1]
    finally:
        s3.delete_bucket_policy(Bucket=BUCKET)
        subprocess.run(["./bin/radosgw-admin", "-c", "ceph.conf", "user", "rm", "--uid", uid],
                       check=True, stdout=subprocess.DEVNULL)


def encrypted_copy_case(s3):
    # Use the existing SSE-C configuration and exercise source decoding plus
    # destination encoding with different keys across the copy boundary.
    encryption = dict(SSECustomerAlgorithm="AES256", SSECustomerKey=bytes(range(32)))
    destination_encryption = dict(encryption, SSECustomerKey=bytes(reversed(range(32))))
    def option(name):
        return json.loads(subprocess.check_output(
            ["./bin/ceph", "--admin-daemon", ADMIN_SOCKET,
             "config", "get", name], text=True))[name]

    original_ssl = option("rgw_crypt_require_ssl")
    original_algorithm = option("rgw_crypt_sse_algorithm")
    results = {}
    try:
        set_option("rgw_crypt_require_ssl", "false")
        for algorithm in ("aes-256-cbc", "aes-256-gcm"):
            set_option("rgw_crypt_sse_algorithm", algorithm)
            routes = []
            for enabled in (False, True):
                set_route(enabled)
                prefix = "native" if enabled else "sal"
                source = f"{prefix}-encrypted-source-{algorithm}"
                destination = f"{prefix}-encrypted-destination-{algorithm}"
                body = hashlib.sha256(b"encrypted-copy").digest() * (1 << 15)
                s3.put_object(Bucket=BUCKET, Key=source, Body=body, **encryption)
                response = s3.copy_object(Bucket=BUCKET, Key=destination,
                    CopySource={"Bucket": BUCKET, "Key": source},
                    CopySourceSSECustomerAlgorithm="AES256",
                    CopySourceSSECustomerKey=encryption["SSECustomerKey"],
                    **destination_encryption)
                loaded = s3.get_object(Bucket=BUCKET, Key=destination, **destination_encryption)
                assert body == loaded["Body"].read()
                assert response["VersionId"] == loaded["VersionId"]
                event = notification_case(s3, enabled,
                    f"{prefix}-encrypted-{algorithm}", encryption=encryption)
                routes.append({"source_decoded": True, "destination_reencrypted": True,
                               "notification": event})
            assert routes[0] == routes[1]
            results[algorithm] = routes[1]
        return results
    finally:
        set_option("rgw_crypt_require_ssl", str(original_ssl).lower())
        set_option("rgw_crypt_sse_algorithm", original_algorithm)


def concurrent_case(s3):
    set_route(True)
    source = "concurrent-source"
    body = hashlib.sha256(b"salad-copy").digest() * (1 << 15)
    s3.put_object(Bucket=BUCKET, Key=source, Body=body)

    def copy(index):
        destination = f"concurrent-{index}"
        response = client().copy_object(
            Bucket=BUCKET,
            Key=destination,
            CopySource={"Bucket": BUCKET, "Key": source},
        )
        return destination, response["ResponseMetadata"]["HTTPStatusCode"]

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(copy, range(16)))

    assert all(200 == status for _, status in results), results

    for destination, _ in results:
        assert body == s3.get_object(
            Bucket=BUCKET, Key=destination
        )["Body"].read()


def cleanup(s3, bucket=BUCKET):
    set_route(False)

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

    if objects:
        s3.delete_objects(Bucket=bucket, Delete={"Objects": objects})

    s3.delete_bucket(Bucket=bucket)


def source_permission_case(s3):
    uid = f"salad-copy-source-reader-{os.getpid()}"
    access, secret = uid, "salad-copy-source-secret"
    destination = f"salad-copy-source-destination-{os.getpid()}"
    subprocess.run(["./bin/radosgw-admin", "-c", "ceph.conf", "user", "create",
                    "--uid", uid, "--display-name", uid,
                    "--access-key", access, "--secret-key", secret],
                   check=True, stdout=subprocess.DEVNULL)
    reader = client(access, secret)
    s3.create_bucket(Bucket=destination)
    principal = {"AWS": f"arn:aws:iam:::user/{uid}"}
    s3.put_bucket_policy(Bucket=destination, Policy=json.dumps({
        "Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": principal,
            "Action": ["s3:PutObject", "s3:PutObjectTagging"],
            "Resource": f"arn:aws:s3:::{destination}/*"
        }]
    }))
    results = []
    try:
        for enabled in (False, True):
            set_route(enabled)
            prefix = "native" if enabled else "sal"
            source = f"{prefix}-source-policy"
            version = s3.put_object(Bucket=BUCKET, Key=source, Body=b"source policy",
                                    Tagging="color=green")["VersionId"]
            s3.put_object(Bucket=BUCKET, Key=source + "-red", Body=b"denied tag",
                          Tagging="color=red")
            arguments = dict(Bucket=destination, Key=prefix + "-copied",
                             CopySource={"Bucket": BUCKET, "Key": source})
            policy = {"Version": "2012-10-17", "Statement": [{
                "Effect": "Allow", "Principal": principal,
                "Action": "s3:GetObject", "Resource": f"arn:aws:s3:::{BUCKET}/*",
                "Condition": {"StringEquals": {"s3:ExistingObjectTag/color": "green"}}
            }]}
            s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
            reader.copy_object(**arguments)
            assert b"source policy" == reader.get_object(
                Bucket=destination, Key=arguments["Key"])["Body"].read()
            assert 403 == error_status(lambda: reader.copy_object(
                Bucket=destination, Key=prefix + "-bad-tag",
                CopySource={"Bucket": BUCKET, "Key": source + "-red"}))
            assert 403 == error_status(lambda: reader.copy_object(
                Bucket=destination, Key=prefix + "-version-denied",
                CopySource={"Bucket": BUCKET, "Key": source, "VersionId": version}))
            assert 403 == error_status(lambda: reader.copy_object(
                Bucket=destination, Key=prefix + "-missing-hidden",
                CopySource={"Bucket": BUCKET, "Key": prefix + "-missing"}))
            policy["Statement"][0]["Action"] = ["s3:GetObject", "s3:GetObjectVersion"]
            s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
            reader.copy_object(Bucket=destination, Key=prefix + "-version",
                CopySource={"Bucket": BUCKET, "Key": source, "VersionId": version})
            policy["Statement"].append({
                "Effect": "Allow", "Principal": principal,
                "Action": "s3:ListBucket", "Resource": f"arn:aws:s3:::{BUCKET}"
            })
            s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
            assert 404 == error_status(lambda: reader.copy_object(
                Bucket=destination, Key=prefix + "-missing-visible",
                CopySource={"Bucket": BUCKET, "Key": prefix + "-missing"}))
            for key in ("bad-tag", "version-denied", "missing-hidden", "missing-visible"):
                assert 404 == error_status(lambda: s3.head_object(
                    Bucket=destination, Key=prefix + "-" + key))
            results.append({"tag_authorized": True, "version_action_preserved": True,
                            "missing_key_privacy": True, "no_destination_on_denial": True})
        assert results[0] == results[1]
        return results[1]
    finally:
        s3.delete_bucket_policy(Bucket=BUCKET)
        cleanup(s3, destination)
        subprocess.run(["./bin/radosgw-admin", "-c", "ceph.conf", "user", "rm", "--uid", uid],
                       check=True, stdout=subprocess.DEVNULL)


def source_logging_case(s3):
    source = f"salad-copy-log-source-{os.getpid()}"
    target = f"salad-copy-log-target-{os.getpid()}"
    s3.create_bucket(Bucket=source)
    s3.create_bucket(Bucket=target)
    s3.put_bucket_versioning(Bucket=source, VersioningConfiguration={"Status": "Enabled"})
    version = s3.put_object(Bucket=source, Key="source-key", Body=b"source log")["VersionId"]
    logging_policy = {"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Principal": {"Service": "logging.s3.amazonaws.com"},
        "Action": "s3:PutObject", "Resource": f"arn:aws:s3:::{target}/*",
        "Condition": {"ArnLike": {"aws:SourceArn": f"arn:aws:s3:::{source}"},
                      "StringEquals": {"aws:SourceAccount": "testid"}}
    }]}
    s3.put_bucket_policy(Bucket=target, Policy=json.dumps(logging_policy))
    try:
        s3.put_bucket_logging(Bucket=source, BucketLoggingStatus={"LoggingEnabled": {
            "TargetBucket": target, "TargetPrefix": "source-logs/"
        }})
        set_route(True)
        s3.copy_object(Bucket=BUCKET, Key="source-logging-copy",
                       CopySource={"Bucket": source, "Key": "source-key", "VersionId": version})
        time.sleep(5)
        subprocess.run(["./bin/radosgw-admin", "-c", "ceph.conf", "bucket", "logging",
                        "flush", "--bucket", source], check=True, stdout=subprocess.DEVNULL)
        records = []
        for item in s3.list_objects_v2(Bucket=target).get("Contents", []):
            records.extend(s3.get_object(Bucket=target, Key=item["Key"])["Body"].read()
                           .decode().splitlines())
        copies = [line for line in records if "REST.COPY.OBJECT_GET" in line]
        assert copies, records
        assert any(source in line and "source-key" in line and version in line for line in copies), copies
        return {"source_bucket_configuration": True, "source_identity_and_version": True}
    finally:
        s3.put_bucket_logging(Bucket=source, BucketLoggingStatus={})
        cleanup(s3, source)
        cleanup(s3, target)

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
            sal = copy_case(
                s3, False, f"sal-{name}-source", f"sal-{name}", body
            )
            salad = copy_case(
                s3, True, f"salad-{name}-source", f"salad-{name}", body
            )
            assert sal == salad
            results[name] = salad

        sal = replace_metadata_case(
            s3, False, "sal-replace-source", "sal-replace"
        )
        salad = replace_metadata_case(
            s3, True, "salad-replace-source", "salad-replace"
        )
        assert sal == salad
        results["replace_metadata"] = salad

        sal = conditional_case(
            s3, False, "sal-conditional-source", "sal-conditional"
        )
        salad = conditional_case(
            s3, True, "salad-conditional-source", "salad-conditional"
        )
        assert sal == salad
        results["conditional"] = salad

        results["self_copy_sal"] = self_copy_case(s3, False, "sal-self")
        results["self_copy_salad"] = self_copy_case(
            s3, True, "salad-self"
        )
        assert results["self_copy_sal"] == results["self_copy_salad"]

        s3.put_bucket_versioning(
            Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"}
        )
        sal = versioned_case(
            s3, False, "sal-version-source", "sal-version"
        )
        salad = versioned_case(
            s3, True, "salad-version-source", "salad-version"
        )
        assert sal == salad
        results["versioned"] = salad

        sal = null_version_case(s3, False, "sal")
        salad = null_version_case(s3, True, "salad")
        assert sal == salad
        results["null_and_current"] = salad

        sal = notification_case(s3, False, "sal")
        salad = notification_case(s3, True, "salad")
        assert sal == salad
        results["notification"] = salad
        results["native_replacement_notification"] = notification_case(
            s3, True, "salad-replacement", replace=True)
        results["native_ignored_metadata_notification"] = notification_case(
            s3, True, "salad-ignored-metadata", ignored_metadata=True)
        results["destination_permissions"] = destination_permission_case(s3)
        results["source_permissions"] = source_permission_case(s3)
        results["source_logging"] = source_logging_case(s3)
        results["encrypted_copy"] = encrypted_copy_case(s3)

        concurrent_case(s3)
        results["concurrent"] = "consistent"

        print(json.dumps({"results": results, "status": "passed"},
                         sort_keys=True))
    finally:
        cleanup(s3)


if __name__ == "__main__":
    main()
