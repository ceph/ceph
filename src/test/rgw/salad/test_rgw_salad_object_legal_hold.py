#!/usr/bin/env python3

"""Check mandatory SALAD legal-hold updates, selected versions and policy."""

import datetime
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from botocore.exceptions import ClientError

from test_rgw_salad_object_lock_metadata import (
    ACCESS_KEY, ADMIN_SOCKET, ENDPOINT, OTHER_ACCESS_KEY,
    OTHER_SECRET_KEY, SECRET_KEY, client, create_user, remove_user,
    set_option
)
from test_rgw_salad_bucket_logging import put_target_policy, remove_nonempty_bucket


def result_of(operation):
    try:
        response = operation()
        return {"status": response["ResponseMetadata"]["HTTPStatusCode"]}
    except ClientError as error:
        result = {"status": error.response["ResponseMetadata"]["HTTPStatusCode"],
                  "code": error.response["Error"]["Code"]}
        headers = error.response["ResponseMetadata"].get("HTTPHeaders", {})
        if "x-amz-delete-marker" in headers:
            result["delete_marker"] = headers["x-amz-delete-marker"]
        return result


def signed_put(bucket, resource, body):
    request = AWSRequest(method="PUT", url=f"{ENDPOINT}/{bucket}/{resource}",
                         data=body, headers={"Content-Type": "application/xml"})
    S3SigV4Auth(Credentials(ACCESS_KEY, SECRET_KEY), "s3", "us-east-1").add_auth(request)
    try:
        with urllib.request.urlopen(urllib.request.Request(
                request.url, data=body, headers=dict(request.headers.items()),
                method="PUT"), timeout=10) as response:
            return response.status
    except urllib.error.HTTPError as error:
        return error.code


def hold(s3, bucket, key, status, version=None):
    arguments = {"Bucket": bucket, "Key": key, "LegalHold": {"Status": status}}
    if version is not None:
        arguments["VersionId"] = version
    return result_of(lambda: s3.put_object_legal_hold(**arguments))


def selected_state(s3, bucket, key, version=None):
    arguments = {"Bucket": bucket, "Key": key}
    if version is not None:
        arguments["VersionId"] = version
    response = s3.get_object(**arguments)
    return {"body": response["Body"].read().decode(), "etag": response["ETag"],
            "version": response.get("VersionId"),
            "tags": s3.get_object_tagging(**arguments)["TagSet"],
            "acl": s3.get_object_acl(**arguments)["Grants"]}


def exercise(owner, other, locked, unlocked, promoted, label):
    key = f"{label}-versions"
    retention = {"Mode": "GOVERNANCE", "RetainUntilDate":
                 datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
                 + datetime.timedelta(days=1)}
    old = owner.put_object(Bucket=locked, Key=key, Body=b"old", Tagging="gate=yes&resource=object")
    current = owner.put_object(Bucket=locked, Key=key, Body=b"current", Tagging="gate=no")
    owner.put_object_retention(Bucket=locked, Key=key,
                               VersionId=old["VersionId"], Retention=retention)
    before_old = selected_state(owner, locked, key, old["VersionId"])
    before_current = selected_state(owner, locked, key)
    results = {"current_on": hold(owner, locked, key, "ON"),
               "old_on": hold(owner, locked, key, "ON", old["VersionId"])}
    assert {"status": 200} == results["current_on"] == results["old_on"]
    assert "ON" == owner.get_object_legal_hold(Bucket=locked, Key=key)["LegalHold"]["Status"]
    assert "ON" == owner.get_object_legal_hold(Bucket=locked, Key=key,
                                               VersionId=old["VersionId"])["LegalHold"]["Status"]
    results["old_off"] = hold(owner, locked, key, "OFF", old["VersionId"])
    assert "ON" == owner.get_object_legal_hold(Bucket=locked, Key=key)["LegalHold"]["Status"]
    assert "OFF" == owner.get_object_legal_hold(Bucket=locked, Key=key,
                                                VersionId=old["VersionId"])["LegalHold"]["Status"]
    results["current_off"] = hold(owner, locked, key, "OFF")
    results["repeat_off"] = hold(owner, locked, key, "OFF")
    assert {"status": 200} == results["old_off"] == results["current_off"] == results["repeat_off"]
    assert before_old == selected_state(owner, locked, key, old["VersionId"])
    assert before_current == selected_state(owner, locked, key)
    assert retention == owner.get_object_retention(Bucket=locked, Key=key,
                                                   VersionId=old["VersionId"])["Retention"]
    assert {old["VersionId"], current["VersionId"]} == {
        item["VersionId"] for item in owner.list_object_versions(
            Bucket=locked, Prefix=key)["Versions"]}
    results["preserves_payload_acl_tags_retention_versions"] = True

    for name, target, bucket, object_name, version in (
        ("unauthorized", other, locked, key, None),
        ("private_missing", other, locked, "missing", None),
        ("missing", owner, locked, "missing", None),
        ("missing_version", owner, locked, key, "missing-version"),
        ("missing_bucket", owner, f"{locked}-missing", key, None),
        ("unlocked_bucket", owner, unlocked, "unlocked", None)
    ):
        results[name] = hold(target, bucket, object_name, "ON", version)
    assert 403 == results["unauthorized"]["status"] == results["private_missing"]["status"]
    assert 404 == results["missing"]["status"] == results["missing_version"]["status"]
    assert 404 == results["missing_bucket"]["status"]
    assert 400 == results["unlocked_bucket"]["status"]
    for name, body in (("bad_xml", b"<LegalHold>"),
                       ("bad_status", b"<LegalHold><Status>INVALID</Status></LegalHold>"),
                       ("missing_status", b"<LegalHold></LegalHold>")):
        results[name] = signed_put(locked, f"{key}?legal-hold", body)
        assert 400 == results[name]
    assert "OFF" == owner.get_object_legal_hold(Bucket=locked, Key=key)["LegalHold"]["Status"]
    owner.delete_object(Bucket=locked, Key=key)
    results["delete_marker"] = hold(owner, locked, key, "ON")
    assert 404 == results["delete_marker"]["status"]

    results["null_on"] = hold(owner, promoted, "null-object", "ON", "null")
    assert 200 == results["null_on"]["status"]
    assert "ON" == owner.get_object_legal_hold(Bucket=promoted, Key="null-object",
                                               VersionId="null")["LegalHold"]["Status"]
    results["null_off"] = hold(owner, promoted, "null-object", "OFF", "null")
    assert 200 == results["null_off"]["status"]
    assert b"null" == owner.get_object(Bucket=promoted, Key="null-object",
                                      VersionId="null")["Body"].read()

    policy_key = f"{label}-policy"
    owner.put_object(Bucket=locked, Key=policy_key, Body=b"policy",
                     Tagging="gate=yes&resource=object")
    owner.put_bucket_policy(Bucket=locked, Policy=json.dumps({
        "Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": "*", "Action": "s3:PutObjectLegalHold",
            "Resource": f"arn:aws:s3:::{locked}/{policy_key}",
            "Condition": {"StringEquals": {"s3:ExistingObjectTag/gate": "yes",
                                           "s3:ResourceTag/resource": "object"}}
        }]
    }))
    try:
        results["tag_policy_allowed"] = hold(other, locked, policy_key, "ON")
        assert 200 == results["tag_policy_allowed"]["status"]
        assert "ON" == owner.get_object_legal_hold(Bucket=locked, Key=policy_key)["LegalHold"]["Status"]
        owner.put_object_tagging(Bucket=locked, Key=policy_key,
                                 Tagging={"TagSet": [{"Key": "gate", "Value": "no"}]})
        results["tag_policy_denied"] = hold(other, locked, policy_key, "OFF")
        assert 403 == results["tag_policy_denied"]["status"]
        assert "ON" == owner.get_object_legal_hold(Bucket=locked, Key=policy_key)["LegalHold"]["Status"]
        hold(owner, locked, policy_key, "OFF")
    finally:
        owner.delete_bucket_policy(Bucket=locked)
    return results


def journal(owner, source, target, label):
    key = f"{label}-journal"
    old = owner.put_object(Bucket=source, Key=key, Body=b"old journal")
    owner.put_object(Bucket=source, Key=key, Body=b"current journal")
    put_target_policy(owner, target, source, "hold/*")
    body = (f'<BucketLoggingStatus xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            f'<LoggingEnabled><TargetBucket>{target}</TargetBucket>'
            f'<TargetPrefix>hold/</TargetPrefix><LoggingType>Journal</LoggingType>'
            f'<RecordsBatchSize>1</RecordsBatchSize></LoggingEnabled></BucketLoggingStatus>').encode()
    assert 200 == signed_put(source, "?logging", body)
    try:
        assert 200 == hold(owner, source, key, "ON", old["VersionId"])["status"]
        assert 200 == hold(owner, source, key, "OFF", old["VersionId"])["status"]
        subprocess.run(["./bin/radosgw-admin", "-c", "ceph.conf", "bucket", "logging",
                        "flush", "--bucket", source], check=True, stdout=subprocess.DEVNULL)
        records = [line for item in owner.list_objects_v2(Bucket=target).get("Contents", [])
                   for line in owner.get_object(Bucket=target, Key=item["Key"])["Body"].read().decode().splitlines()]
        assert any(key in line and old["VersionId"] in line and source in line
                   and "REST.PUT.LEGAL_HOLD" in line for line in records), records
        return {"selected_old_version": True}
    finally:
        owner.put_bucket_logging(Bucket=source, BucketLoggingStatus={})


def native_admission(owner, bucket, label, operation, mutation):
    key = f"{label}-native-admission"
    owner.put_object(Bucket=bucket, Key=key, Body=b"admission")
    previous = json.loads(subprocess.check_output(
        ["./bin/ceph", "--admin-daemon", ADMIN_SOCKET, "config", "get", "debug_rgw"],
        text=True))["debug_rgw"]
    logs = [Path(os.environ["RGW_SALAD_LOG"])] if "RGW_SALAD_LOG" in os.environ else list(Path("out").glob("radosgw*.log"))
    offsets = {log: log.stat().st_size for log in logs}
    try:
        set_option("debug_rgw", "30/30")
        assert 200 == mutation(key)["status"]
    finally:
        set_option("debug_rgw", previous)
    feature = {"put_acls": "put_object_acl", "put_obj_retention": "put_object_retention",
               "put_obj_legal_hold": "put_object_legal_hold"}[operation]
    found = False
    for log, offset in offsets.items():
        with log.open(errors="replace") as stream:
            stream.seek(offset)
            found |= any(f"serving route=native feature={feature}" in line for line in stream)
    assert found, f"Native {operation} request admission was not observed"
    return True


def cleanup_bucket(owner, bucket, locked):
    for page in owner.get_paginator("list_object_versions").paginate(Bucket=bucket):
        for item in page.get("Versions", []):
            if locked:
                hold(owner, bucket, item["Key"], "OFF", item["VersionId"])
            owner.delete_object(Bucket=bucket, Key=item["Key"], VersionId=item["VersionId"],
                                BypassGovernanceRetention=True)
        for item in page.get("DeleteMarkers", []):
            owner.delete_object(Bucket=bucket, Key=item["Key"], VersionId=item["VersionId"])
    owner.delete_bucket(Bucket=bucket)


def main():
    owner = client()
    other = client(OTHER_ACCESS_KEY, OTHER_SECRET_KEY)
    suffix = f"{os.getpid()}-{time.time_ns()}"
    locked = f"salad-hold-{suffix}"
    unlocked = f"salad-hold-unlocked-{suffix}"
    promoted = f"salad-hold-promoted-{suffix}"
    logs = f"salad-hold-logs-{suffix}"
    uid = f"salad-hold-user-{suffix}"
    created = []
    user_created = False
    results = {}
    try:
        create_user(uid)
        user_created = True
        for bucket, locked_flag in ((locked, True), (unlocked, False),
                                    (promoted, False), (logs, False)):
            options = {"ObjectLockEnabledForBucket": True} if locked_flag else {}
            owner.create_bucket(Bucket=bucket, **options)
            created.append(bucket)
        owner.put_object(Bucket=unlocked, Key="unlocked", Body=b"unlocked")
        owner.put_object(Bucket=promoted, Key="null-object", Body=b"null")
        owner.put_bucket_versioning(Bucket=promoted, VersioningConfiguration={"Status": "Enabled"})
        owner.put_object_lock_configuration(Bucket=promoted,
                                            ObjectLockConfiguration={"ObjectLockEnabled": "Enabled"})
        results["salad"] = exercise(owner, other, locked, unlocked, promoted, "salad")
        results["salad"]["journal"] = journal(owner, locked, logs, "salad")
        assert native_admission(owner, locked, "salad", "put_obj_legal_hold",
                                lambda key: hold(owner, locked, key, "OFF"))
        print(json.dumps({"status": "passed", "native": results,
                          "native_admission_observed": True},
                         indent=2, sort_keys=True))
    finally:
        for bucket in reversed(created):
            if bucket == logs:
                remove_nonempty_bucket(owner, bucket)
            else:
                cleanup_bucket(owner, bucket, bucket in (locked, promoted))
        if user_created:
            remove_user(uid)


if __name__ == "__main__":
    main()
