#!/usr/bin/env python3

"""Check mandatory SALAD retention rules and selected versions."""

import datetime
import json
import os
import subprocess
import time

from test_rgw_salad_object_legal_hold import (
    hold, native_admission, result_of, selected_state, signed_put
)
from test_rgw_salad_object_lock_metadata import (
    OTHER_ACCESS_KEY, OTHER_SECRET_KEY, client, create_user,
    remove_user, set_option
)
from test_rgw_salad_bucket_logging import put_target_policy, remove_nonempty_bucket


def retain(s3, bucket, key, mode, until, version=None, bypass=False):
    arguments = {"Bucket": bucket, "Key": key,
                 "Retention": {"Mode": mode, "RetainUntilDate": until},
                 "BypassGovernanceRetention": bypass}
    if version is not None:
        arguments["VersionId"] = version
    return result_of(lambda: s3.put_object_retention(**arguments))


def retention(s3, bucket, key, version=None):
    arguments = {"Bucket": bucket, "Key": key}
    if version is not None:
        arguments["VersionId"] = version
    return s3.get_object_retention(**arguments)["Retention"]


def expect_retention(s3, bucket, key, mode, until, version=None):
    assert {"Mode": mode, "RetainUntilDate": until} == retention(
        s3, bucket, key, version)


def exercise(owner, other, locked, unlocked, promoted, label, dates):
    one, two, three, four = dates
    key = f"{label}-versions"
    old = owner.put_object(Bucket=locked, Key=key, Body=b"old",
                           Tagging="gate=yes&resource=object")["VersionId"]
    current = owner.put_object(Bucket=locked, Key=key, Body=b"current",
                               Tagging="gate=no")["VersionId"]
    assert 200 == hold(owner, locked, key, "ON", old)["status"]
    assert 200 == hold(owner, locked, key, "OFF", current)["status"]
    before_old = selected_state(owner, locked, key, old)
    before_current = selected_state(owner, locked, key)
    results = {"old_initial": retain(owner, locked, key, "GOVERNANCE", two, old),
               "current_initial": retain(owner, locked, key, "GOVERNANCE", three)}
    assert {"status": 200} == results["old_initial"] == results["current_initial"]
    results["old_extend"] = retain(owner, locked, key, "GOVERNANCE", three, old)
    expect_retention(owner, locked, key, "GOVERNANCE", three)
    results["current_extend"] = retain(owner, locked, key, "GOVERNANCE", four)
    expect_retention(owner, locked, key, "GOVERNANCE", three, old)
    results["repeat"] = retain(owner, locked, key, "GOVERNANCE", four)
    assert {"status": 200} == results["old_extend"] == results["current_extend"] == results["repeat"]
    results["shorten_no_bypass"] = retain(owner, locked, key, "GOVERNANCE", one, old)
    assert 403 == results["shorten_no_bypass"]["status"]
    expect_retention(owner, locked, key, "GOVERNANCE", three, old)
    results["shorten_with_bypass"] = retain(owner, locked, key, "GOVERNANCE", two, old, True)
    assert 200 == results["shorten_with_bypass"]["status"]
    expect_retention(owner, locked, key, "GOVERNANCE", two, old)
    expect_retention(owner, locked, key, "GOVERNANCE", four)
    assert before_old == selected_state(owner, locked, key, old)
    assert before_current == selected_state(owner, locked, key)
    assert "ON" == owner.get_object_legal_hold(Bucket=locked, Key=key,
                                               VersionId=old)["LegalHold"]["Status"]
    assert "OFF" == owner.get_object_legal_hold(Bucket=locked, Key=key)["LegalHold"]["Status"]
    assert {old, current} == {item["VersionId"] for item in owner.list_object_versions(
        Bucket=locked, Prefix=key)["Versions"]}
    results["preserves_payload_acl_tags_hold_versions"] = True

    for name, target, bucket, object_name, version in (
        ("unauthorized", other, locked, key, None),
        ("private_missing", other, locked, "missing", None),
        ("missing", owner, locked, "missing", None),
        ("missing_version", owner, locked, key, "missing-version"),
        ("missing_bucket", owner, f"{locked}-missing", key, None),
        ("unlocked_bucket", owner, unlocked, "unlocked", None)
    ):
        results[name] = retain(target, bucket, object_name, "GOVERNANCE", three, version)
    assert 403 == results["unauthorized"]["status"] == results["private_missing"]["status"]
    assert 404 == results["missing"]["status"] == results["missing_version"]["status"]
    assert 404 == results["missing_bucket"]["status"]
    assert 400 == results["unlocked_bucket"]["status"]
    future = three.strftime("%Y-%m-%dT%H:%M:%SZ")
    past = (one - datetime.timedelta(days=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
    for name, body in (
        ("bad_xml", "<Retention>"),
        ("bad_mode", f"<Retention><Mode>INVALID</Mode><RetainUntilDate>{future}</RetainUntilDate></Retention>"),
        ("missing_mode", f"<Retention><RetainUntilDate>{future}</RetainUntilDate></Retention>"),
        ("missing_date", "<Retention><Mode>GOVERNANCE</Mode></Retention>"),
        ("bad_date", "<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>invalid</RetainUntilDate></Retention>"),
        ("past_date", f"<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>{past}</RetainUntilDate></Retention>")
    ):
        results[name] = signed_put(locked, f"{key}?retention", body.encode())
        assert 400 == results[name]
    expect_retention(owner, locked, key, "GOVERNANCE", four)
    owner.delete_object(Bucket=locked, Key=key)
    results["delete_marker"] = retain(owner, locked, key, "GOVERNANCE", three)
    assert 404 == results["delete_marker"]["status"]

    modes = f"{label}-modes"
    owner.put_object(Bucket=locked, Key=modes, Body=b"modes")
    assert 200 == retain(owner, locked, modes, "GOVERNANCE", three)["status"]
    results["governance_to_compliance_no_bypass"] = retain(
        owner, locked, modes, "COMPLIANCE", three)
    assert 403 == results["governance_to_compliance_no_bypass"]["status"]
    expect_retention(owner, locked, modes, "GOVERNANCE", three)
    results["governance_to_compliance_bypass"] = retain(
        owner, locked, modes, "COMPLIANCE", three, bypass=True)
    results["compliance_extend"] = retain(owner, locked, modes, "COMPLIANCE", four)
    results["compliance_repeat"] = retain(owner, locked, modes, "COMPLIANCE", four)
    assert {"status": 200} == results["governance_to_compliance_bypass"] == results["compliance_extend"] == results["compliance_repeat"]
    results["compliance_shorten_bypass"] = retain(
        owner, locked, modes, "COMPLIANCE", two, bypass=True)
    results["compliance_downgrade_bypass"] = retain(
        owner, locked, modes, "GOVERNANCE", four, bypass=True)
    assert 403 == results["compliance_shorten_bypass"]["status"] == results["compliance_downgrade_bypass"]["status"]
    expect_retention(owner, locked, modes, "COMPLIANCE", four)

    results["null_initial"] = retain(owner, promoted, "null-object", "GOVERNANCE", three, "null")
    results["null_extend"] = retain(owner, promoted, "null-object", "GOVERNANCE", four, "null")
    results["null_shorten_bypass"] = retain(owner, promoted, "null-object", "GOVERNANCE", three, "null", True)
    assert {"status": 200} == results["null_initial"] == results["null_extend"] == results["null_shorten_bypass"]
    expect_retention(owner, promoted, "null-object", "GOVERNANCE", three, "null")
    assert b"null" == owner.get_object(Bucket=promoted, Key="null-object",
                                      VersionId="null")["Body"].read()

    policy_key = f"{label}-policy"
    owner.put_object(Bucket=locked, Key=policy_key, Body=b"policy",
                     Tagging="gate=yes&resource=object")
    assert 200 == retain(owner, locked, policy_key, "GOVERNANCE", three)["status"]
    permission = {"Effect": "Allow", "Principal": "*", "Action": "s3:PutObjectRetention",
                  "Resource": f"arn:aws:s3:::{locked}/{policy_key}",
                  "Condition": {"StringEquals": {"s3:ExistingObjectTag/gate": "yes",
                                                 "s3:ResourceTag/resource": "object"}}}
    bypass = {**permission, "Effect": "Deny", "Action": "s3:BypassGovernanceRetention"}
    def put_policy():
        owner.put_bucket_policy(Bucket=locked, Policy=json.dumps({
            "Version": "2012-10-17", "Statement": [permission, bypass]}))
    put_policy()
    try:
        results["tag_policy_allowed"] = retain(other, locked, policy_key, "GOVERNANCE", four)
        assert 200 == results["tag_policy_allowed"]["status"]
        results["bypass_header_without_permission"] = retain(
            other, locked, policy_key, "GOVERNANCE", two, bypass=True)
        results["bypass_without_header"] = retain(other, locked, policy_key, "GOVERNANCE", two)
        assert 403 == results["bypass_header_without_permission"]["status"] == results["bypass_without_header"]["status"]
        expect_retention(owner, locked, policy_key, "GOVERNANCE", four)
        bypass["Effect"] = "Allow"
        put_policy()
        results["bypass_permission_without_header"] = retain(
            other, locked, policy_key, "GOVERNANCE", three)
        assert 403 == results["bypass_permission_without_header"]["status"]
        results["bypass_permission_and_header"] = retain(
            other, locked, policy_key, "GOVERNANCE", three, bypass=True)
        assert 200 == results["bypass_permission_and_header"]["status"]
        owner.put_object_tagging(Bucket=locked, Key=policy_key,
                                 Tagging={"TagSet": [{"Key": "gate", "Value": "no"}]})
        results["tag_policy_denied"] = retain(other, locked, policy_key, "GOVERNANCE", four)
        assert 403 == results["tag_policy_denied"]["status"]
        expect_retention(owner, locked, policy_key, "GOVERNANCE", three)
    finally:
        owner.delete_bucket_policy(Bucket=locked)
    return results


def journal(owner, source, target, label, dates):
    key = f"{label}-journal"
    old = owner.put_object(Bucket=source, Key=key, Body=b"old journal")["VersionId"]
    owner.put_object(Bucket=source, Key=key, Body=b"current journal")
    assert 200 == retain(owner, source, key, "GOVERNANCE", dates[1], old)["status"]
    put_target_policy(owner, target, source, "retention/*")
    body = (f'<BucketLoggingStatus xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            f'<LoggingEnabled><TargetBucket>{target}</TargetBucket>'
            f'<TargetPrefix>retention/</TargetPrefix><LoggingType>Journal</LoggingType>'
            f'<RecordsBatchSize>1</RecordsBatchSize></LoggingEnabled></BucketLoggingStatus>').encode()
    assert 200 == signed_put(source, "?logging", body)
    try:
        for until in dates[2:]:
            assert 200 == retain(owner, source, key, "GOVERNANCE", until, old)["status"]
        subprocess.run(["./bin/radosgw-admin", "-c", "ceph.conf", "bucket", "logging",
                        "flush", "--bucket", source], check=True, stdout=subprocess.DEVNULL)
        records = [line for item in owner.list_objects_v2(Bucket=target).get("Contents", [])
                   for line in owner.get_object(Bucket=target, Key=item["Key"])["Body"].read().decode().splitlines()]
        matching = [line for line in records if key in line and "REST.PUT.RETENTION" in line]
        assert len(matching) >= 2 and all(old in line and source in line for line in matching), records
        return {"selected_old_version": True, "extensions_recorded": True}
    finally:
        owner.put_bucket_logging(Bucket=source, BucketLoggingStatus={})


def main():
    owner = client()
    other = client(OTHER_ACCESS_KEY, OTHER_SECRET_KEY)
    suffix = f"{os.getpid()}-{time.time_ns()}"
    locked = f"salad-retention-{suffix}"
    unlocked = f"salad-retention-unlocked-{suffix}"
    promoted = f"salad-retention-promoted-{suffix}"
    logs = f"salad-retention-logs-{suffix}"
    uid = f"salad-retention-user-{suffix}"
    now = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
    dates = [now + datetime.timedelta(days=n) for n in range(1, 5)]
    created = []
    user_created = False
    results = {}
    try:
        create_user(uid)
        user_created = True
        for bucket, locked_flag in ((locked, True), (unlocked, False),
                                    (promoted, False), (logs, False)):
            owner.create_bucket(Bucket=bucket, **({"ObjectLockEnabledForBucket": True} if locked_flag else {}))
            created.append(bucket)
        owner.put_object(Bucket=unlocked, Key="unlocked", Body=b"unlocked")
        owner.put_object(Bucket=promoted, Key="null-object", Body=b"null")
        owner.put_bucket_versioning(Bucket=promoted, VersioningConfiguration={"Status": "Enabled"})
        owner.put_object_lock_configuration(Bucket=promoted,
                                            ObjectLockConfiguration={"ObjectLockEnabled": "Enabled"})
        results["salad"] = exercise(owner, other, locked, unlocked, promoted, "salad", dates)
        results["salad"]["journal"] = journal(owner, locked, logs, "salad", dates)
        assert native_admission(owner, locked, "salad", "put_obj_retention",
                                lambda key: retain(owner, locked, key, "GOVERNANCE", dates[2]))
        print(json.dumps({"status": "passed", "native": results,
                          "native_admission_observed": True},
                         indent=2, sort_keys=True))
    finally:
        for bucket in reversed(created):
            if bucket == logs:
                remove_nonempty_bucket(owner, bucket)
                continue
            # Administrative removal is limited to this fixture's buckets;
            # compliance retention intentionally prevents ordinary S3 cleanup.
            subprocess.run(["./bin/radosgw-admin", "-c", "ceph.conf", "bucket", "rm",
                            "--bucket", bucket, "--purge-objects"], check=True,
                           stdout=subprocess.DEVNULL)
        if user_created:
            remove_user(uid)


if __name__ == "__main__":
    main()
