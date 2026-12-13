#!/usr/bin/env python3

"""Check mandatory SALAD object ACL updates, identity lookup and selected versions."""

import datetime
import json
import os
import subprocess
import time

from test_rgw_salad_object_legal_hold import (
    native_admission, result_of, signed_put
)
from test_rgw_salad_object_lock_metadata import (
    OTHER_ACCESS_KEY, OTHER_SECRET_KEY, client, create_user,
    remove_user, set_option
)
from test_rgw_salad_bucket_acl import canonical_acl
from test_rgw_salad_bucket_logging import put_target_policy, remove_nonempty_bucket


def admin(*arguments, output=False):
    command = ["./bin/radosgw-admin", "-c", "ceph.conf", *arguments]
    if output:
        return json.loads(subprocess.check_output(command, text=True))
    subprocess.run(command, check=True, stdout=subprocess.DEVNULL)


def put_acl(s3, bucket, key, version=None, **policy):
    arguments = {"Bucket": bucket, "Key": key, **policy}
    if version is not None:
        arguments["VersionId"] = version
    return result_of(lambda: s3.put_object_acl(**arguments))


def get_acl(s3, bucket, key, version=None):
    arguments = {"Bucket": bucket, "Key": key}
    if version is not None:
        arguments["VersionId"] = version
    return canonical_acl(s3.get_object_acl(**arguments))


def data_state(s3, bucket, key, version=None):
    arguments = {"Bucket": bucket, "Key": key}
    if version is not None:
        arguments["VersionId"] = version
    data = s3.get_object(**arguments)
    return {"body": data["Body"].read(), "etag": data["ETag"],
            "version": data.get("VersionId"),
            "tags": s3.get_object_tagging(**arguments)["TagSet"]}


def exercise(owner, other, bucket, promoted, enforced, label, uid, email, account):
    key = f"{label}-versions"
    old = owner.put_object(Bucket=bucket, Key=key, Body=b"old", Tagging="gate=yes")
    current = owner.put_object(Bucket=bucket, Key=key, Body=b"current", Tagging="gate=yes")
    old_version = old["VersionId"]
    acl_owner = owner.get_object_acl(Bucket=bucket, Key=key)["Owner"]
    before_old = data_state(owner, bucket, key, old_version)
    before_current = data_state(owner, bucket, key)
    retained = {"Mode": "GOVERNANCE", "RetainUntilDate":
                datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=2)}
    owner.put_object_retention(Bucket=bucket, Key=key, VersionId=old_version, Retention=retained)
    owner.put_object_legal_hold(Bucket=bucket, Key=key, VersionId=old_version, LegalHold={"Status": "ON"})
    before_lock = owner.get_object_retention(Bucket=bucket, Key=key, VersionId=old_version)["Retention"]

    results = {"current_private": put_acl(owner, bucket, key, ACL="private"),
               "exact_public": put_acl(owner, bucket, key, old_version, ACL="public-read"),
               "repeat_exact": put_acl(owner, bucket, key, old_version, ACL="public-read")}
    assert all(value == {"status": 200} for value in results.values()), results
    assert len(get_acl(owner, bucket, key)["grants"]) == 1
    assert len(get_acl(owner, bucket, key, old_version)["grants"]) == 2

    policy = {"Owner": acl_owner, "Grants": [
        {"Grantee": {"Type": "CanonicalUser", "ID": acl_owner["ID"]}, "Permission": "FULL_CONTROL"},
        {"Grantee": {"Type": "CanonicalUser", "ID": uid}, "Permission": "READ"}]}
    results["canonical_grantee"] = put_acl(owner, bucket, key, AccessControlPolicy=policy)
    assert 200 == results["canonical_grantee"]["status"]
    assert b"current" == other.get_object(Bucket=bucket, Key=key)["Body"].read()
    results["email_header"] = put_acl(owner, bucket, key,
        GrantFullControl=f'id="{acl_owner["ID"]}"', GrantRead=f'emailAddress="{email}"')
    assert 200 == results["email_header"]["status"]
    email_policy = {**policy, "Grants": [policy["Grants"][0],
        {"Grantee": {"Type": "AmazonCustomerByEmail", "EmailAddress": email}, "Permission": "READ"}]}
    results["email_xml"] = put_acl(owner, bucket, key, AccessControlPolicy=email_policy)
    assert 200 == results["email_xml"]["status"]
    assert uid in [grant["id"] for grant in get_acl(owner, bucket, key)["grants"]]
    results["account_grantee"] = put_acl(owner, bucket, key,
        GrantFullControl=f'id="{acl_owner["ID"]}"', GrantRead=f'id="{account}"')
    assert 200 == results["account_grantee"]["status"]
    assert account in [grant["id"] for grant in get_acl(owner, bucket, key)["grants"]]

    for name, target, object_name, version in (
        ("unauthorized", other, key, None),
        ("unauthorized_exact", other, key, old_version),
        ("private_missing", other, "missing", None),
        ("missing", owner, "missing", None),
        ("missing_version", owner, key, "missing-version")
    ):
        results[name] = put_acl(target, bucket, object_name, version, ACL="private")
    assert 403 == results["unauthorized"]["status"] == results["unauthorized_exact"]["status"]
    assert 403 == results["private_missing"]["status"]
    assert 404 == results["missing"]["status"] == results["missing_version"]["status"]
    results["missing_bucket"] = put_acl(owner, f"{bucket}-missing", key, ACL="private")
    assert 404 == results["missing_bucket"]["status"]
    results["owner_change_denied"] = put_acl(owner, bucket, key,
        AccessControlPolicy={**policy, "Owner": {"ID": account}})
    assert 403 == results["owner_change_denied"]["status"]
    results["unknown_canonical"] = put_acl(owner, bucket, key, AccessControlPolicy={
        **policy, "Grants": [{"Grantee": {"Type": "CanonicalUser", "ID": "missing-user"},
                              "Permission": "READ"}]})
    results["unknown_canonical_header"] = put_acl(owner, bucket, key, GrantRead='id="missing-user"')
    results["unknown_email_header"] = put_acl(owner, bucket, key, GrantRead='emailAddress="absent@example.invalid"')
    assert 404 == results["unknown_canonical_header"]["status"] == results["unknown_email_header"]["status"]
    results["unknown_email"] = put_acl(owner, bucket, key,
        AccessControlPolicy={**email_policy, "Grants": [
            {"Grantee": {"Type": "AmazonCustomerByEmail", "EmailAddress": "absent@example.invalid"}, "Permission": "READ"}]})
    results["canned_and_xml"] = put_acl(owner, bucket, key, ACL="private", AccessControlPolicy=policy)
    results["canned_and_header"] = put_acl(owner, bucket, key, ACL="private", GrantRead=f'id="{uid}"')
    results["malformed_xml"] = {"status": signed_put(bucket, f"{key}?acl", b"<bad>")}
    for name in ("unknown_canonical", "unknown_email", "canned_and_xml", "canned_and_header", "malformed_xml"):
        assert 400 == results[name]["status"], (name, results[name])

    set_option("rgw_acl_grants_max_num", "1")
    try:
        results["grant_limit"] = put_acl(owner, bucket, key, AccessControlPolicy=policy)
        assert {"status": 409, "code": "LimitExceeded"} == results["grant_limit"]
    finally:
        set_option("rgw_acl_grants_max_num", "100")

    owner.put_public_access_block(Bucket=bucket, PublicAccessBlockConfiguration={
        "BlockPublicAcls": True, "IgnorePublicAcls": False,
        "BlockPublicPolicy": False, "RestrictPublicBuckets": False})
    try:
        results["block_public"] = put_acl(owner, bucket, key, ACL="public-read")
        results["block_allows_private"] = put_acl(owner, bucket, key, ACL="private")
        assert 403 == results["block_public"]["status"]
        assert 200 == results["block_allows_private"]["status"]
    finally:
        owner.delete_public_access_block(Bucket=bucket)
    owner.put_object(Bucket=enforced, Key=key, Body=b"enforced")
    results["ownership_enforced_no_policy"] = put_acl(owner, enforced, key, ACL="private")
    assert 403 == results["ownership_enforced_no_policy"]["status"]
    owner.put_bucket_policy(Bucket=enforced, Policy=json.dumps({
        "Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": "*",
            "Action": "s3:PutObjectAcl", "Resource": f"arn:aws:s3:::{enforced}/{key}"}]}))
    try:
        results["ownership_enforced"] = put_acl(owner, enforced, key, ACL="private")
        assert {"status": 400, "code": "AccessControlListNotSupported"} == results["ownership_enforced"]
    finally:
        owner.delete_bucket_policy(Bucket=enforced)
    results["null_version"] = put_acl(owner, promoted, "null-object", "null", ACL="authenticated-read")
    assert 200 == results["null_version"]["status"]
    assert 2 == len(get_acl(owner, promoted, "null-object", "null")["grants"])

    permission = {"Effect": "Allow", "Principal": "*", "Action": "s3:PutObjectAcl",
                  "Resource": f"arn:aws:s3:::{bucket}/{key}",
                  "Condition": {"StringEquals": {"s3:ExistingObjectTag/gate": "yes",
                                                 "s3:ResourceTag/gate": "yes"}}}
    owner.put_bucket_policy(Bucket=bucket, Policy=json.dumps({"Version": "2012-10-17", "Statement": [permission]}))
    try:
        results["tag_policy_allowed"] = put_acl(other, bucket, key, ACL="private")
        assert 200 == results["tag_policy_allowed"]["status"]
        owner.put_object_tagging(Bucket=bucket, Key=key, Tagging={"TagSet": [{"Key": "gate", "Value": "no"}]})
        results["tag_policy_denied"] = put_acl(other, bucket, key, ACL="private")
        assert 403 == results["tag_policy_denied"]["status"]
    finally:
        owner.delete_bucket_policy(Bucket=bucket)
        owner.put_object_tagging(Bucket=bucket, Key=key, Tagging={"TagSet": [{"Key": "gate", "Value": "yes"}]})
    assert before_old == data_state(owner, bucket, key, old_version)
    assert before_current == data_state(owner, bucket, key)
    assert before_lock == owner.get_object_retention(Bucket=bucket, Key=key, VersionId=old_version)["Retention"]
    assert "ON" == owner.get_object_legal_hold(Bucket=bucket, Key=key, VersionId=old_version)["LegalHold"]["Status"]
    assert {old_version, current["VersionId"]} == {item["VersionId"] for item in
        owner.list_object_versions(Bucket=bucket, Prefix=key)["Versions"]}
    results["preserves_payload_tags_lock_versions"] = True
    marker_key = f"{label}-marker"
    owner.put_object(Bucket=bucket, Key=marker_key, Body=b"marker")
    marker = owner.delete_object(Bucket=bucket, Key=marker_key)["VersionId"]
    results["current_marker"] = put_acl(owner, bucket, marker_key, ACL="private")
    results["exact_marker"] = put_acl(owner, bucket, marker_key, marker, ACL="private")
    assert results["current_marker"]["status"] >= 400
    assert results["exact_marker"]["status"] >= 400
    return results


def journal(owner, bucket, target, label):
    key = f"{label}-journal"
    old = owner.put_object(Bucket=bucket, Key=key, Body=b"journal-old")["VersionId"]
    owner.put_object(Bucket=bucket, Key=key, Body=b"journal-current")
    put_target_policy(owner, target, bucket, "acl/")
    body = ('<BucketLoggingStatus xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            f'<LoggingEnabled><TargetBucket>{target}</TargetBucket>'
            '<TargetPrefix>acl/</TargetPrefix><LoggingType>Journal</LoggingType>'
            '<RecordsBatchSize>1</RecordsBatchSize></LoggingEnabled></BucketLoggingStatus>').encode()
    assert 200 == signed_put(bucket, "?logging", body)
    try:
        for acl in ("public-read", "private"):
            assert 200 == put_acl(owner, bucket, key, old, ACL=acl)["status"]
        admin("bucket", "logging", "flush", "--bucket", bucket)
        records = [line for item in owner.list_objects_v2(Bucket=target).get("Contents", [])
                   for line in owner.get_object(Bucket=target, Key=item["Key"])["Body"].read().decode().splitlines()]
        matching = [line for line in records if key in line and "REST.PUT.ACL" in line]
        assert len(matching) >= 2 and all(old in line for line in matching), records
        return {"selected_old_version": True, "records": 2}
    finally:
        owner.put_bucket_logging(Bucket=bucket, BucketLoggingStatus={})


def account_owner_equivalence(root, bucket, uid, account, label):
    key = f"{label}-owner-equivalence"
    root.put_object(Bucket=bucket, Key=key, Body=b"account-root")
    assert account == get_acl(root, bucket, key)["owner"]["id"]
    for owner_id in (uid, account):
        policy = {"Owner": {"ID": owner_id}, "Grants": [
            {"Grantee": {"Type": "CanonicalUser", "ID": owner_id},
             "Permission": "FULL_CONTROL"}]}
        assert 200 == put_acl(root, bucket, key, AccessControlPolicy=policy)["status"]
        assert owner_id == get_acl(root, bucket, key)["owner"]["id"]
    assert b"account-root" == root.get_object(Bucket=bucket, Key=key)["Body"].read()
    return {"user_account_owner_equivalence": True}


def main():
    owner = client()
    other = client(OTHER_ACCESS_KEY, OTHER_SECRET_KEY)
    suffix = f"{os.getpid()}-{time.time_ns()}"
    bucket, promoted, enforced, logs = [f"salad-acl-{kind}-{suffix}" for kind in ("versions", "null", "enforced", "logs")]
    uid, email = f"salad-acl-user-{suffix}", f"salad-acl-user-{suffix}@example.invalid"
    created = []
    user_created = False
    account = None
    root_created = False
    root_uid = f"salad-acl-root-{suffix}"
    root_key = f"salad-acl-root-key-{suffix}"
    root_secret = "salad-acl-root-fixture-secret"
    account_bucket = f"salad-acl-account-{suffix}"
    results = {}
    try:
        create_user(uid)
        user_created = True
        admin("user", "modify", "--uid", uid, "--email", email)
        account = admin("account", "create", "--account-name", f"salad-acl-{suffix}", output=True)["id"]
        admin("user", "create", "--uid", root_uid, "--display-name", root_uid,
              "--account-id", account, "--account-root",
              "--access-key", root_key, "--secret-key", root_secret)
        root_created = True
        root = client(root_key, root_secret)
        root.create_bucket(Bucket=account_bucket)
        created.append(account_bucket)
        for name in (bucket, promoted, enforced, logs):
            owner.create_bucket(Bucket=name, **({"ObjectLockEnabledForBucket": True} if name == bucket else {}))
            created.append(name)
        owner.put_object(Bucket=promoted, Key="null-object", Body=b"null")
        owner.put_bucket_versioning(Bucket=promoted, VersioningConfiguration={"Status": "Enabled"})
        owner.put_bucket_ownership_controls(Bucket=enforced, OwnershipControls={"Rules": [{"ObjectOwnership": "BucketOwnerEnforced"}]})
        label = "salad"
        results[label] = exercise(owner, other, bucket, promoted, enforced, label, uid, email, account)
        results[label]["journal"] = journal(owner, bucket, logs, label)
        results[label]["account_owner"] = account_owner_equivalence(
            root, account_bucket, root_uid, account, label)
        assert native_admission(owner, bucket, label, "put_acls",
                    lambda key: put_acl(owner, bucket, key, ACL="private"))
        assert native_admission(owner, bucket, f"{label}-email", "put_acls",
                    lambda key: put_acl(owner, bucket, key, GrantRead=f'emailAddress="{email}"'))
        assert native_admission(root, account_bucket, f"{label}-account", "put_acls",
                    lambda key: put_acl(root, account_bucket, key, AccessControlPolicy={
                        "Owner": {"ID": root_uid}, "Grants": [{"Grantee": {
                            "Type": "CanonicalUser", "ID": account}, "Permission": "FULL_CONTROL"}]}))
        print(json.dumps({"status": "passed", "native": results,
                          "native_admission_observed": True}, indent=2, sort_keys=True))
    finally:
        for name in reversed(created):
            if name == logs:
                remove_nonempty_bucket(owner, name)
            else:
                admin("bucket", "rm", "--bucket", name, "--purge-objects")
        if user_created:
            remove_user(uid)
        if root_created:
            admin("user", "rm", "--uid", root_uid, "--purge-data")
        if account:
            admin("account", "rm", "--account-id", account)


if __name__ == "__main__":
    main()
