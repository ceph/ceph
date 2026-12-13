#!/usr/bin/env python3

"""Check mandatory SALAD tagging reads and mutations."""

import json
import os
import subprocess
import time
import urllib.parse
import urllib.request

import boto3
from botocore.client import Config
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from botocore.exceptions import ClientError

from test_rgw_salad_bucket_logging import put_target_policy, remove_nonempty_bucket


ENDPOINT = os.environ.get("RGW_SALAD_ENDPOINT", "http://127.0.0.1:8000")
ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "0555b35654ad1656d804")
SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q==")
OTHER_ACCESS_KEY = "salad-object-tags-access"
OTHER_SECRET_KEY = "salad-object-tags-secret"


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


def create_user(uid):
    subprocess.run(
        ["./bin/radosgw-admin", "-c", "ceph.conf", "user", "create",
         "--uid", uid, "--display-name", uid,
         "--access-key", OTHER_ACCESS_KEY,
         "--secret-key", OTHER_SECRET_KEY],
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


def canonical_result(operation):
    try:
        response = operation()

        return {
            "status": response["ResponseMetadata"]["HTTPStatusCode"],
            "tags": sorted(
                response.get("TagSet", []), key=lambda tag: (tag["Key"], tag["Value"])
            )
        }
    except ClientError as error:
        result = {
            "status": error.response["ResponseMetadata"]["HTTPStatusCode"],
            "code": error.response["Error"]["Code"]
        }
        headers = error.response["ResponseMetadata"].get("HTTPHeaders", {})

        if "x-amz-delete-marker" in headers:
            result["delete_marker"] = headers["x-amz-delete-marker"]

        return result


def exercise_path(owner, other, bucket, tagged, untagged, deleted,
                  tagged_version):

    return {
        "tagged": canonical_result(
            lambda: owner.get_object_tagging(Bucket=bucket, Key=tagged)
        ),
        "untagged": canonical_result(
            lambda: owner.get_object_tagging(Bucket=bucket, Key=untagged)
        ),
        "explicit_version": canonical_result(
            lambda: owner.get_object_tagging(
                Bucket=bucket, Key=tagged, VersionId=tagged_version
            )
        ),
        "missing_version": canonical_result(
            lambda: owner.get_object_tagging(
                Bucket=bucket, Key=tagged, VersionId="missing-version"
            )
        ),
        "missing": canonical_result(
            lambda: owner.get_object_tagging(Bucket=bucket, Key="missing")
        ),
        "delete_marker": canonical_result(
            lambda: owner.get_object_tagging(Bucket=bucket, Key=deleted)
        ),
        "unauthorized": canonical_result(
            lambda: other.get_object_tagging(Bucket=bucket, Key=tagged)
        )
    }


def remove_all_versions(s3, bucket):
    response = s3.list_object_versions(Bucket=bucket)
    objects = [
        {"Key": item["Key"], "VersionId": item["VersionId"]}
        for group in ("Versions", "DeleteMarkers")
        for item in response.get(group, [])
    ]

    if objects:
        s3.delete_objects(Bucket=bucket, Delete={"Objects": objects})


def exercise_mutations(owner, other, bucket):
    key = f"mutation-{time.time_ns()}"
    old = owner.put_object(Bucket=bucket, Key=key, Body=b"old", Tagging="gate=yes")
    current = owner.put_object(Bucket=bucket, Key=key, Body=b"current", Tagging="gate=yes")
    old_version = old["VersionId"]
    replacement = {"TagSet": [{"Key": "updated", "Value": "yes"}]}
    results = {}
    results["put_old"] = canonical_result(lambda: owner.put_object_tagging(
        Bucket=bucket, Key=key, VersionId=old_version, Tagging=replacement))
    results["old_tags"] = canonical_result(lambda: owner.get_object_tagging(
        Bucket=bucket, Key=key, VersionId=old_version))
    results["current_tags"] = canonical_result(lambda: owner.get_object_tagging(
        Bucket=bucket, Key=key))
    assert replacement["TagSet"] == results["old_tags"]["tags"]
    assert [{"Key": "gate", "Value": "yes"}] == results["current_tags"]["tags"]

    results["empty_set"] = canonical_result(lambda: owner.put_object_tagging(
        Bucket=bucket, Key=key, Tagging={"TagSet": []}))
    assert [] == owner.get_object_tagging(Bucket=bucket, Key=key)["TagSet"]
    results["put_current"] = canonical_result(lambda: owner.put_object_tagging(
        Bucket=bucket, Key=key, Tagging=replacement))
    results["invalid_tags"] = canonical_result(lambda: owner.put_object_tagging(
        Bucket=bucket, Key=key,
        Tagging={"TagSet": [{"Key": str(index), "Value": "value"} for index in range(11)]}))
    assert 400 == results["invalid_tags"]["status"]
    assert replacement["TagSet"] == owner.get_object_tagging(Bucket=bucket, Key=key)["TagSet"]

    for operation in ("put_object_tagging", "delete_object_tagging"):
        arguments = {"Tagging": replacement} if "put_object_tagging" == operation else {}
        results[f"{operation}_unauthorized"] = canonical_result(lambda: getattr(other, operation)(
            Bucket=bucket, Key=key, **arguments))
        results[f"{operation}_private_missing"] = canonical_result(lambda: getattr(other, operation)(
            Bucket=bucket, Key="missing", **arguments))
        results[f"{operation}_missing"] = canonical_result(lambda: getattr(owner, operation)(
            Bucket=bucket, Key="missing", **arguments))
        results[f"{operation}_missing_version"] = canonical_result(lambda: getattr(owner, operation)(
            Bucket=bucket, Key=key, VersionId="missing-version", **arguments))
        assert 403 == results[f"{operation}_unauthorized"]["status"]
        assert 403 == results[f"{operation}_private_missing"]["status"]
        assert 404 == results[f"{operation}_missing"]["status"]
        assert 404 == results[f"{operation}_missing_version"]["status"]

    results["delete_current"] = canonical_result(lambda: owner.delete_object_tagging(
        Bucket=bucket, Key=key))
    results["delete_again"] = canonical_result(lambda: owner.delete_object_tagging(
        Bucket=bucket, Key=key))
    assert 204 == results["delete_current"]["status"] == results["delete_again"]["status"]
    assert [] == owner.get_object_tagging(Bucket=bucket, Key=key)["TagSet"]
    assert replacement["TagSet"] == owner.get_object_tagging(
        Bucket=bucket, Key=key, VersionId=old_version)["TagSet"]
    assert b"old" == owner.get_object(Bucket=bucket, Key=key, VersionId=old_version)["Body"].read()
    assert b"current" == owner.get_object(Bucket=bucket, Key=key)["Body"].read()
    assert current["ETag"] == owner.head_object(Bucket=bucket, Key=key)["ETag"]
    assert {old_version, current["VersionId"]} == {
        item["VersionId"] for item in owner.list_object_versions(Bucket=bucket, Prefix=key)["Versions"]}

    owner.delete_object(Bucket=bucket, Key=key)
    results["put_delete_marker"] = canonical_result(lambda: owner.put_object_tagging(
        Bucket=bucket, Key=key, Tagging=replacement))
    results["delete_delete_marker"] = canonical_result(lambda: owner.delete_object_tagging(
        Bucket=bucket, Key=key))
    assert 404 == results["put_delete_marker"]["status"] == results["delete_delete_marker"]["status"]
    return results


def exercise_tag_policy(owner, other, bucket):
    key = "policy-tags"
    owner.put_object(Bucket=bucket, Key=key, Body=b"policy", Tagging="gate=yes&resource=object")
    owner.put_bucket_tagging(Bucket=bucket, Tagging={"TagSet": [{"Key": "resource", "Value": "bucket"}]})
    policy = {"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Principal": "*", "Action": "s3:PutObjectTagging",
        "Resource": f"arn:aws:s3:::{bucket}/{key}",
        "Condition": {"StringEquals": {"s3:ExistingObjectTag/gate": "yes",
                                       "s3:ResourceTag/resource": "bucket"}}
    }, {
        "Effect": "Allow", "Principal": "*", "Action": "s3:DeleteObjectTagging",
        "Resource": f"arn:aws:s3:::{bucket}/{key}",
        "Condition": {"StringEquals": {"s3:ExistingObjectTag/gate": "yes",
                                       "s3:ResourceTag/resource": "object"}}
    }]}
    owner.put_bucket_policy(Bucket=bucket, Policy=json.dumps(policy))
    tags = {"TagSet": [{"Key": "gate", "Value": "yes"}, {"Key": "resource", "Value": "object"}]}
    try:
        allowed_put = canonical_result(lambda: other.put_object_tagging(
            Bucket=bucket, Key=key, Tagging=tags))
        allowed_delete = canonical_result(lambda: other.delete_object_tagging(Bucket=bucket, Key=key))
        denied_put = canonical_result(lambda: other.put_object_tagging(
            Bucket=bucket, Key=key, Tagging=tags))
        denied_delete = canonical_result(lambda: other.delete_object_tagging(Bucket=bucket, Key=key))
        assert 200 == allowed_put["status"]
        assert 204 == allowed_delete["status"]
        assert 403 == denied_put["status"] == denied_delete["status"]
        return {"put_allowed": allowed_put, "delete_allowed": allowed_delete,
                "put_denied": denied_put, "delete_denied": denied_delete}
    finally:
        owner.delete_bucket_policy(Bucket=bucket)


def exercise_null_version(owner, bucket):
    owner.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Suspended"})
    key = f"null-tags-{time.time_ns()}"
    owner.put_object(Bucket=bucket, Key=key, Body=b"null", Tagging="version=null")
    owner.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    owner.put_object(Bucket=bucket, Key=key, Body=b"current", Tagging="version=current")
    tags = {"TagSet": [{"Key": "version", "Value": "changed-null"}]}
    result = canonical_result(lambda: owner.put_object_tagging(
        Bucket=bucket, Key=key, VersionId="null", Tagging=tags))
    assert 200 == result["status"]
    assert tags["TagSet"] == owner.get_object_tagging(Bucket=bucket, Key=key, VersionId="null")["TagSet"]
    assert [{"Key": "version", "Value": "current"}] == owner.get_object_tagging(Bucket=bucket, Key=key)["TagSet"]
    owner.delete_object_tagging(Bucket=bucket, Key=key, VersionId="null")
    assert [] == owner.get_object_tagging(Bucket=bucket, Key=key, VersionId="null")["TagSet"]
    return result


def exercise_unversioned(owner, bucket):
    key = f"unversioned-{time.time_ns()}"
    owner.put_object(Bucket=bucket, Key=key, Body=b"unversioned")
    tags = {"TagSet": [{"Key": "plain", "Value": "changed"}]}
    put = canonical_result(lambda: owner.put_object_tagging(Bucket=bucket, Key=key, Tagging=tags))
    assert tags["TagSet"] == owner.get_object_tagging(Bucket=bucket, Key=key)["TagSet"]
    deleted = canonical_result(lambda: owner.delete_object_tagging(Bucket=bucket, Key=key))
    assert [] == owner.get_object_tagging(Bucket=bucket, Key=key)["TagSet"]
    assert b"unversioned" == owner.get_object(Bucket=bucket, Key=key)["Body"].read()
    return {"put": put, "delete": deleted}


def exercise_journal(owner, source, target):
    key = f"tag-journal-{time.time_ns()}"
    version = owner.put_object(Bucket=source, Key=key, Body=b"journal")["VersionId"]
    put_target_policy(owner, target, source, "tags/*")
    # The Ceph Journal extension is outside boto3's S3 XML model:
    body = (f'<BucketLoggingStatus xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            f'<LoggingEnabled><TargetBucket>{target}</TargetBucket>'
            f'<TargetPrefix>tags/</TargetPrefix><LoggingType>Journal</LoggingType>'
            f'<RecordsBatchSize>1</RecordsBatchSize></LoggingEnabled></BucketLoggingStatus>').encode()
    request = AWSRequest(method="PUT", url=f"{ENDPOINT}/{source}?logging",
                         data=body, headers={"Content-Type": "application/xml"})
    S3SigV4Auth(Credentials(ACCESS_KEY, SECRET_KEY), "s3", "us-east-1").add_auth(request)
    with urllib.request.urlopen(urllib.request.Request(
            request.url, data=body, headers=dict(request.headers.items()), method="PUT"), timeout=10) as response:
        assert 200 == response.status
    try:
        owner.put_object_tagging(Bucket=source, Key=key, VersionId=version,
                                Tagging={"TagSet": [{"Key": "logged", "Value": "yes"}]})
        owner.delete_object_tagging(Bucket=source, Key=key, VersionId=version)
        subprocess.run(["./bin/radosgw-admin", "-c", "ceph.conf", "bucket", "logging",
                        "flush", "--bucket", source], check=True, stdout=subprocess.DEVNULL)
        records = [line for item in owner.list_objects_v2(Bucket=target).get("Contents", [])
                   for line in owner.get_object(Bucket=target, Key=item["Key"])["Body"].read().decode().splitlines()]
        selected = [line for line in records if key in line]
        for operation in ("REST.PUT.OBJECT_TAGGING", "REST.DELETE.OBJECT_TAGGING"):
            assert any(operation in line and version in line and source in line for line in selected), selected
        return {"selected_version_put_and_delete": True}
    finally:
        owner.put_bucket_logging(Bucket=source, BucketLoggingStatus={})


def main():
    owner = client()
    other = client(OTHER_ACCESS_KEY, OTHER_SECRET_KEY)
    suffix = f"{os.getpid()}-{time.time_ns()}"
    bucket = f"salad-object-tags-{suffix}"
    plain_bucket = f"salad-object-tags-plain-{suffix}"
    log_bucket = f"salad-object-tags-logs-{suffix}"
    tagged = "tagged"
    untagged = "untagged"
    deleted = "delete-marker"
    other_uid = f"salad-object-tags-user-{suffix}"
    user_created = False
    bucket_created = False
    extra_buckets = []

    try:
        create_user(other_uid)
        user_created = True
        owner.create_bucket(Bucket=bucket)
        bucket_created = True
        for extra in (plain_bucket, log_bucket):
            owner.create_bucket(Bucket=extra)
            extra_buckets.append(extra)
        owner.put_bucket_versioning(
            Bucket=bucket,
            VersioningConfiguration={"Status": "Enabled"}
        )
        tagged_result = owner.put_object(
            Bucket=bucket,
            Key=tagged,
            Body=b"old tagged object",
            Tagging="alpha=old"
        )
        tagged_version = tagged_result["VersionId"]
        owner.put_object(
            Bucket=bucket,
            Key=tagged,
            Body=b"current tagged object",
            Tagging="alpha=one&beta=two"
        )
        owner.put_object(Bucket=bucket, Key=untagged, Body=b"untagged object")
        owner.put_object(Bucket=bucket, Key=deleted, Body=b"deleted object")
        owner.delete_object(Bucket=bucket, Key=deleted)

        reads = exercise_path(
            owner, other, bucket, tagged, untagged, deleted, tagged_version
        )
        assert [
            {"Key": "alpha", "Value": "one"},
            {"Key": "beta", "Value": "two"}
        ] == reads["tagged"]["tags"]
        assert [] == reads["untagged"]["tags"]
        assert [
            {"Key": "alpha", "Value": "old"}
        ] == reads["explicit_version"]["tags"]
        assert 404 == reads["missing_version"]["status"]
        assert 404 == reads["missing"]["status"]
        assert "false" == reads["missing"]["delete_marker"]
        assert 404 == reads["delete_marker"]["status"]
        assert "true" == reads["delete_marker"]["delete_marker"]
        assert 403 == reads["unauthorized"]["status"]

        mutations = {
            "versions": exercise_mutations(owner, other, bucket),
            "policy": exercise_tag_policy(owner, other, bucket),
            "null_version": exercise_null_version(owner, bucket),
            "unversioned": exercise_unversioned(owner, plain_bucket),
            "journal": exercise_journal(owner, bucket, log_bucket)
        }

        print(json.dumps({
            "salad_reads": reads,
            "mutations": mutations
        }, indent=2, sort_keys=True))
    finally:
        if bucket_created:
            remove_all_versions(owner, bucket)
            owner.delete_bucket(Bucket=bucket)

        for extra in extra_buckets:
            remove_nonempty_bucket(owner, extra)

        if user_created:
            remove_user(other_uid)


if __name__ == "__main__":
    main()
