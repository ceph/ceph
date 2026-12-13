#!/usr/bin/env python3

"""Compare supported GetObjectAttributes behavior on SAL and SALAD."""

import json
import os
import subprocess
import time
import urllib.parse

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

from catalog_authority_test_support import transition_catalog_authority


ENDPOINT = os.environ.get("RGW_SALAD_ENDPOINT", "http://127.0.0.1:8000")
ENDPOINT_PORT = urllib.parse.urlparse(ENDPOINT).port
ADMIN_SOCKET = os.environ.get(
    "RGW_SALAD_ADMIN_SOCKET", f"out/radosgw.{ENDPOINT_PORT}.asok"
)
ACCESS_KEY = "0555b35654ad1656d804"
SECRET_KEY = "h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q=="
OTHER_ACCESS_KEY = "salad-object-attributes-access"
OTHER_SECRET_KEY = "salad-object-attributes-secret"
PROFILE = "rgw_salad_profile"
OBJECT_ROUTE = "rgw_salad_route_object_metadata"
TEST_FDB_AUTHORITY = os.environ.get(
    "RGW_SALAD_TEST_FDB_AUTHORITY", "false"
).lower() in {"1", "true", "yes"}
TRANSITION_TIMEOUT = float(
    os.environ.get("RGW_SALAD_TRANSITION_TIMEOUT_SECONDS", "30")
)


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


def select_path(object_route=False, profile="none"):
    set_option(PROFILE, profile)
    set_option(OBJECT_ROUTE, "true" if object_route else "false")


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
            "version_id": response.get("VersionId"),
            "etag": response.get("ETag"),
            "checksum": response.get("Checksum"),
            "object_parts": response.get("ObjectParts"),
            "object_size": response.get("ObjectSize"),
            "storage_class": response.get("StorageClass")
        }
    except ClientError as error:
        return {
            "status": error.response["ResponseMetadata"]["HTTPStatusCode"],
            "code": error.response["Error"]["Code"]
        }


def exercise_path(owner, other, bucket, object_name, old_version,
                  multipart_name, single_multipart_name,
                  object_route=False, profile="none"):
    select_path(object_route, profile)

    def attributes(key, requested, version_id=None, target=owner, **extra):
        arguments = {
            "Bucket": bucket,
            "Key": key,
            "ObjectAttributes": requested,
            **extra
        }

        if version_id:
            arguments["VersionId"] = version_id

        return canonical_result(
            lambda: target.get_object_attributes(**arguments)
        )

    return {
        "current": attributes(
            object_name, ["ETag", "ObjectSize", "StorageClass"]
        ),
        "exact": attributes(
            object_name,
            ["ETag", "ObjectSize", "StorageClass"],
            version_id=old_version
        ),
        "checksum": attributes(object_name, ["Checksum"]),
        "object_parts": attributes(
            multipart_name,
            ["ObjectParts", "ObjectSize"],
            MaxParts=1,
            PartNumberMarker=0
        ),
        "object_parts_next": attributes(
            multipart_name,
            ["ObjectParts", "ObjectSize"],
            MaxParts=1,
            PartNumberMarker=1
        ),
        "object_parts_past_end": attributes(
            multipart_name,
            ["ObjectParts", "ObjectSize"],
            MaxParts=1,
            PartNumberMarker=2
        ),
        "object_parts_empty_page": attributes(
            multipart_name,
            ["ObjectParts", "ObjectSize"],
            MaxParts=0,
            PartNumberMarker=0
        ),
        "object_parts_single": attributes(
            single_multipart_name,
            ["ObjectParts", "ObjectSize"]
        ),
        "missing_version": attributes(
            object_name,
            ["ETag", "ObjectSize"],
            version_id="missing-version"
        ),
        "missing": attributes("missing", ["ETag", "ObjectSize"]),
        "unauthorized": attributes(
            object_name,
            ["ETag", "ObjectSize"],
            target=other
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


def main():
    owner = client()
    other = client(OTHER_ACCESS_KEY, OTHER_SECRET_KEY)
    suffix = f"{os.getpid()}-{time.time_ns()}"
    bucket = f"salad-object-attributes-{suffix}"
    object_name = "versioned-object"
    multipart_name = "multipart-object"
    single_multipart_name = "single-part-object"
    other_uid = f"salad-object-attributes-user-{suffix}"
    user_created = False
    bucket_created = False
    fdb_authoritative = False

    try:
        create_user(other_uid)
        user_created = True
        owner.create_bucket(Bucket=bucket)
        bucket_created = True
        owner.put_bucket_versioning(
            Bucket=bucket,
            VersioningConfiguration={"Status": "Enabled"}
        )
        old = owner.put_object(
            Bucket=bucket, Key=object_name, Body=b"old object"
        )
        old_version = old["VersionId"]
        current_body = b"current object with a checksum"
        current = owner.put_object(
            Bucket=bucket,
            Key=object_name,
            Body=current_body,
            ChecksumAlgorithm="SHA256",
            StorageClass="STANDARD"
        )
        upload = owner.create_multipart_upload(
            Bucket=bucket, Key=multipart_name
        )
        first_part = owner.upload_part(
            Bucket=bucket,
            Key=multipart_name,
            UploadId=upload["UploadId"],
            PartNumber=1,
            Body=b"a" * (5 * 1024 * 1024)
        )
        second_part = owner.upload_part(
            Bucket=bucket,
            Key=multipart_name,
            UploadId=upload["UploadId"],
            PartNumber=2,
            Body=b"last part"
        )
        owner.complete_multipart_upload(
            Bucket=bucket,
            Key=multipart_name,
            UploadId=upload["UploadId"],
            MultipartUpload={
                "Parts": [
                    {"ETag": first_part["ETag"], "PartNumber": 1},
                    {"ETag": second_part["ETag"], "PartNumber": 2}
                ]
            }
        )
        single_upload = owner.create_multipart_upload(
            Bucket=bucket, Key=single_multipart_name
        )
        single_part = owner.upload_part(
            Bucket=bucket,
            Key=single_multipart_name,
            UploadId=single_upload["UploadId"],
            PartNumber=1,
            Body=b"single part"
        )
        owner.complete_multipart_upload(
            Bucket=bucket,
            Key=single_multipart_name,
            UploadId=single_upload["UploadId"],
            MultipartUpload={
                "Parts": [{
                    "ETag": single_part["ETag"],
                    "PartNumber": 1
                }]
            }
        )

        sal = exercise_path(
            owner, other, bucket, object_name, old_version,
            multipart_name, single_multipart_name
        )
        object_route = exercise_path(
            owner, other, bucket, object_name, old_version, multipart_name,
            single_multipart_name,
            object_route=True
        )
        profile = exercise_path(
            owner, other, bucket, object_name, old_version, multipart_name,
            single_multipart_name,
            profile="ordinary-s3"
        )

        assert sal == object_route == profile, {
            "sal": sal,
            "object_route": object_route,
            "profile": profile
        }
        assert current["ETag"].strip('"') == profile["current"]["etag"]
        assert len(current_body) == profile["current"]["object_size"]
        assert "STANDARD" == profile["current"]["storage_class"]
        assert old["ETag"].strip('"') == profile["exact"]["etag"]
        assert len(b"old object") == profile["exact"]["object_size"]
        assert profile["checksum"]["checksum"]
        first_page = profile["object_parts"]["object_parts"]
        next_page = profile["object_parts_next"]["object_parts"]
        past_end = profile["object_parts_past_end"]["object_parts"]
        empty_page = profile["object_parts_empty_page"]["object_parts"]
        single_page = profile["object_parts_single"]["object_parts"]
        assert 2 == first_page["TotalPartsCount"]
        assert first_page["IsTruncated"]
        assert 1 == first_page["NextPartNumberMarker"]
        assert 1 == first_page["Parts"][0]["PartNumber"]
        assert 5 * 1024 * 1024 == first_page["Parts"][0]["Size"]
        assert any(
            name.startswith("Checksum") for name in first_page["Parts"][0]
        )
        assert 2 == next_page["TotalPartsCount"]
        assert not next_page["IsTruncated"]
        assert 2 == next_page["Parts"][0]["PartNumber"]
        assert len(b"last part") == next_page["Parts"][0]["Size"]
        assert 2 == past_end["TotalPartsCount"]
        assert not past_end["IsTruncated"]
        assert not past_end.get("Parts")
        assert 2 == empty_page["TotalPartsCount"]
        assert empty_page["IsTruncated"]
        assert 0 == empty_page["NextPartNumberMarker"]
        assert not empty_page.get("Parts")
        assert 1 == single_page["TotalPartsCount"]
        assert not single_page["IsTruncated"]
        assert 1 == single_page["Parts"][0]["PartNumber"]
        assert 404 == profile["missing_version"]["status"]
        assert 404 == profile["missing"]["status"]
        assert 403 == profile["unauthorized"]["status"]

        results = {
            "sal": sal,
            "object_route": object_route,
            "profile": profile
        }

        if TEST_FDB_AUTHORITY:
            results["foundationdb_transition"] = transition_catalog_authority(
                bucket, "foundationdb", timeout=TRANSITION_TIMEOUT
            )
            fdb_authoritative = True
            foundationdb = exercise_path(
                owner, other, bucket, object_name, old_version,
                multipart_name, single_multipart_name,
                object_route=True
            )
            assert sal == foundationdb, {
                "sal": sal,
                "foundationdb": foundationdb
            }
            results["foundationdb"] = foundationdb

        print(json.dumps(results, indent=2, sort_keys=True))
    finally:
        select_path()

        # The optional FDB-authority case runs in a disposable vstart cluster.
        # Leave its enrolled bucket for cluster teardown rather than weakening
        # the test by changing authority merely for cleanup:
        if bucket_created and not fdb_authoritative:
            remove_all_versions(owner, bucket)
            owner.delete_bucket(Bucket=bucket)

        if user_created:
            remove_user(other_uid)


if __name__ == "__main__":
    main()
