#!/usr/bin/env python3

"""Exercise native RADOS multipart operations against the SAL fallback."""

import base64
import hashlib
import http.client
import datetime
import json
import os
from pathlib import Path
import subprocess
import struct
import tempfile
import time
import urllib.parse
import zlib

import boto3
from botocore.client import Config
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from botocore.exceptions import ClientError
from rgw_salad_notification_test_support import canonical_notification, notification_sink


ENDPOINT = os.environ.get("RGW_SALAD_ENDPOINT", "http://127.0.0.1:8000")
ENDPOINT_PORT = urllib.parse.urlparse(ENDPOINT).port
ADMIN_SOCKET = os.environ.get(
    "RGW_SALAD_ADMIN_SOCKET", f"out/radosgw.{ENDPOINT_PORT}.asok"
)
ACCESS_KEY = "0555b35654ad1656d804"
SECRET_KEY = "h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q=="
READER = f"salad-parts-reader-{os.getpid()}"
READER_ACCESS_KEY = f"salad-parts-{os.getpid()}"
READER_SECRET_KEY = "salad-multipart-reader-secret"
BUCKET = f"salad-multipart-{os.getpid()}"
ROUTE = "rgw_salad_route_multipart"
MINIMUM_PART = 5 * 1024 * 1024
RETENTION_DATE = datetime.datetime.now(datetime.timezone.utc).replace(
    microsecond=0
) + datetime.timedelta(days=1)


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


def get_option(name):
    return json.loads(subprocess.check_output(
        ["./bin/ceph", "--admin-daemon", ADMIN_SOCKET,
         "config", "get", name], text=True,
    ))[name]


def set_route(enabled):
    set_option(ROUTE, "true" if enabled else "false")


def error_code(operation):
    try:
        operation()
    except ClientError as error:
        return error.response["Error"]["Code"]

    return "success"


def uploaded_part(s3, key, upload_id, number, body, **arguments):
    response = s3.upload_part(
        Bucket=BUCKET,
        Key=key,
        UploadId=upload_id,
        PartNumber=number,
        Body=body,
        **arguments,
    )
    part = {"PartNumber": number, "ETag": response["ETag"]}

    for name in (
        "ChecksumCRC32",
        "ChecksumCRC32C",
        "ChecksumCRC64NVME",
        "ChecksumSHA1",
        "ChecksumSHA256",
    ):
        if name in response:
            part[name] = response[name]

    return part


def complete_case(s3, prefix):
    key = f"{prefix}-complete"
    first_body = hashlib.sha256(b"first").digest() * (MINIMUM_PART // 32)
    old_last = b"old last part"
    last_body = b"replacement last part"
    initiated = s3.create_multipart_upload(Bucket=BUCKET, Key=key)
    upload_id = initiated["UploadId"]

    old_second = uploaded_part(s3, key, upload_id, 2, old_last)
    first = uploaded_part(s3, key, upload_id, 1, first_body)
    listing = s3.list_parts(
        Bucket=BUCKET, Key=key, UploadId=upload_id, MaxParts=1
    )
    assert [1] == [part["PartNumber"] for part in listing["Parts"]]
    assert listing["IsTruncated"]
    assert 1 == listing["NextPartNumberMarker"]

    continuation = s3.list_parts(
        Bucket=BUCKET,
        Key=key,
        UploadId=upload_id,
        PartNumberMarker=listing["NextPartNumberMarker"],
    )
    assert [2] == [part["PartNumber"] for part in continuation["Parts"]]
    assert old_second["ETag"] == continuation["Parts"][0]["ETag"]

    second = uploaded_part(s3, key, upload_id, 2, last_body)
    requested = {"Parts": [first, second]}
    completed = s3.complete_multipart_upload(
        Bucket=BUCKET, Key=key, UploadId=upload_id,
        MultipartUpload=requested,
    )
    replayed = s3.complete_multipart_upload(
        Bucket=BUCKET, Key=key, UploadId=upload_id,
        MultipartUpload=requested,
    )
    body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()

    assert first_body + last_body == body
    assert completed["ETag"] == replayed["ETag"]
    assert completed["VersionId"] == replayed["VersionId"]
    assert key == completed["Key"] == replayed["Key"]
    assert completed["Location"].endswith(f"/{BUCKET}/{key}")
    versions = s3.list_object_versions(Bucket=BUCKET, Prefix=key).get("Versions", [])
    assert 1 == len([version for version in versions if version["Key"] == key])
    malformed_replay = error_code(lambda: s3.complete_multipart_upload(
        Bucket=BUCKET, Key=key, UploadId=upload_id,
        MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": '"invalid-hex"'}]},
    ))
    assert "NoSuchUpload" == malformed_replay

    return {
        "etag": completed["ETag"],
        "length": len(body),
        "paginated": True,
        "replayed": True,
        "replay_version_preserved": True,
        "malformed_replay": malformed_replay,
    }


def invalid_etag_case(s3, prefix):
    key = f"{prefix}-invalid-etag"
    initiated = s3.create_multipart_upload(Bucket=BUCKET, Key=key)
    upload_id = initiated["UploadId"]
    part = uploaded_part(s3, key, upload_id, 1, b"one part")
    wrong = {"Parts": [{"PartNumber": 1, "ETag": '"bad"'}]}
    rejected = error_code(lambda: s3.complete_multipart_upload(
        Bucket=BUCKET, Key=key, UploadId=upload_id,
        MultipartUpload=wrong,
    ))
    assert "InvalidPart" == rejected

    s3.complete_multipart_upload(
        Bucket=BUCKET, Key=key, UploadId=upload_id,
        MultipartUpload={"Parts": [part]},
    )

    return rejected


def too_small_case(s3, prefix):
    key = f"{prefix}-too-small"
    initiated = s3.create_multipart_upload(Bucket=BUCKET, Key=key)
    upload_id = initiated["UploadId"]
    first = uploaded_part(s3, key, upload_id, 1, b"small")
    second = uploaded_part(s3, key, upload_id, 2, b"last")
    rejected = error_code(lambda: s3.complete_multipart_upload(
        Bucket=BUCKET, Key=key, UploadId=upload_id,
        MultipartUpload={"Parts": [first, second]},
    ))
    assert "EntityTooSmall" == rejected
    s3.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload_id)

    return rejected


def abort_case(s3, prefix):
    key = f"{prefix}-abort"
    destination = s3.put_object(Bucket=BUCKET, Key=key, Body=b"published")
    initiated = s3.create_multipart_upload(Bucket=BUCKET, Key=key)
    upload_id = initiated["UploadId"]
    uploaded_part(s3, key, upload_id, 1, b"replaced")
    uploaded_part(s3, key, upload_id, 1, b"abandoned")
    uploaded_part(s3, key, upload_id, 2, b"tail")
    other = s3.create_multipart_upload(Bucket=BUCKET, Key=key)["UploadId"]
    retained = uploaded_part(s3, key, other, 1, b"other upload")
    aborted = s3.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload_id)
    assert 204 == aborted["ResponseMetadata"]["HTTPStatusCode"]
    missing = error_code(lambda: s3.list_parts(
        Bucket=BUCKET, Key=key, UploadId=upload_id
    ))
    # RGW has historically reported either spelling for a vanished upload.
    # The differential comparison below requires SALAD to preserve its host's
    # behavior while still checking the protocol-level absence here.
    assert missing in {"NoSuchKey", "NoSuchUpload"}
    repeated = error_code(lambda: s3.abort_multipart_upload(
        Bucket=BUCKET, Key=key, UploadId=upload_id
    ))
    assert repeated in {"NoSuchKey", "NoSuchUpload"}
    head = s3.head_object(Bucket=BUCKET, Key=key)
    assert destination["VersionId"] == head["VersionId"]
    assert b"published" == s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    observed = s3.list_parts(Bucket=BUCKET, Key=key, UploadId=other)
    assert retained["ETag"] == observed["Parts"][0]["ETag"]
    assert not any(item["UploadId"] == upload_id for item in
                   s3.list_multipart_uploads(Bucket=BUCKET).get("Uploads", []))
    s3.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=other)

    empty_key = f"{prefix}-abort-empty"
    empty = s3.create_multipart_upload(Bucket=BUCKET, Key=empty_key)["UploadId"]
    s3.abort_multipart_upload(Bucket=BUCKET, Key=empty_key, UploadId=empty)
    assert "404" == error_code(lambda: s3.head_object(Bucket=BUCKET, Key=empty_key))
    return {"missing": missing, "repeated": repeated, "destination_preserved": True,
            "other_upload_preserved": True, "empty": True}


def abort_permission_case(s3, reader, prefix):
    key = f"{prefix}-abort-permission"
    s3.put_object(Bucket=BUCKET, Key=key, Body=b"destination", Tagging="access=allowed")
    policy = {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": f"arn:aws:iam:::user/{READER}"},
            "Action": "s3:AbortMultipartUpload",
            "Resource": f"arn:aws:s3:::{BUCKET}/{key}",
        }],
    }
    result = {}
    try:
        upload_id = s3.create_multipart_upload(Bucket=BUCKET, Key=key)["UploadId"]
        denied = error_code(lambda: reader.abort_multipart_upload(
            Bucket=BUCKET, Key=key, UploadId=upload_id
        ))
        assert "AccessDenied" == denied
        assert not s3.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id).get("Parts")
        result["denied"] = denied
        s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
        reader.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload_id)
        result["arn_grant"] = True

        for condition in ("s3:ExistingObjectTag/access", "s3:ResourceTag/access"):
            policy["Statement"][0]["Condition"] = {"StringEquals": {condition: "allowed"}}
            s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
            s3.put_object_tagging(Bucket=BUCKET, Key=key,
                                 Tagging={"TagSet": [{"Key": "access", "Value": "allowed"}]})
            allowed = s3.create_multipart_upload(Bucket=BUCKET, Key=key,
                                                 Tagging="access=blocked")["UploadId"]
            reader.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=allowed)
            s3.put_object_tagging(Bucket=BUCKET, Key=key,
                                 Tagging={"TagSet": [{"Key": "access", "Value": "blocked"}]})
            blocked = s3.create_multipart_upload(Bucket=BUCKET, Key=key,
                                                 Tagging="access=allowed")["UploadId"]
            rejected = error_code(lambda: reader.abort_multipart_upload(
                Bucket=BUCKET, Key=key, UploadId=blocked
            ))
            assert "AccessDenied" == rejected
            s3.list_parts(Bucket=BUCKET, Key=key, UploadId=blocked)
            s3.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=blocked)
            result[condition] = rejected
    finally:
        s3.delete_bucket_policy(Bucket=BUCKET)
    return result


def versioned_case(s3, prefix):
    key = f"{prefix}-versioned"
    initiated = s3.create_multipart_upload(Bucket=BUCKET, Key=key)
    upload_id = initiated["UploadId"]
    part = uploaded_part(s3, key, upload_id, 1, b"versioned")
    completed = s3.complete_multipart_upload(
        Bucket=BUCKET, Key=key, UploadId=upload_id,
        MultipartUpload={"Parts": [part]},
    )
    loaded = s3.get_object(Bucket=BUCKET, Key=key)

    assert completed.get("VersionId")
    assert completed["VersionId"] == loaded["VersionId"]

    return bool(completed.get("VersionId"))


def checksum_case(s3, prefix):
    key = f"{prefix}-checksum"
    initiated = s3.create_multipart_upload(
        Bucket=BUCKET, Key=key, ChecksumAlgorithm="SHA256"
    )
    upload_id = initiated["UploadId"]
    part = uploaded_part(
        s3, key, upload_id, 1, b"checksummed", ChecksumAlgorithm="SHA256"
    )
    completed = s3.complete_multipart_upload(
        Bucket=BUCKET,
        Key=key,
        UploadId=upload_id,
        MultipartUpload={"Parts": [part]},
    )
    loaded = s3.get_object(Bucket=BUCKET, Key=key, ChecksumMode="ENABLED")

    assert completed["ChecksumSHA256"] == loaded["ChecksumSHA256"]
    replayed = s3.complete_multipart_upload(
        Bucket=BUCKET, Key=key, UploadId=upload_id,
        MultipartUpload={"Parts": [part]},
    )
    assert completed["ChecksumSHA256"] == replayed["ChecksumSHA256"]
    assert completed["VersionId"] == replayed["VersionId"]

    return completed["ChecksumSHA256"]


def completion_request_case(s3, prefix):
    key = f"{prefix}-completion-request"
    current = s3.put_object(Bucket=BUCKET, Key=key, Body=b"current")
    upload_id = s3.create_multipart_upload(Bucket=BUCKET, Key=key)["UploadId"]
    part = uploaded_part(s3, key, upload_id, 1, b"completed replacement")
    arguments = dict(Bucket=BUCKET, Key=key, UploadId=upload_id,
                     MultipartUpload={"Parts": [part]})
    wrong_match = error_code(lambda: s3.complete_multipart_upload(
        **arguments, IfMatch='"wrong"',
    ))
    already_exists = error_code(lambda: s3.complete_multipart_upload(
        **arguments, IfNoneMatch="*",
    ))
    assert "PreconditionFailed" == wrong_match == already_exists
    assert current["VersionId"] == s3.head_object(Bucket=BUCKET, Key=key)["VersionId"]
    assert [1] == [entry["PartNumber"] for entry in
                   s3.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id)["Parts"]]
    completed = s3.complete_multipart_upload(**arguments, IfMatch=current["ETag"])
    loaded = s3.get_object(Bucket=BUCKET, Key=key)
    assert b"completed replacement" == loaded["Body"].read()
    assert completed["VersionId"] == loaded["VersionId"]
    versions = s3.list_object_versions(Bucket=BUCKET, Prefix=key).get("Versions", [])
    assert 2 == len([version for version in versions if version["Key"] == key])
    missing = error_code(lambda: s3.complete_multipart_upload(
        Bucket=BUCKET, Key=f"{key}-missing", UploadId=upload_id,
        MultipartUpload={"Parts": [part]},
    ))
    assert "NoSuchUpload" == missing
    return {"wrong_match": wrong_match, "already_exists": already_exists,
            "replacement": True, "one_new_version": True, "missing": missing}


def completion_permission_case(s3, reader, prefix):
    key = f"{prefix}-completion-permission"
    upload_id = s3.create_multipart_upload(Bucket=BUCKET, Key=key)["UploadId"]
    part = uploaded_part(s3, key, upload_id, 1, b"authorized completion")
    arguments = dict(Bucket=BUCKET, Key=key, UploadId=upload_id,
                     MultipartUpload={"Parts": [part]})
    denied = error_code(lambda: reader.complete_multipart_upload(**arguments))
    assert "AccessDenied" == denied
    assert s3.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id)["Parts"]
    policy = {"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Principal": {"AWS": f"arn:aws:iam:::user/{READER}"},
        "Action": "s3:PutObject", "Resource": f"arn:aws:s3:::{BUCKET}/{key}",
    }]}
    try:
        s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
        reader.complete_multipart_upload(**arguments)
        for condition in ("s3:ExistingObjectTag/stage", "s3:ResourceTag/stage"):
            s3.put_object(Bucket=BUCKET, Key=key, Body=b"tag policy target",
                          Tagging="stage=denied")
            upload_id = s3.create_multipart_upload(Bucket=BUCKET, Key=key)["UploadId"]
            part = uploaded_part(s3, key, upload_id, 1, b"tag-authorized completion")
            arguments.update(UploadId=upload_id, MultipartUpload={"Parts": [part]})
            policy["Statement"][0]["Condition"] = {"StringEquals": {condition: "allowed"}}
            s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
            assert "AccessDenied" == error_code(
                lambda: reader.complete_multipart_upload(**arguments))
            s3.put_object_tagging(Bucket=BUCKET, Key=key,
                                  Tagging={"TagSet": [{"Key": "stage", "Value": "allowed"}]})
            completed = reader.complete_multipart_upload(**arguments)
            assert completed["VersionId"] == s3.head_object(Bucket=BUCKET, Key=key)["VersionId"]
    finally:
        s3.delete_bucket_policy(Bucket=BUCKET)
    return {"denied": denied, "arn_grant": True, "destination_tag_policies": True}


def completion_notification_case(s3, prefix):
    key = f"{prefix}-completion-notification"
    sns = boto3.client(
        "sns", endpoint_url=ENDPOINT, aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        region_name=os.environ.get("RGW_SALAD_ZONEGROUP", "default"),
        config=Config(retries={"max_attempts": 1, "mode": "standard"}),
    )
    with notification_sink() as (events, endpoint):
        topic = sns.create_topic(Name=f"salad-completion-{prefix}-{os.getpid()}",
                                 Attributes={"push-endpoint": endpoint})["TopicArn"]
        try:
            s3.put_bucket_notification_configuration(Bucket=BUCKET,
                NotificationConfiguration={"TopicConfigurations": [{
                    "Id": "salad-completion-notification", "TopicArn": topic,
                    "Events": ["s3:ObjectCreated:CompleteMultipartUpload"],
                }]})
            upload_id = s3.create_multipart_upload(
                Bucket=BUCKET, Key=key, Metadata={"purpose": "completion-parity"},
                Tagging="stage=completed",
            )["UploadId"]
            body = b"notification completion"
            part = uploaded_part(s3, key, upload_id, 1, body)
            rejected = error_code(lambda: s3.complete_multipart_upload(
                Bucket=BUCKET, Key=key, UploadId=upload_id,
                MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": '"wrong"'}]},
            ))
            assert "InvalidPart" == rejected
            assert events.empty()
            arguments = dict(Bucket=BUCKET, Key=key, UploadId=upload_id,
                             MultipartUpload={"Parts": [part]})
            completed = s3.complete_multipart_upload(**arguments)
            event = canonical_notification(events.get(timeout=10))
            assert "ObjectCreated:CompleteMultipartUpload" == event["event_name"]
            assert key == event["object"]["key"]
            assert completed["VersionId"] == event["object"]["versionId"]
            assert len(body) == event["object"]["size"]
            assert [{"key": "x-amz-meta-purpose", "val": "completion-parity"}] == event["object"]["metadata"]
            assert [{"key": "stage", "val": "completed"}] == event["object"]["tags"]
            s3.complete_multipart_upload(**arguments)
            assert events.empty()
            event["object"]["key"] = "destination"
            event["object"]["versionId"] = True
            return event
        finally:
            try:
                s3.put_bucket_notification_configuration(Bucket=BUCKET,
                                                        NotificationConfiguration={})
            finally:
                sns.delete_topic(TopicArn=topic)


def part_request_case(s3, prefix):
    key = f"{prefix}-part-request"
    current = s3.put_object(Bucket=BUCKET, Key=key, Body=b"current version")
    upload_id = s3.create_multipart_upload(
        Bucket=BUCKET, Key=key, ChecksumAlgorithm="SHA256"
    )["UploadId"]
    body = b"replacement part" * 8192
    digest = base64.b64encode(hashlib.sha256(body).digest()).decode()
    rejected = error_code(lambda: s3.upload_part(
        Bucket=BUCKET, Key=key, UploadId=upload_id, PartNumber=1,
        Body=body, ChecksumSHA256=base64.b64encode(bytes(32)).decode(),
    ))
    assert "BadDigest" == rejected
    assert not s3.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id).get("Parts")
    uploaded_part(s3, key, upload_id, 1, b"old part", ChecksumAlgorithm="SHA256")
    part = uploaded_part(s3, key, upload_id, 1, body, ChecksumSHA256=digest)
    assert digest == part["ChecksumSHA256"]
    visible = s3.get_object(Bucket=BUCKET, Key=key)
    assert current["VersionId"] == visible["VersionId"]
    assert b"current version" == visible["Body"].read()
    versions = s3.list_object_versions(Bucket=BUCKET, Prefix=key).get("Versions", [])
    assert 1 == len([version for version in versions if version["Key"] == key])
    listed = s3.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id)["Parts"]
    assert 1 == len(listed)
    assert part["ETag"] == listed[0]["ETag"]
    invalid_number = error_code(lambda: s3.upload_part(
        Bucket=BUCKET, Key=key, UploadId=upload_id, PartNumber=10001, Body=b"bad"
    ))
    assert "InvalidArgument" == invalid_number
    s3.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload_id)
    missing = error_code(lambda: s3.upload_part(
        Bucket=BUCKET, Key=key, UploadId=upload_id, PartNumber=1, Body=b"late"
    ))
    assert "NoSuchUpload" == missing
    assert current["VersionId"] == s3.head_object(Bucket=BUCKET, Key=key)["VersionId"]
    return {"checksum_rejected": rejected, "invalid_number": invalid_number,
            "late_part": missing, "replacement": True, "current_version_preserved": True}


def part_permission_case(s3, reader, prefix):
    key = f"{prefix}-part-permission"
    upload_id = s3.create_multipart_upload(Bucket=BUCKET, Key=key)["UploadId"]
    policy = {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": f"arn:aws:iam:::user/{READER}"},
            "Action": "s3:PutObject",
            "Resource": f"arn:aws:s3:::{BUCKET}/{key}",
        }],
    }
    try:
        denied = error_code(lambda: uploaded_part(reader, key, upload_id, 1, b"denied"))
        assert "AccessDenied" == denied
        assert not s3.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id).get("Parts")
        s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
        uploaded_part(reader, key, upload_id, 1, b"arn grant")
        s3.put_bucket_tagging(Bucket=BUCKET,
                             Tagging={"TagSet": [{"Key": "access", "Value": "allowed"}]})
        policy["Statement"][0]["Condition"] = {
            "StringEquals": {"s3:ResourceTag/access": "allowed"}
        }
        s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
        uploaded_part(reader, key, upload_id, 2, b"bucket tag grant")
        s3.put_bucket_tagging(Bucket=BUCKET,
                             Tagging={"TagSet": [{"Key": "access", "Value": "blocked"}]})
        blocked = error_code(lambda: uploaded_part(reader, key, upload_id, 3, b"blocked"))
        assert "AccessDenied" == blocked
        assert [1, 2] == [part["PartNumber"] for part in s3.list_parts(
            Bucket=BUCKET, Key=key, UploadId=upload_id
        )["Parts"]]
        return {"denied": denied, "arn_grant": True, "bucket_tag": blocked}
    finally:
        s3.delete_bucket_policy(Bucket=BUCKET)
        s3.delete_bucket_tagging(Bucket=BUCKET)
        s3.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload_id)


def part_streaming_case(s3, prefix):
    key = f"{prefix}-chunked-part"
    upload_id = s3.create_multipart_upload(Bucket=BUCKET, Key=key)["UploadId"]
    body = b"signed chunked multipart" * 8192
    endpoint = urllib.parse.urlparse(ENDPOINT)
    path = f"/{BUCKET}/{key}?" + urllib.parse.urlencode(
        {"partNumber": 1, "uploadId": upload_id}
    )
    request = AWSRequest(method="PUT", url=ENDPOINT + path, data=body, headers={
        "Transfer-Encoding": "chunked",
        "x-amz-content-sha256": hashlib.sha256(body).hexdigest(),
    })
    SigV4Auth(Credentials(ACCESS_KEY, SECRET_KEY), "s3", "us-east-1").add_auth(request)
    connection_type = (http.client.HTTPSConnection if endpoint.scheme == "https"
                       else http.client.HTTPConnection)
    connection = connection_type(endpoint.hostname, endpoint.port, timeout=10)
    try:
        chunks = (body[offset:offset + 4096] for offset in range(0, len(body), 4096))
        connection.request("PUT", path, body=chunks,
                           headers=dict(request.headers), encode_chunked=True)
        response = connection.getresponse()
        response_body = response.read()
        assert 200 == response.status, (response.status, response_body)
        etag = response.getheader("ETag")
        assert etag == f'"{hashlib.md5(body).hexdigest()}"'
        assert response.getheader("x-amz-version-id") is None
    finally:
        connection.close()
    s3.complete_multipart_upload(
        Bucket=BUCKET, Key=key, UploadId=upload_id,
        MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": etag}]},
    )
    assert body == s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return {"bytes": len(body), "etag": etag, "published_version": False}


def listing_case(s3, reader, prefix):
    key = f"{prefix}-listing"
    initiated = s3.create_multipart_upload(
        Bucket=BUCKET, Key=key, ChecksumAlgorithm="SHA256",
        Tagging="access=upload-only",
    )
    upload_id = initiated["UploadId"]

    def list_parts(who=s3, **arguments):
        return who.list_parts(
            Bucket=BUCKET, Key=key, UploadId=upload_id, **arguments
        )

    def page(**arguments):
        response = list_parts(**arguments)
        assert "SHA256" == response.get("ChecksumAlgorithm"), response
        assert "COMPOSITE" == response.get("ChecksumType"), response
        parts = response.get("Parts", [])
        for part in parts:
            assert part["LastModified"].tzinfo is not None
        return {
            "parts": [{name: part[name] for name in
                       ("PartNumber", "ETag", "Size", "ChecksumSHA256")}
                      for part in parts],
            "truncated": response["IsTruncated"],
            "marker": response["PartNumberMarker"],
            "next": response["NextPartNumberMarker"],
            "maximum": response["MaxParts"],
            "storage_class": response["StorageClass"],
            "checksum": response.get("ChecksumAlgorithm"),
            "checksum_type": response.get("ChecksumType"),
            "owner": response["Owner"],
            "initiator": response.get("Initiator"),
        }

    result = {"empty": page()}
    for number in (3, 1):
        uploaded_part(s3, key, upload_id, number, f"part-{number}".encode(),
                      ChecksumAlgorithm="SHA256")
    result["first"] = page(MaxParts=1)
    result["continuation"] = page(PartNumberMarker=1, MaxParts=1)
    result["zero"] = page(MaxParts=0)
    result["beyond_last"] = page(PartNumberMarker=9)
    assert [1] == [part["PartNumber"] for part in result["first"]["parts"]]
    assert [3] == [part["PartNumber"] for part in result["continuation"]["parts"]]
    result["denied"] = error_code(lambda: list_parts(reader))
    result["hidden_missing"] = error_code(lambda: reader.list_parts(
        Bucket=BUCKET, Key=key, UploadId="missing-upload"
    ))
    assert result["denied"] == result["hidden_missing"] == "AccessDenied"

    # ExistingObjectTag conditions inspect the destination, not upload tags.
    s3.put_object(Bucket=BUCKET, Key=key, Body=b"destination",
                  Tagging="access=listable")
    policy = {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": f"arn:aws:iam:::user/{READER}"},
            "Action": "s3:ListMultipartUploadParts",
            "Resource": f"arn:aws:s3:::{BUCKET}/{key}",
            "Condition": {"StringEquals": {"s3:ExistingObjectTag/access": "listable"}},
        }],
    }
    try:
        for condition in ("s3:ExistingObjectTag/access", "s3:ResourceTag/access"):
            policy["Statement"][0]["Condition"] = {"StringEquals": {condition: "listable"}}
            s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
            s3.put_object_tagging(Bucket=BUCKET, Key=key,
                                 Tagging={"TagSet": [{"Key": "access", "Value": "listable"}]})
            result[condition + "_allowed"] = [part["PartNumber"] for part in list_parts(reader)["Parts"]]
            assert [1, 3] == result[condition + "_allowed"]
            s3.put_object_tagging(Bucket=BUCKET, Key=key,
                                 Tagging={"TagSet": [{"Key": "access", "Value": "blocked"}]})
            result[condition + "_denied"] = error_code(lambda: list_parts(reader))
            assert "AccessDenied" == result[condition + "_denied"]
    finally:
        s3.delete_bucket_policy(Bucket=BUCKET)

    s3.delete_object(Bucket=BUCKET, Key=key)
    result["destination_deleted"] = page()
    s3.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload_id)
    try:
        list_parts()
    except ClientError as error:
        result["missing"] = {
            "code": error.response["Error"]["Code"],
            "status": error.response["ResponseMetadata"]["HTTPStatusCode"],
            "delete_marker": error.response["ResponseMetadata"]["HTTPHeaders"].get(
                "x-amz-delete-marker"
            ),
        }
    else:
        raise AssertionError("an aborted upload remained visible")
    assert "true" == result["missing"]["delete_marker"]
    return result


def initiation_case(s3, prefix):
    key = f"{prefix}-initiation"
    initiated = s3.create_multipart_upload(
        Bucket=BUCKET, Key=key, ContentType="text/plain",
        CacheControl="max-age=123", Metadata={"origin": "initiation"},
        Tagging="stage=prepared", ChecksumAlgorithm="SHA256",
        ChecksumType="COMPOSITE", ObjectLockMode="GOVERNANCE",
        ObjectLockRetainUntilDate=RETENTION_DATE, ObjectLockLegalHoldStatus="ON",
    )
    upload_id = initiated["UploadId"]
    assert initiated["Key"] == key and initiated["Bucket"] == BUCKET
    assert "SHA256" == initiated["ChecksumAlgorithm"]
    assert "abort-incomplete" == initiated["AbortRuleId"]
    assert initiated["AbortDate"] > datetime.datetime.now(datetime.timezone.utc)
    assert "404" == error_code(lambda: s3.head_object(Bucket=BUCKET, Key=key))
    assert not s3.list_objects_v2(Bucket=BUCKET, Prefix=key).get("Contents")
    versions = s3.list_object_versions(Bucket=BUCKET, Prefix=key)
    assert not versions.get("Versions") and not versions.get("DeleteMarkers")
    observed = s3.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id)
    assert not observed.get("Parts")
    assert "SHA256" == observed.get("ChecksumAlgorithm")
    assert "COMPOSITE" == observed.get("ChecksumType")

    part = uploaded_part(s3, key, upload_id, 1, b"prepared metadata",
                         ChecksumAlgorithm="SHA256")
    observed = s3.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id)
    assert part["ChecksumSHA256"] == observed["Parts"][0]["ChecksumSHA256"]
    completed = s3.complete_multipart_upload(
        Bucket=BUCKET, Key=key, UploadId=upload_id,
        MultipartUpload={"Parts": [part]},
    )
    version = completed["VersionId"]
    head = s3.head_object(Bucket=BUCKET, Key=key, VersionId=version)
    assert "text/plain" == head["ContentType"]
    assert "max-age=123" == head["CacheControl"]
    assert {"origin": "initiation"} == head["Metadata"]
    assert "GOVERNANCE" == head["ObjectLockMode"]
    assert RETENTION_DATE == head["ObjectLockRetainUntilDate"]
    assert "ON" == head["ObjectLockLegalHoldStatus"]
    tags = s3.get_object_tagging(Bucket=BUCKET, Key=key, VersionId=version)["TagSet"]
    assert [{"Key": "stage", "Value": "prepared"}] == tags
    s3.put_object_legal_hold(Bucket=BUCKET, Key=key, VersionId=version,
                             LegalHold={"Status": "OFF"})
    s3.delete_object(Bucket=BUCKET, Key=key, VersionId=version,
                     BypassGovernanceRetention=True)

    invalid_checksum = error_code(lambda: s3.create_multipart_upload(
        Bucket=BUCKET, Key=f"{key}-invalid", ChecksumAlgorithm="SHA256",
        ChecksumType="FULL_OBJECT",
    ))
    assert "InvalidRequest" == invalid_checksum
    assert not any(upload["Key"] == f"{key}-invalid" for upload in
                   s3.list_multipart_uploads(Bucket=BUCKET).get("Uploads", []))
    return {"metadata": True, "tags": tags, "retention": True,
            "legal_hold": True, "ordinary_invisible": True,
            "checksum": initiated["ChecksumAlgorithm"],
            "invalid_checksum": invalid_checksum,
            "abort_rule": initiated["AbortRuleId"],
            "abort_date": initiated["AbortDate"].isoformat()}


def initiation_permission_case(s3, reader, prefix):
    key = f"{prefix}-initiation-permission"
    denied = error_code(lambda: reader.create_multipart_upload(Bucket=BUCKET, Key=key))
    assert "AccessDenied" == denied
    s3.put_object(Bucket=BUCKET, Key=key, Body=b"destination", Tagging="access=allowed")
    policy = {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": f"arn:aws:iam:::user/{READER}"},
            "Action": "s3:PutObject",
            "Resource": f"arn:aws:s3:::{BUCKET}/{key}",
        }],
    }
    result = {"denied": denied}
    try:
        # An ARN grant needs no destination object read or SAL resource.
        s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
        upload = reader.create_multipart_upload(Bucket=BUCKET, Key=key)
        s3.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload["UploadId"])
        result["arn_grant"] = True

        for condition in ("s3:ExistingObjectTag/access", "s3:ResourceTag/access"):
            policy["Statement"][0]["Condition"] = {"StringEquals": {condition: "allowed"}}
            s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
            s3.put_object_tagging(Bucket=BUCKET, Key=key,
                                 Tagging={"TagSet": [{"Key": "access", "Value": "allowed"}]})
            upload = reader.create_multipart_upload(Bucket=BUCKET, Key=key,
                                                    Tagging="access=blocked")
            s3.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload["UploadId"])
            s3.put_object_tagging(Bucket=BUCKET, Key=key,
                                 Tagging={"TagSet": [{"Key": "access", "Value": "blocked"}]})
            rejected = error_code(lambda: reader.create_multipart_upload(
                Bucket=BUCKET, Key=key, Tagging="access=allowed"
            ))
            assert "AccessDenied" == rejected
            result[condition] = rejected
    finally:
        s3.delete_bucket_policy(Bucket=BUCKET)
    return result


def initiation_encryption_case(s3, prefix):
    encryption = {"SSECustomerAlgorithm": "AES256", "SSECustomerKey": bytes(range(32))}
    original = get_option("rgw_crypt_sse_algorithm")
    results = {}
    try:
        for algorithm in ("aes-256-cbc", "aes-256-gcm"):
            set_option("rgw_crypt_sse_algorithm", algorithm)
            key = f"{prefix}-initiation-encryption-{algorithm}"
            upload = s3.create_multipart_upload(Bucket=BUCKET, Key=key, **encryption)
            assert "AES256" == upload["SSECustomerAlgorithm"]
            wrong_key = dict(encryption, SSECustomerKey=bytes(reversed(range(32))))
            denied = error_code(lambda: uploaded_part(
                s3, key, upload["UploadId"], 1, b"wrong key", **wrong_key
            ))
            assert "success" != denied
            assert not s3.list_parts(Bucket=BUCKET, Key=key,
                                     UploadId=upload["UploadId"]).get("Parts")
            uploaded_part(s3, key, upload["UploadId"], 1, b"old encrypted part",
                          **encryption)
            expected = b"encrypted replacement" * 8192
            part = uploaded_part(s3, key, upload["UploadId"], 1, expected, **encryption)
            completed = s3.complete_multipart_upload(
                Bucket=BUCKET, Key=key, UploadId=upload["UploadId"],
                MultipartUpload={"Parts": [part]}, **encryption,
            )
            body = s3.get_object(Bucket=BUCKET, Key=key, VersionId=completed["VersionId"],
                                 **encryption)["Body"].read()
            assert expected == body
            results[algorithm] = {"wrong_key": denied, "replacement": True,
                                  "size": len(body)}
        return results
    finally:
        set_option("rgw_crypt_sse_algorithm", original)


def initiation_unversioned_case(s3, prefix):
    bucket = f"{BUCKET}-{prefix}-unversioned"
    s3.create_bucket(Bucket=bucket)
    key = "ordinary-key"
    try:
        upload = s3.create_multipart_upload(Bucket=bucket, Key=key,
                                           ChecksumAlgorithm="CRC64NVME",
                                           ChecksumType="FULL_OBJECT")
        assert "CRC64NVME" == upload["ChecksumAlgorithm"]
        assert "404" == error_code(lambda: s3.head_object(Bucket=bucket, Key=key))
        assert not s3.list_objects_v2(Bucket=bucket).get("Contents")
        part = s3.upload_part(Bucket=bucket, Key=key, UploadId=upload["UploadId"],
                             PartNumber=1, Body=b"full-object checksum",
                             ChecksumAlgorithm="CRC64NVME")
        observed = s3.list_parts(Bucket=bucket, Key=key, UploadId=upload["UploadId"])
        assert "CRC64NVME" == observed.get("ChecksumAlgorithm")
        assert "FULL_OBJECT" == observed.get("ChecksumType")
        assert part["ChecksumCRC64NVME"] == observed["Parts"][0]["ChecksumCRC64NVME"]
        s3.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload["UploadId"])
        invalid_lock = error_code(lambda: s3.create_multipart_upload(
            Bucket=bucket, Key=key, ObjectLockLegalHoldStatus="ON"
        ))
        assert "InvalidRequest" == invalid_lock
        assert not s3.list_multipart_uploads(Bucket=bucket).get("Uploads")
        return {"unversioned_invisible": True, "checksum": upload["ChecksumAlgorithm"],
                "invalid_lock": invalid_lock}
    finally:
        s3.delete_bucket(Bucket=bucket)


def checksum_negotiation_case(s3, prefix):
    observed = {}
    for algorithm, checksum_type in (
        (None, None), ("CRC32", "COMPOSITE"), ("CRC32", "FULL_OBJECT"),
        ("CRC32C", "COMPOSITE"), ("CRC32C", "FULL_OBJECT"),
        ("SHA1", "COMPOSITE"), ("SHA256", "COMPOSITE"), ("CRC64NVME", "FULL_OBJECT")
    ):
        key = f"{prefix}-negotiation-{algorithm}-{checksum_type}"
        parameters = {"ChecksumAlgorithm": algorithm, "ChecksumType": checksum_type} if algorithm else {}
        upload_id = s3.create_multipart_upload(Bucket=BUCKET, Key=key, **parameters)["UploadId"]
        try:
            def check_page(**arguments):
                response = s3.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id, **arguments)
                assert algorithm == response.get("ChecksumAlgorithm"), response
                assert checksum_type == response.get("ChecksumType"), response
                return response
            assert not check_page().get("Parts")
            part_parameters = {"ChecksumAlgorithm": algorithm} if algorithm else {}
            s3.upload_part(Bucket=BUCKET, Key=key, UploadId=upload_id,
                           PartNumber=1, Body=b"negotiated checksum", **part_parameters)
            assert [1] == [part["PartNumber"] for part in check_page()["Parts"]]
            assert not check_page(MaxParts=0).get("Parts")
            assert not check_page(PartNumberMarker=1).get("Parts")
            observed[f"{algorithm}/{checksum_type}"] = True
        finally:
            s3.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload_id)
    return observed


def metadata_wire_case(s3, prefix):
    key = f"{prefix}-metadata-wire"
    upload_id = s3.create_multipart_upload(
        Bucket=BUCKET, Key=key, ChecksumAlgorithm="CRC32", ChecksumType="COMPOSITE"
    )["UploadId"]
    part = uploaded_part(s3, key, upload_id, 1, b"old composite metadata",
                         ChecksumAlgorithm="CRC32")
    zone = json.loads(subprocess.check_output(
        ["./bin/radosgw-admin", "-c", "ceph.conf", "zone", "get"], text=True))
    assert 1 == len(zone["placement_pools"]), zone
    pool = zone["placement_pools"][0]["val"]["data_extra_pool"]
    metadata_command = ["./bin/rados", "-c", "ceph.conf", "-p", pool]
    suffix = f"{key}.{upload_id}.meta"
    names = [name for name in subprocess.check_output(
        metadata_command + ["ls"], text=True).splitlines() if name.endswith(suffix)]
    assert 1 == len(names), names
    with tempfile.TemporaryDirectory(prefix="salad-mpu-wire-") as directory:
        path = Path(directory) / "metadata"
        subprocess.run(metadata_command + ["get", names[0], str(path)], check=True)
        original = path.read_bytes()
        assert original[0] == 4 and original[1] == 1, original.hex()

        def store_body(body):
            path.write_bytes(body)
            subprocess.run(metadata_command + ["put", names[0], str(path)], check=True)

        try:
            corrupt = bytearray(original)
            corrupt[-4:-2] = b"\xff\xff"
            store_body(corrupt)
            try:
                s3.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id)
            except ClientError as error:
                corrupt_error = error.response["Error"]["Code"]
                corrupt_status = error.response["ResponseMetadata"]["HTTPStatusCode"]
                assert ("UnknownError", 500) == (corrupt_error, corrupt_status), error.response
            else:
                raise AssertionError("Malformed multipart metadata listed successfully")
            store_body(original)
            # Version3 had an algorithm but no negotiated type; its CRCs were
            # composite. Preserve that meaning through listing and completion.
            old_body = bytearray(original[:-2])
            old_body[0] = 3
            struct.pack_into("<I", old_body, 2, len(old_body) - 6)
            store_body(old_body)
            observed = s3.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id)
            assert "CRC32" == observed.get("ChecksumAlgorithm"), observed
            assert "COMPOSITE" == observed.get("ChecksumType"), observed
            assert part["ChecksumCRC32"] == observed["Parts"][0]["ChecksumCRC32"]
            completed = s3.complete_multipart_upload(
                Bucket=BUCKET, Key=key, UploadId=upload_id,
                MultipartUpload={"Parts": [part]})
            upload_id = None
            expected = base64.b64encode(zlib.crc32(
                base64.b64decode(part["ChecksumCRC32"])).to_bytes(4, "big")).decode() + "-1"
            assert expected == completed["ChecksumCRC32"], completed
            version = completed["VersionId"]
            s3.delete_object(Bucket=BUCKET, Key=key, VersionId=version)
            return {"corrupt_algorithm": corrupt_error, "corrupt_http_status": corrupt_status,
                    "old_body_type": "COMPOSITE",
                    "old_body_completion": completed["ChecksumCRC32"]}
        finally:
            # Restore only an unfinished upload, never resurrect deleted metadata.
            if upload_id:
                store_body(original)
                s3.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload_id)


def exercise(s3, reader, enabled, prefix):
    set_route(enabled)

    return {
        "initiation": initiation_case(s3, prefix),
        "initiation_permission": initiation_permission_case(s3, reader, prefix),
        "initiation_encryption": initiation_encryption_case(s3, prefix),
        "initiation_unversioned": initiation_unversioned_case(s3, prefix),
        "complete": complete_case(s3, prefix),
        "completion_request": completion_request_case(s3, prefix),
        "completion_permission": completion_permission_case(s3, reader, prefix),
        "completion_notification": completion_notification_case(s3, prefix),
        "invalid_etag": invalid_etag_case(s3, prefix),
        "too_small": too_small_case(s3, prefix),
        "abort": abort_case(s3, prefix),
        "abort_permission": abort_permission_case(s3, reader, prefix),
        "versioned": versioned_case(s3, prefix),
        "checksum": checksum_case(s3, prefix),
        "checksum_negotiation": checksum_negotiation_case(s3, prefix),
        "metadata_wire": metadata_wire_case(s3, prefix),
        "part_request": part_request_case(s3, prefix),
        "part_permission": part_permission_case(s3, reader, prefix),
        "part_streaming": part_streaming_case(s3, prefix),
        "listing": listing_case(s3, reader, prefix),
    }


def cleanup(s3):
    set_route(False)

    try:
        upload_pages = s3.get_paginator("list_multipart_uploads").paginate(
            Bucket=BUCKET
        )

        for page in upload_pages:
            for upload in page.get("Uploads", []):
                s3.abort_multipart_upload(
                    Bucket=BUCKET,
                    Key=upload["Key"],
                    UploadId=upload["UploadId"],
                )

        version_pages = s3.get_paginator("list_object_versions").paginate(
            Bucket=BUCKET
        )

        for page in version_pages:
            objects = [
                {"Key": item["Key"], "VersionId": item["VersionId"]}
                for group in (
                    page.get("Versions", []),
                    page.get("DeleteMarkers", []),
                )
                for item in group
            ]

            if objects:
                s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objects})
    except ClientError:
        return

    s3.delete_bucket(Bucket=BUCKET)


def native_tag_admission(prefix):
    expected = {
        "init_multipart": f"{prefix}-initiation-permission",
        "list_multipart": f"{prefix}-listing",
        "complete_multipart": f"{prefix}-completion-permission",
        "abort_multipart": f"{prefix}-abort-permission",
    }
    observed = set()
    for log in Path("out").glob("radosgw*.log"):
        for line in log.open(errors="replace"):
            for operation, key in expected.items():
                if (f"s3:{operation} " in line and
                        f"SALad multipart destination tags: bucket={BUCKET} object={key}" in line):
                    observed.add(operation)
    assert observed == set(expected), (prefix, observed, set(expected))


def main():
    s3 = client()
    reader_created = False
    original_ssl = get_option("rgw_crypt_require_ssl")
    original_debug = get_option("debug_rgw")
    try:
        set_option("debug_rgw", "20/20")
        s3.create_bucket(Bucket=BUCKET, ObjectLockEnabledForBucket=True)
        set_option("rgw_crypt_require_ssl", "false")
        s3.put_bucket_versioning(
            Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"}
        )
        s3.put_bucket_lifecycle_configuration(
            Bucket=BUCKET, LifecycleConfiguration={"Rules": [{
                "ID": "abort-incomplete", "Status": "Enabled",
                "Filter": {"Prefix": ""},
                "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 2},
            }]},
        )
        subprocess.run(
            ["./bin/radosgw-admin", "-c", "ceph.conf", "user", "create",
             "--uid", READER, "--display-name", READER,
             "--access-key", READER_ACCESS_KEY, "--secret-key", READER_SECRET_KEY],
            check=True, stdout=subprocess.DEVNULL,
        )
        reader_created = True
        reader = client(READER_ACCESS_KEY, READER_SECRET_KEY)
        baseline = exercise(s3, reader, False, "sal")
        routed = exercise(s3, reader, True, "salad")
        native_tag_admission("salad")
        set_option("rgw_salad_profile", "ordinary-s3")
        profile = exercise(s3, reader, True, "profile")
        native_tag_admission("profile")

        assert baseline == routed == profile, {
            "SAL": baseline, "SALAD": routed, "ordinary-s3": profile
        }
        print({"SAL": baseline, "SALAD": routed, "ordinary-s3": profile})
    finally:
        set_option("rgw_salad_profile", "none")
        cleanup(s3)
        if reader_created:
            subprocess.run(
                ["./bin/radosgw-admin", "-c", "ceph.conf", "user", "rm",
                 "--uid", READER], check=True, stdout=subprocess.DEVNULL,
            )
        set_option("rgw_crypt_require_ssl", str(original_ssl).lower())
        set_option("debug_rgw", original_debug)


if __name__ == "__main__":
    main()
