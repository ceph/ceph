#!/usr/bin/env python3

"""Check mandatory native MPU pages, pagination, response fields and bucket IAM."""

import json
import subprocess
import os
from pathlib import Path
import time
import urllib.parse

from test_rgw_salad_object_acl import admin
from test_rgw_salad_object_legal_hold import result_of
from test_rgw_salad_object_lock_metadata import (
    ADMIN_SOCKET, OTHER_ACCESS_KEY, OTHER_SECRET_KEY,
    client, create_user, remove_user, select_path, set_option
)

ROUTE = "rgw_salad_route_multipart"
ORDINARY_KEYS = ("alpha", "alpha.dot", "dir/first", "dir/last", "zeta")


def select(route=False, profile="none"):
    # Fixture mutations remain separately selectable. The completed upload-list
    # reader has no off switch and ignores this mutation route setting.
    select_path(False, profile)
    set_option(ROUTE, "true" if route else "false")


def canonical(response):
    return {name: value for name, value in response.items()
            if name != "ResponseMetadata"}


def pairs(response):
    return [(item["Key"], item["UploadId"])
            for item in response.get("Uploads", [])]


def pages(s3, bucket, **arguments):
    uploads, prefixes, markers = [], [], set()
    for _ in range(40):
        page = s3.list_multipart_uploads(Bucket=bucket, MaxUploads=1, **arguments)
        uploads.extend(pairs(page))
        prefixes.extend(item["Prefix"] for item in page.get("CommonPrefixes", []))
        if not page["IsTruncated"]:
            return {"uploads": uploads, "prefixes": prefixes}
        marker = (page.get("NextKeyMarker", ""), page.get("NextUploadIdMarker", ""))
        assert marker[0] and marker not in markers, (marker, page)
        markers.add(marker)
        arguments.update(KeyMarker=marker[0], UploadIdMarker=marker[1])
    raise AssertionError("Multipart upload listing failed to terminate")


def exercise(owner, other, bucket, empty, expected):
    listing = owner.list_multipart_uploads(Bucket=bucket)
    observed = pairs(listing)
    assert set(observed) == set(expected) and len(observed) == len(expected)
    assert not listing["IsTruncated"]
    for upload in listing["Uploads"]:
        assert upload["Initiator"] == upload["Owner"]
        assert upload["Owner"]["ID"]
        assert upload["Initiated"].tzinfo is not None
        assert "STANDARD" == upload["StorageClass"]
    result = {"full": canonical(listing)}
    ordinary = owner.list_objects_v2(Bucket=empty, Delimiter="/")
    result["ordinary_listing"] = canonical(ordinary)
    assert ["alpha", "alpha.dot", "zeta"] == [item["Key"] for item in ordinary["Contents"]]
    assert ["dir/"] == [item["Prefix"] for item in ordinary["CommonPrefixes"]]
    result["all_pages"] = pages(owner, bucket)
    assert observed == result["all_pages"]["uploads"]
    assert not result["all_pages"]["prefixes"]
    result["prefix"] = canonical(owner.list_multipart_uploads(Bucket=bucket, Prefix="alpha"))
    assert {key for key, _ in pairs(result["prefix"])} == {"alpha", "alpha!", "alpha-", "alpha.dot"}
    for name, arguments in (
        ("dot_prefix", {"Prefix": "alpha."}),
        ("dot_delimiter", {"Delimiter": "."}),
        ("one", {"MaxUploads": 1}),
        ("zero", {"MaxUploads": 0}),
        ("key_only", {"KeyMarker": "alpha"}),
        ("upload_only", {"UploadIdMarker": observed[0][1]}),
        ("beyond_last", {"KeyMarker": "zzzz"}),
        ("empty", {}),
        ("delimiter", {"Delimiter": "/"}),
        ("prefix_delimiter", {"Prefix": "dir/", "Delimiter": "/"}),
        ("encoded", {"EncodingType": "url"}),
        ("encoded_delimiter", {"EncodingType": "url", "Delimiter": "/"})
    ):
        target = empty if name == "empty" else bucket
        result[name] = canonical(owner.list_multipart_uploads(Bucket=target, **arguments))
    assert {key for key, _ in pairs(result["dot_prefix"])} == {"alpha.dot"}
    assert ["alpha."] == [item["Prefix"] for item in result["dot_delimiter"]["CommonPrefixes"]]
    assert not pairs(result["zero"]) and not pairs(result["empty"])
    assert not pairs(result["beyond_last"])
    assert observed == pairs(result["upload_only"])
    # Physical metadata suffixes must not determine the key-only boundary.
    key_markers = sorted({key for key, _ in expected} | {
        "", "alpha ", "alpha.", "alpha..meta", "dir/", "dir/one-more", "unicode λ/mid", "zzzz"
    })
    result["key_only_boundaries"] = {}
    for key_marker in key_markers:
        eligible = [pair for pair in observed if pair[0] > key_marker]
        listed = canonical(owner.list_multipart_uploads(
            Bucket=bucket, KeyMarker=key_marker))
        assert eligible == pairs(listed), (key_marker, eligible, listed)
        limited = owner.list_multipart_uploads(
            Bucket=bucket, KeyMarker=key_marker, MaxUploads=1)
        assert eligible[:1] == pairs(limited), (key_marker, limited)
        result["key_only_boundaries"][key_marker] = listed
    result["key_only_delimiter_boundaries"] = {}
    for key_marker, delimiter, selected_prefix in (
        ("alpha", ".", ""), ("alpha.", ".", ""),
        ("alpha.dot", ".", ""), ("dir/", "/", ""),
        ("dir/one-more", "/", ""), ("dir/one", "/", "dir/"),
        ("unicode λ/mid", "λ", "unicode ")
    ):
        listed = canonical(owner.list_multipart_uploads(
            Bucket=bucket, KeyMarker=key_marker, Delimiter=delimiter,
            Prefix=selected_prefix))
        eligible, prefixes = [], set()
        for pair in observed:
            key = pair[0]
            if key <= key_marker or not key.startswith(selected_prefix):
                continue
            delimiter_position = key.find(delimiter, len(selected_prefix))
            if delimiter_position < 0:
                eligible.append(pair)
                continue
            grouped = key[:delimiter_position + len(delimiter)]
            if grouped > key_marker:
                prefixes.add(grouped)
        assert eligible == pairs(listed), (key_marker, eligible, listed)
        assert sorted(prefixes) == [item["Prefix"] for item in listed.get("CommonPrefixes", [])], (key_marker, listed)
        result["key_only_delimiter_boundaries"][key_marker] = listed
    result["delimiter_pages"] = pages(owner, bucket, Delimiter="/")
    assert [pair for pair in observed if "/" not in pair[0]] == result["delimiter_pages"]["uploads"]
    assert ["dir-two/", "dir/"] == result["delimiter_pages"]["prefixes"], result["delimiter_pages"]
    result["dot_delimiter_pages"] = pages(owner, bucket, Delimiter=".")
    assert [pair for pair in observed if "." not in pair[0]] == result["dot_delimiter_pages"]["uploads"]
    assert ["alpha."] == result["dot_delimiter_pages"]["prefixes"]
    result["prefix_only_pages"] = pages(owner, bucket, Prefix="dir", Delimiter="/")
    assert not result["prefix_only_pages"]["uploads"]
    assert ["dir-two/", "dir/"] == result["prefix_only_pages"]["prefixes"], result["prefix_only_pages"]
    assert sorted(urllib.parse.unquote(item["Key"]) for item in result["encoded"]["Uploads"]) == sorted(key for key, _ in observed)
    assert "url" == result["encoded"]["EncodingType"]
    assert "EncodingType" not in result["full"]
    arguments = {"Prefix": "unicode ", "Delimiter": "λ",
                 "KeyMarker": "underscore λ", "MaxUploads": 1}
    plain = canonical(owner.list_multipart_uploads(Bucket=bucket, **arguments))
    encoded = canonical(owner.list_multipart_uploads(
        Bucket=bucket, EncodingType="url", **arguments))
    assert "url" == encoded.pop("EncodingType")
    for field in ("Prefix", "Delimiter", "KeyMarker", "NextKeyMarker"):
        assert plain[field] != encoded[field], (field, plain, encoded)
        encoded[field] = urllib.parse.unquote(encoded[field])
    for item in encoded.get("CommonPrefixes", []):
        item["Prefix"] = urllib.parse.unquote(item["Prefix"])
    assert plain == encoded, (plain, encoded)
    assert [{"Prefix": "unicode λ"}] == plain["CommonPrefixes"]
    result["encoded_parameters"] = plain
    for name, who, target, arguments in (
        ("private", other, bucket, {}),
        ("private_empty", other, empty, {}),
        ("missing", owner, bucket + "-missing", {}),
        ("invalid_encoding", owner, bucket, {"EncodingType": "invalid"}),
        ("negative_max", owner, bucket, {"MaxUploads": -1})
    ):
        result[name] = result_of(lambda: who.list_multipart_uploads(Bucket=target, **arguments))
    assert 403 == result["private"]["status"] == result["private_empty"]["status"]
    assert 404 == result["missing"]["status"]
    assert 400 == result["invalid_encoding"]["status"]
    # RGW bounds numeric listing limits; a negative value becomes zero.
    assert {"status": 200} == result["negative_max"]
    owner.put_bucket_policy(Bucket=bucket, Policy=json.dumps({
        "Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": "*", "Action": "s3:ListBucketMultipartUploads",
            "Resource": f"arn:aws:s3:::{bucket}",
            "Condition": {"StringEquals": {"s3:ResourceTag/gate": "yes"}}
        }]
    }))
    try:
        owner.put_bucket_tagging(Bucket=bucket, Tagging={"TagSet": [{"Key": "gate", "Value": "yes"}]})
        result["tag_allowed"] = canonical(other.list_multipart_uploads(Bucket=bucket))
        assert observed == pairs(result["tag_allowed"])
        owner.put_bucket_tagging(Bucket=bucket, Tagging={"TagSet": [{"Key": "gate", "Value": "no"}]})
        result["tag_denied"] = result_of(lambda: other.list_multipart_uploads(Bucket=bucket))
        assert 403 == result["tag_denied"]["status"]
    finally:
        owner.delete_bucket_policy(Bucket=bucket)
        owner.delete_bucket_tagging(Bucket=bucket)
    return result


def native_admission(owner, bucket, label):
    prefix = f"proof/{label}/"
    previous = json.loads(subprocess.check_output(
        ["./bin/ceph", "--admin-daemon", ADMIN_SOCKET, "config", "get", "debug_rgw"],
        text=True))["debug_rgw"]
    try:
        set_option("debug_rgw", "30/30")
        owner.list_multipart_uploads(Bucket=bucket, Prefix=prefix)
    finally:
        set_option("debug_rgw", previous)
    assert any(f"SALad multipart-upload listing: bucket={bucket} prefix={prefix}" in line
               for log in Path("out").glob("radosgw*.log")
               for line in log.open(errors="replace"))


def main():
    owner = client()
    other = client(OTHER_ACCESS_KEY, OTHER_SECRET_KEY)
    suffix = f"{os.getpid()}-{time.time_ns()}"
    bucket, empty, account_bucket = [f"salad-uploads-{kind}-{suffix}" for kind in ("user", "empty", "account")]
    uid, root_uid = f"salad-uploads-reader-{suffix}", f"salad-uploads-root-{suffix}"
    root_key, root_secret = f"salad-uploads-root-key-{suffix}", "salad-uploads-root-secret"
    account, root_created, reader_created = None, False, False
    created, uploads, results = [], [], {}
    account_bucket_created = False
    account_upload = None
    previous_readahead = json.loads(subprocess.check_output(
        ["./bin/ceph", "--admin-daemon", ADMIN_SOCKET, "config", "get",
         "rgw_list_bucket_min_readahead"], text=True))["rgw_list_bucket_min_readahead"]
    try:
        set_option("rgw_list_bucket_min_readahead", "2")
        select()
        create_user(uid)
        reader_created = True
        for target in (bucket, empty):
            owner.create_bucket(Bucket=target)
            created.append(target)
        for key in ORDINARY_KEYS:
            owner.put_object(Bucket=empty, Key=key, Body=b"ordinary namespace")
        # One-result key-only reads cross the soft attempt limit with no eligible
        # rows, so rejection must advance the physical cursor without stopping.
        for key in ("alpha",) * 24 + (
            "alpha!", "alpha-", "alpha.dot",
            "dir/one", "dir/two", "dir-two/space +é", "unicode λ", "_hidden", "z-tail"
        ):
            upload_id = owner.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
            uploads.append((key, upload_id))
            owner.upload_part(Bucket=bucket, Key=key, UploadId=upload_id,
                              PartNumber=1, Body=b"hidden part")
        assert not owner.list_objects_v2(Bucket=bucket).get("Contents")
        account = admin("account", "create", "--account-name", f"salad-uploads-{suffix}", output=True)["id"]
        admin("user", "create", "--uid", root_uid, "--display-name", root_uid,
              "--account-id", account, "--account-root",
              "--access-key", root_key, "--secret-key", root_secret)
        root_created = True
        root = client(root_key, root_secret)
        root.create_bucket(Bucket=account_bucket)
        account_bucket_created = True
        account_upload = root.create_multipart_upload(Bucket=account_bucket, Key="account-upload")["UploadId"]
        results["salad"] = exercise(owner, other, bucket, empty, uploads)
        account_result = canonical(root.list_multipart_uploads(Bucket=account_bucket))
        assert [("account-upload", account_upload)] == pairs(account_result)
        assert account == account_result["Uploads"][0]["Owner"]["ID"]
        results["salad"]["account_owner"] = account_result
        native_admission(owner, bucket, "salad")
        native_admission(root, account_bucket, "salad")
        print(json.dumps({"status": "passed", "paths": results,
                          "native_admission_observed": ["salad"],
                          "logical_ordering_protocol_review_pending": True},
                         indent=2, sort_keys=True, default=str))
    finally:
        set_option("rgw_list_bucket_min_readahead", previous_readahead)
        select()
        for key, upload_id in uploads:
            owner.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
        if empty in created:
            for key in ORDINARY_KEYS:
                owner.delete_object(Bucket=empty, Key=key)
        for target in reversed(created):
            owner.delete_bucket(Bucket=target)
        if reader_created:
            remove_user(uid)
        if account_bucket_created:
            if account_upload:
                root.abort_multipart_upload(Bucket=account_bucket, Key="account-upload", UploadId=account_upload)
            root.delete_bucket(Bucket=account_bucket)
        if root_created:
            admin("user", "rm", "--uid", root_uid, "--purge-data")
        if account:
            admin("account", "rm", "--account-id", account)


if __name__ == "__main__":
    main()
