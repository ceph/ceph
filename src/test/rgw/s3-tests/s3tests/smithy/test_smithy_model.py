"""Offline unit tests for the Smithy 2.0 extractor, snapshot, and updater CLI."""

from __future__ import annotations

import copy
import json

import pytest

from s3tests.smithy import (
    AWS_COMMON_QUERY_ERRORS,
    DEFAULT_SNAPSHOT_PATH,
    build_snapshot,
    diff_snapshots,
    extract_service_contract,
    load_conformance_models,
    load_from_raw_dir,
    load_snapshot_file,
)
from s3tests.smithy import update as smithy_update


def _minimal_s3_raw():
    return {
        "smithy": "2.0",
        "shapes": {
            "com.amazonaws.s3#AmazonS3": {
                "type": "service",
                "version": "2006-03-01",
                "traits": {"aws.protocols#restXml": {}},
                "operations": [
                    {"target": "com.amazonaws.s3#PutObject"},
                    {"target": "com.amazonaws.s3#DeleteBucketMetricsConfiguration"},
                    {"target": "com.amazonaws.s3#GetObjectAnnotation"},
                ],
            },
            "com.amazonaws.s3#PutObject": {
                "type": "operation",
                "input": {"target": "com.amazonaws.s3#PutObjectRequest"},
                "errors": [{"target": "com.amazonaws.s3#InvalidRequest"}],
                "traits": {
                    "smithy.api#http": {
                        "method": "PUT",
                        "uri": "/{Bucket}/{Key+}?x-id=PutObject",
                        "code": 200,
                    }
                },
            },
            "com.amazonaws.s3#PutObjectRequest": {
                "type": "structure",
                "members": {
                    "Bucket": {"target": "smithy.api#String", "traits": {"smithy.api#required": {}, "smithy.api#httpLabel": {}}},
                    "Key": {"target": "smithy.api#String", "traits": {"smithy.api#required": {}, "smithy.api#httpLabel": {}}},
                    "IfMatch": {"target": "smithy.api#String", "traits": {"smithy.api#httpHeader": "If-Match"}},
                    "IfNoneMatch": {"target": "smithy.api#String", "traits": {"smithy.api#httpHeader": "If-None-Match"}},
                },
            },
            "com.amazonaws.s3#DeleteBucketMetricsConfiguration": {
                "type": "operation",
                "input": {"target": "com.amazonaws.s3#DeleteBucketMetricsRequest"},
                "traits": {
                    "smithy.api#http": {
                        "method": "DELETE",
                        "uri": "/{Bucket}?metrics",
                        "code": 204,
                    }
                },
            },
            "com.amazonaws.s3#DeleteBucketMetricsRequest": {
                "type": "structure",
                "members": {
                    "Bucket": {"target": "smithy.api#String", "traits": {"smithy.api#required": {}}},
                    "Id": {"target": "smithy.api#String", "traits": {"smithy.api#required": {}, "smithy.api#httpQuery": "id"}},
                },
            },
            "com.amazonaws.s3#GetObjectAnnotation": {
                "type": "operation",
                "traits": {
                    "smithy.api#http": {
                        "method": "GET",
                        "uri": "/{Bucket}/{Key+}?annotation&x-id=GetObjectAnnotation",
                        "code": 200,
                    }
                },
            },
            "com.amazonaws.s3#InvalidRequest": {
                "type": "structure",
                "traits": {"smithy.api#error": "client", "smithy.api#httpError": 400},
            },
        },
    }


def _minimal_sts_raw():
    return {
        "smithy": "2.0",
        "shapes": {
            "com.amazonaws.sts#AWSSecurityTokenServiceV20110615": {
                "type": "service",
                "version": "2011-06-15",
                "traits": {"aws.protocols#awsQuery": {}},
                "operations": [{"target": "com.amazonaws.sts#AssumeRole"}],
            },
            "com.amazonaws.sts#AssumeRole": {
                "type": "operation",
                "input": {"target": "com.amazonaws.sts#AssumeRoleRequest"},
                "errors": [{"target": "com.amazonaws.sts#MalformedPolicyDocumentException"}],
            },
            "com.amazonaws.sts#AssumeRoleRequest": {
                "type": "structure",
                "members": {
                    "RoleArn": {"target": "smithy.api#String", "traits": {"smithy.api#required": {}}},
                    "RoleSessionName": {"target": "smithy.api#String", "traits": {"smithy.api#required": {}}},
                },
            },
            "com.amazonaws.sts#MalformedPolicyDocumentException": {
                "type": "structure",
                "traits": {
                    "smithy.api#error": "client",
                    "smithy.api#httpError": 400,
                    "aws.protocols#awsQueryError": {
                        "code": "MalformedPolicyDocument",
                        "httpResponseCode": 400,
                    },
                },
            },
        },
    }


@pytest.mark.smithy
def test_extract_s3_and_sts_contracts():
    s3 = extract_service_contract("s3", _minimal_s3_raw())
    assert s3["protocol"] == "restXml"
    assert s3["operation_count"] == 3

    put_obj = s3["operations"]["PutObject"]
    assert put_obj["target"] == "object"
    assert put_obj["subresources"] == []  # x-id filtered out
    assert put_obj["conditional_headers"] == ["If-Match", "If-None-Match"]
    assert put_obj["errors"] == {"InvalidRequest": 400}

    del_metrics = s3["operations"]["DeleteBucketMetricsConfiguration"]
    assert del_metrics["target"] == "bucket"
    assert del_metrics["method"] == "DELETE"
    assert del_metrics["subresources"] == ["metrics"]
    assert del_metrics["query_params"] == {"id": True}

    get_ann = s3["operations"]["GetObjectAnnotation"]
    assert get_ann["target"] == "object"
    assert get_ann["subresources"] == ["annotation"]

    sts = extract_service_contract("sts", _minimal_sts_raw())
    assert sts["protocol"] == "awsQuery"
    assume = sts["operations"]["AssumeRole"]
    assert assume["errors"] == {"MalformedPolicyDocument": 400}
    assert "NoSuchEntity" not in assume["errors"]
    assert "NoSuchEntity" not in AWS_COMMON_QUERY_ERRORS


@pytest.mark.smithy
def test_vendored_snapshot_integrity():
    assert DEFAULT_SNAPSHOT_PATH.is_file()
    models = load_snapshot_file(DEFAULT_SNAPSHOT_PATH)

    assert models.source["repo"] == "aws/api-models-aws"
    assert models.source["commit_sha"]
    assert models.service("s3")["operation_count"] >= 100
    assert models.service("iam")["operation_count"] >= 150
    assert models.service("sts")["operation_count"] >= 10

    # Key S3 sub-resources and conditional headers must be present
    b_del_names = {o["name"] for o in models.s3_subresource_operations("bucket", "DELETE")}
    assert "DeleteBucketMetricsConfiguration" in b_del_names
    assert "DeleteBucketMetadataConfiguration" in b_del_names

    o_put_names = {o["name"] for o in models.s3_subresource_operations("object", "PUT")}
    assert "PutObjectAnnotation" in o_put_names
    assert "UpdateObjectEncryption" in o_put_names
    assert "RenameObject" in o_put_names

    cond_names = {o["name"] for o in models.s3_conditional_operations("If-Match")}
    assert {"PutObject", "DeleteObject", "CompleteMultipartUpload", "GetObject", "HeadObject"}.issubset(cond_names)

    # IAM/STS modeled error checks that underpin #81352/#81353/#81354
    assert "NoSuchEntity" not in models.allowed_query_errors("sts", "AssumeRole")
    assert "ConcurrentModification" not in models.allowed_query_errors("iam", "PutRolePolicy")
    assert "DeleteConflict" in models.allowed_query_errors("iam", "DeleteUser")


@pytest.mark.smithy
def test_diff_and_cli_from_dir(tmp_path):
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    (raw_dir / "s3-2006-03-01.json").write_text(json.dumps(_minimal_s3_raw()), encoding="utf-8")
    (raw_dir / "sts-2011-06-15.json").write_text(json.dumps(_minimal_sts_raw()), encoding="utf-8")
    # Reuse minimal STS structure as a valid awsQuery IAM stand-in
    iam_raw = copy.deepcopy(_minimal_sts_raw())
    (raw_dir / "iam-2010-05-08.json").write_text(json.dumps(iam_raw), encoding="utf-8")

    out_path = tmp_path / "snapshot.json"
    assert smithy_update.main(["--from-dir", str(raw_dir), "--output", str(out_path)]) == 0
    assert out_path.is_file()
    assert smithy_update.main(["--from-dir", str(raw_dir), "--output", str(out_path), "--check"]) == 0

    # Add a brand-new S3 sub-resource operation and verify --check detects it
    updated_s3 = _minimal_s3_raw()
    updated_s3["shapes"]["com.amazonaws.s3#AmazonS3"]["operations"].append(
        {"target": "com.amazonaws.s3#DeleteBucketFutureConfig"}
    )
    updated_s3["shapes"]["com.amazonaws.s3#DeleteBucketFutureConfig"] = {
        "type": "operation",
        "traits": {"smithy.api#http": {"method": "DELETE", "uri": "/{Bucket}?futureConfig", "code": 204}},
    }
    (raw_dir / "s3-2006-03-01.json").write_text(json.dumps(updated_s3), encoding="utf-8")

    old_snap = load_snapshot_file(out_path).snapshot
    new_snap = load_from_raw_dir(raw_dir).snapshot
    diff = diff_snapshots(old_snap, new_snap)
    assert diff["s3"]["added_operations"] == ["DeleteBucketFutureConfig"]
    assert ["bucket", "DELETE", "futureConfig"] in diff["s3"]["added_subresources"]
    assert smithy_update.main(["--from-dir", str(raw_dir), "--output", str(out_path), "--check"]) == 1

    # Verify load_conformance_models honors model_dir
    loaded = load_conformance_models(model_dir=str(raw_dir))
    assert "DeleteBucketFutureConfig" in loaded.operations("s3")
