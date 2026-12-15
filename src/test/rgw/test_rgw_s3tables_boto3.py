#!/usr/bin/env python3
"""
AWS Smithy / boto3 contract verification suite for RGW S3 Tables Control Plane.

Exercises all 21 core S3 Tables operations through the official Smithy-generated
AWS SDK (`boto3.client("s3tables")`), verifying wire protocol compatibility:
- SigV4 signing without `x-amz-content-sha256` and with non-S3 URI double-encoding
- All request/response fields, ISO-8601 timestamps parsed to `datetime`, `type`,
  `namespaceId`, and `tableBucketId`
- Full `metadata.iceberg` shapes (`schema`, `schemaV2`, `partitionSpec`,
  `writeOrder`, `properties`, and omitted metadata)
- `GET /get-table` via both `(tableBucketARN, namespace, name)` and `tableArn`
- Pagination (`maxBuckets`, `maxNamespaces`, `maxTables`, `continuationToken`)
  and filters (`prefix`, `type`, `namespace`)
- Typed `botocore.exceptions.ClientError` codes (`BadRequestException`,
  `ConflictException`, `ForbiddenException`, `NotFoundException`)
"""

import datetime
import json
import os
import boto3
from botocore.exceptions import ClientError


ENDPOINT = os.environ.get("RGW_ENDPOINT", "http://127.0.0.1:18080")
REGION = os.environ.get("RGW_REGION", "default")
ACCESS_KEY = os.environ["RGW_ACCESS_KEY"]
SECRET_KEY = os.environ["RGW_SECRET_KEY"]
READER_AK = os.environ.get("RGW_READER_ACCESS_KEY")
READER_SK = os.environ.get("RGW_READER_SECRET_KEY")


def make_client(service: str, ak: str = ACCESS_KEY, sk: str = SECRET_KEY):
    return boto3.client(
        service,
        region_name=REGION,
        endpoint_url=ENDPOINT,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
    )


def expect_error(fn, expected_code: str, ctx: str):
    try:
        fn()
    except ClientError as e:
        code = e.response["Error"]["Code"]
        if code != expected_code:
            raise AssertionError(
                f"{ctx}: expected ClientError code {expected_code!r}, got {code!r}: {e}"
            )
        return e
    raise AssertionError(f"{ctx}: expected ClientError {expected_code!r}, but call succeeded")


def run_all():
    s3t = make_client("s3tables")
    s3 = make_client("s3")

    print("[boto3 1/7] CreateTableBucket, GetTableBucket, ListTableBuckets (filters & pagination)...")
    r1 = s3t.create_table_bucket(name="smithy-alpha")
    tb_arn = r1["arn"]
    assert ":s3tables:" in tb_arn and tb_arn.endswith(":bucket/smithy-alpha")

    r2 = s3t.create_table_bucket(name="smithy-beta")
    tb2_arn = r2["arn"]

    # Duplicate -> ConflictException
    expect_error(
        lambda: s3t.create_table_bucket(name="smithy-alpha"),
        "ConflictException",
        "Duplicate CreateTableBucket",
    )

    gtb = s3t.get_table_bucket(tableBucketARN=tb_arn)
    assert gtb["arn"] == tb_arn
    assert gtb["name"] == "smithy-alpha"
    assert gtb["type"] == "customer"
    assert gtb["tableBucketId"]
    assert isinstance(gtb["createdAt"], datetime.datetime)
    tb_id = gtb["tableBucketId"]

    # ListTableBuckets pagination + prefix + type filters
    p1 = s3t.list_table_buckets(prefix="smithy-", maxBuckets=1, type="customer")
    assert len(p1["tableBuckets"]) == 1
    assert p1["tableBuckets"][0]["type"] == "customer"
    assert p1.get("continuationToken")
    p2 = s3t.list_table_buckets(
        prefix="smithy-", maxBuckets=1, type="customer",
        continuationToken=p1["continuationToken"],
    )
    assert len(p2["tableBuckets"]) == 1
    listed_names = sorted([p1["tableBuckets"][0]["name"], p2["tableBuckets"][0]["name"]])
    assert listed_names == ["smithy-alpha", "smithy-beta"]

    aws_only = s3t.list_table_buckets(type="aws")
    assert aws_only["tableBuckets"] == []

    print("[boto3 2/7] Put/Get/DeleteTableBucketPolicy + ForbiddenException for non-root...")
    expect_error(
        lambda: s3t.get_table_bucket_policy(tableBucketARN=tb_arn),
        "NotFoundException",
        "GetTableBucketPolicy before Put",
    )
    policy_doc = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": "*"},
            "Action": ["s3tables:GetTable"],
            "Resource": f"{tb_arn}/table/*",
            "Condition": {"StringEquals": {"s3tables:namespace": "ns_one"}},
        }],
    })
    s3t.put_table_bucket_policy(tableBucketARN=tb_arn, resourcePolicy=policy_doc)
    gp = s3t.get_table_bucket_policy(tableBucketARN=tb_arn)
    assert "s3tables:namespace" in gp["resourcePolicy"]

    if READER_AK and READER_SK:
        reader = make_client("s3tables", READER_AK, READER_SK)
        expect_error(
            lambda: reader.create_namespace(tableBucketARN=tb_arn, namespace=["unauth"]),
            "ForbiddenException",
            "Non-root CreateNamespace must return ForbiddenException",
        )

    s3t.delete_table_bucket_policy(tableBucketARN=tb_arn)
    expect_error(
        lambda: s3t.get_table_bucket_policy(tableBucketARN=tb_arn),
        "NotFoundException",
        "GetTableBucketPolicy after Delete",
    )

    print("[boto3 3/7] Create/Get/ListNamespaces (namespaceId, tableBucketId, pagination)...")
    cns1 = s3t.create_namespace(tableBucketARN=tb_arn, namespace=["ns_one"])
    assert cns1["tableBucketARN"] == tb_arn
    assert cns1["namespace"] == ["ns_one"]
    s3t.create_namespace(tableBucketARN=tb_arn, namespace=["ns_two"])

    gns1 = s3t.get_namespace(tableBucketARN=tb_arn, namespace="ns_one")
    assert gns1["namespace"] == ["ns_one"]
    assert isinstance(gns1["createdAt"], datetime.datetime)
    assert gns1["namespaceId"]
    assert gns1["tableBucketId"] == tb_id
    ns1_id = gns1["namespaceId"]

    gns2 = s3t.get_namespace(tableBucketARN=tb_arn, namespace="ns_two")
    ns2_id = gns2["namespaceId"]
    assert ns1_id != ns2_id

    ln1 = s3t.list_namespaces(tableBucketARN=tb_arn, prefix="ns_", maxNamespaces=1)
    assert len(ln1["namespaces"]) == 1
    assert ln1["namespaces"][0]["tableBucketId"] == tb_id
    assert ln1.get("continuationToken")
    ln2 = s3t.list_namespaces(
        tableBucketARN=tb_arn, prefix="ns_", maxNamespaces=1,
        continuationToken=ln1["continuationToken"],
    )
    assert len(ln2["namespaces"]) == 1
    assert sorted([ln1["namespaces"][0]["namespace"][0], ln2["namespaces"][0]["namespace"][0]]) == [
        "ns_one", "ns_two"
    ]

    print("[boto3 4/7] CreateTable (omitted metadata, schema v1 with ids, schemaV2 + partitionSpec + writeOrder + properties)...")
    # 4a. Omitted metadata
    t_empty = s3t.create_table(
        tableBucketARN=tb_arn, namespace="ns_one", name="tbl_empty", format="ICEBERG"
    )
    assert t_empty["tableARN"] and t_empty["versionToken"]

    # 4b. schema v1 with explicit field IDs
    t_v1 = s3t.create_table(
        tableBucketARN=tb_arn,
        namespace="ns_one",
        name="tbl_v1",
        format="ICEBERG",
        metadata={
            "iceberg": {
                "schema": {
                    "fields": [
                        {"id": 10, "name": "id", "type": "long", "required": True},
                        {"id": 20, "name": "label", "type": "string", "required": False},
                    ]
                },
                "properties": {"origin": "boto3-v1"},
            }
        },
    )
    assert t_v1["tableARN"] and t_v1["versionToken"]

    # 4c. schemaV2 (nested list) + partitionSpec + writeOrder + properties
    t_v2 = s3t.create_table(
        tableBucketARN=tb_arn,
        namespace="ns_one",
        name="tbl_v2",
        format="ICEBERG",
        metadata={
            "iceberg": {
                "schemaV2": {
                    "type": "struct",
                    "schemaId": 0,
                    "identifierFieldIds": [1],
                    "fields": [
                        {"id": 1, "name": "order_id", "type": "long", "required": True, "doc": "primary key"},
                        {"id": 2, "name": "order_date", "type": "date", "required": True},
                        {
                            "id": 3,
                            "name": "tags",
                            "type": {
                                "type": "list",
                                "element-id": 4,
                                "element": "string",
                                "element-required": False,
                            },
                            "required": False,
                        },
                    ],
                },
                "partitionSpec": {
                    "specId": 0,
                    "fields": [
                        {"sourceId": 2, "transform": "month", "name": "order_month"},
                    ],
                },
                "writeOrder": {
                    "orderId": 1,
                    "fields": [
                        {
                            "sourceId": 1,
                            "transform": "identity",
                            "direction": "asc",
                            "nullOrder": "nulls-last",
                        }
                    ],
                },
                "properties": {"write.format.default": "parquet"},
            }
        },
    )
    t_v2_arn = t_v2["tableARN"]
    t_v2_ver = t_v2["versionToken"]

    print("[boto3 5/7] GetTable (by tuple & by tableArn), ListTables, Table Policy...")
    gt_tuple = s3t.get_table(tableBucketARN=tb_arn, namespace="ns_one", name="tbl_v2")
    assert gt_tuple["tableARN"] == t_v2_arn
    assert gt_tuple["versionToken"] == t_v2_ver
    assert gt_tuple["namespace"] == ["ns_one"]
    assert gt_tuple["namespaceId"] == ns1_id
    assert gt_tuple["tableBucketId"] == tb_id
    assert gt_tuple["type"] == "customer"
    assert gt_tuple["format"] == "ICEBERG"
    assert isinstance(gt_tuple["createdAt"], datetime.datetime)
    assert isinstance(gt_tuple["modifiedAt"], datetime.datetime)

    gt_arn = s3t.get_table(tableArn=t_v2_arn)
    assert gt_arn["name"] == "tbl_v2"
    assert gt_arn["namespaceId"] == ns1_id
    assert gt_arn["tableBucketId"] == tb_id

    # Invalid GetTable with neither selector -> BadRequestException
    expect_error(lambda: s3t.get_table(), "BadRequestException", "GetTable with no selector")

    lt = s3t.list_tables(tableBucketARN=tb_arn, namespace="ns_one", prefix="tbl_")
    assert sorted(t["name"] for t in lt["tables"]) == ["tbl_empty", "tbl_v1", "tbl_v2"]
    for t in lt["tables"]:
        assert t["namespaceId"] == ns1_id
        assert t["tableBucketId"] == tb_id
        assert t["type"] == "customer"
        assert isinstance(t["createdAt"], datetime.datetime)
        assert isinstance(t["modifiedAt"], datetime.datetime)

    # Table policy CRUD
    expect_error(
        lambda: s3t.get_table_policy(tableBucketARN=tb_arn, namespace="ns_one", name="tbl_v2"),
        "NotFoundException",
        "GetTablePolicy before Put",
    )
    tpol = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": "*"},
            "Action": ["s3tables:GetTable"],
            "Resource": t_v2_arn,
        }],
    })
    s3t.put_table_policy(
        tableBucketARN=tb_arn, namespace="ns_one", name="tbl_v2", resourcePolicy=tpol
    )
    gtp = s3t.get_table_policy(tableBucketARN=tb_arn, namespace="ns_one", name="tbl_v2")
    assert t_v2_arn in gtp["resourcePolicy"]
    s3t.delete_table_policy(tableBucketARN=tb_arn, namespace="ns_one", name="tbl_v2")
    expect_error(
        lambda: s3t.get_table_policy(tableBucketARN=tb_arn, namespace="ns_one", name="tbl_v2"),
        "NotFoundException",
        "GetTablePolicy after Delete",
    )

    print("[boto3 6/7] Get/UpdateTableMetadataLocation & RenameTable (cross-namespace)...")
    gml = s3t.get_table_metadata_location(
        tableBucketARN=tb_arn, namespace="ns_one", name="tbl_v2"
    )
    assert gml["versionToken"] == t_v2_ver
    assert gml["metadataLocation"].startswith(gml["warehouseLocation"] + "/metadata/")
    assert gml["metadataLocation"].endswith(".metadata.json")

    # Bad suffix -> BadRequestException
    expect_error(
        lambda: s3t.update_table_metadata_location(
            tableBucketARN=tb_arn,
            namespace="ns_one",
            name="tbl_v2",
            versionToken=t_v2_ver,
            metadataLocation=f"{gml['warehouseLocation']}/metadata/not-valid.txt",
        ),
        "BadRequestException",
        "UpdateTableMetadataLocation invalid suffix",
    )

    # Copy current metadata JSON to a new versioned key inside warehouse prefix and CAS-update
    src_bkt, src_key = gml["metadataLocation"].removeprefix("s3://").split("/", 1)
    raw_meta_bytes = s3.get_object(Bucket=src_bkt, Key=src_key)["Body"].read()
    meta_doc = json.loads(raw_meta_bytes)
    assert meta_doc["properties"]["write.format.default"] == "parquet"
    assert meta_doc["partition-specs"][0]["fields"][0]["name"] == "order_month"
    assert meta_doc["sort-orders"][0]["fields"][0]["direction"] == "asc"

    new_loc = f"{gml['warehouseLocation']}/metadata/00001-boto3-cas.metadata.json"
    new_bkt, new_key = new_loc.removeprefix("s3://").split("/", 1)
    s3.put_object(Bucket=new_bkt, Key=new_key, Body=raw_meta_bytes, ContentType="application/json")

    # Wrong versionToken -> ConflictException
    expect_error(
        lambda: s3t.update_table_metadata_location(
            tableBucketARN=tb_arn,
            namespace="ns_one",
            name="tbl_v2",
            versionToken="wrong-token",
            metadataLocation=new_loc,
        ),
        "ConflictException",
        "UpdateTableMetadataLocation stale versionToken",
    )

    uml = s3t.update_table_metadata_location(
        tableBucketARN=tb_arn,
        namespace="ns_one",
        name="tbl_v2",
        versionToken=t_v2_ver,
        metadataLocation=new_loc,
    )
    assert uml["name"] == "tbl_v2"
    assert uml["tableARN"] == t_v2_arn
    assert uml["namespace"] == ["ns_one"]
    assert uml["metadataLocation"] == new_loc
    assert uml["versionToken"] != t_v2_ver
    t_v2_ver = uml["versionToken"]

    # RenameTable cross-namespace (`ns_one.tbl_v2` -> `ns_two.tbl_v2_moved`)
    expect_error(
        lambda: s3t.rename_table(
            tableBucketARN=tb_arn, namespace="ns_one", name="tbl_v2",
            newName="tbl_v2_moved", versionToken="wrong-token",
        ),
        "ConflictException",
        "RenameTable stale versionToken",
    )
    s3t.rename_table(
        tableBucketARN=tb_arn,
        namespace="ns_one",
        name="tbl_v2",
        newNamespaceName="ns_two",
        newName="tbl_v2_moved",
        versionToken=t_v2_ver,
    )
    gt_moved = s3t.get_table(tableArn=t_v2_arn)
    assert gt_moved["namespace"] == ["ns_two"]
    assert gt_moved["name"] == "tbl_v2_moved"
    assert gt_moved["namespaceId"] == ns2_id
    t_v2_ver = gt_moved["versionToken"]

    print("[boto3 7/7] DeleteTable (versionToken CAS), DeleteNamespace, DeleteTableBucket...")
    expect_error(
        lambda: s3t.delete_table(
            tableBucketARN=tb_arn, namespace="ns_two", name="tbl_v2_moved",
            versionToken="wrong-token",
        ),
        "ConflictException",
        "DeleteTable stale versionToken",
    )
    s3t.delete_table(
        tableBucketARN=tb_arn, namespace="ns_two", name="tbl_v2_moved",
        versionToken=t_v2_ver,
    )
    s3t.delete_table(tableBucketARN=tb_arn, namespace="ns_one", name="tbl_v1")
    s3t.delete_table(tableBucketARN=tb_arn, namespace="ns_one", name="tbl_empty")

    s3t.delete_namespace(tableBucketARN=tb_arn, namespace="ns_one")
    s3t.delete_namespace(tableBucketARN=tb_arn, namespace="ns_two")
    s3t.delete_table_bucket(tableBucketARN=tb_arn)
    s3t.delete_table_bucket(tableBucketARN=tb2_arn)

    expect_error(
        lambda: s3t.get_table_bucket(tableBucketARN=tb_arn),
        "NotFoundException",
        "GetTableBucket after Delete",
    )
    print("[boto3] ALL 21 AWS S3 Tables Smithy operations PASSED via official boto3 client!")


if __name__ == "__main__":
    run_all()
