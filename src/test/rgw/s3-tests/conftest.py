"""Pytest hooks and CLI options for the AWS Smithy conformance suite."""

from __future__ import annotations

import pytest

from s3tests.smithy.model import (
    DEFAULT_REF,
    DEFAULT_REPO,
    ConformanceModels,
    load_conformance_models,
)

_CACHED_MODELS = {}


def pytest_addoption(parser):
    group = parser.getgroup("smithy", "AWS Smithy conformance model options")
    group.addoption(
        "--smithy-live",
        action="store_true",
        default=False,
        help="Fetch the latest S3/IAM/STS Smithy models from aws/api-models-aws for this run",
    )
    group.addoption(
        "--smithy-update",
        action="store_true",
        default=False,
        help="Fetch the latest Smithy models from aws/api-models-aws and update the vendored snapshot",
    )
    group.addoption(
        "--smithy-repo",
        action="store",
        default=DEFAULT_REPO,
        help=f"GitHub repository for live Smithy fetches (default: {DEFAULT_REPO})",
    )
    group.addoption(
        "--smithy-ref",
        action="store",
        default=DEFAULT_REF,
        help=f"Git ref (branch, tag, or SHA) on aws/api-models-aws (default: {DEFAULT_REF})",
    )
    group.addoption(
        "--smithy-model-dir",
        action="store",
        default=None,
        help="Load raw Smithy JSON models from a local directory or aws/api-models-aws checkout",
    )
    group.addoption(
        "--smithy-snapshot",
        action="store",
        default=None,
        help="Path to a custom extracted Smithy conformance snapshot JSON",
    )


def get_conformance_models(config) -> ConformanceModels:
    key = id(config)
    if key not in _CACHED_MODELS:
        _CACHED_MODELS[key] = load_conformance_models(
            model_dir=config.getoption("--smithy-model-dir"),
            snapshot_path=config.getoption("--smithy-snapshot"),
            live=config.getoption("--smithy-live"),
            update=config.getoption("--smithy-update"),
            repo=config.getoption("--smithy-repo"),
            ref=config.getoption("--smithy-ref"),
        )
    return _CACHED_MODELS[key]


@pytest.fixture(scope="session")
def smithy_models(request) -> ConformanceModels:
    """Session-scoped loaded Smithy conformance models (S3, IAM, STS)."""
    return get_conformance_models(request.config)


def pytest_generate_tests(metafunc):
    """Dynamically parametrize Smithy-driven conformance tests from the active model."""
    models = None

    def _models() -> ConformanceModels:
        nonlocal models
        if models is None:
            models = get_conformance_models(metafunc.config)
        return models

    if "smithy_bucket_delete_op" in metafunc.fixturenames:
        ops = _models().s3_subresource_operations("bucket", "DELETE")
        metafunc.parametrize("smithy_bucket_delete_op", ops, ids=[o["name"] for o in ops])

    if "smithy_bucket_put_op" in metafunc.fixturenames:
        ops = _models().s3_subresource_operations("bucket", "PUT")
        metafunc.parametrize("smithy_bucket_put_op", ops, ids=[o["name"] for o in ops])

    if "smithy_bucket_get_op" in metafunc.fixturenames:
        # Exclude legitimate object-listing sub-resources that return ListBucketResult
        listing_subresources = {"list-type=2", "versions", "uploads"}
        ops = [
            o for o in _models().s3_subresource_operations("bucket", "GET")
            if not set(o["subresources"]).intersection(listing_subresources)
        ]
        metafunc.parametrize("smithy_bucket_get_op", ops, ids=[o["name"] for o in ops])

    if "smithy_bucket_post_op" in metafunc.fixturenames:
        # Exclude Multi-Object Delete (?delete) which is intentionally destructive
        ops = [
            o for o in _models().s3_subresource_operations("bucket", "POST")
            if "delete" not in o["subresources"]
        ]
        metafunc.parametrize("smithy_bucket_post_op", ops, ids=[o["name"] for o in ops])

    if "smithy_object_delete_op" in metafunc.fixturenames:
        ops = _models().s3_subresource_operations("object", "DELETE")
        metafunc.parametrize("smithy_object_delete_op", ops, ids=[o["name"] for o in ops])

    if "smithy_object_put_op" in metafunc.fixturenames:
        ops = _models().s3_subresource_operations("object", "PUT")
        metafunc.parametrize("smithy_object_put_op", ops, ids=[o["name"] for o in ops])

    if "smithy_object_get_op" in metafunc.fixturenames:
        ops = _models().s3_subresource_operations("object", "GET")
        metafunc.parametrize("smithy_object_get_op", ops, ids=[o["name"] for o in ops])

    if "smithy_object_post_op" in metafunc.fixturenames:
        ops = _models().s3_subresource_operations("object", "POST")
        metafunc.parametrize("smithy_object_post_op", ops, ids=[o["name"] for o in ops])

    if "smithy_etag_match_op" in metafunc.fixturenames:
        # Operations modeled with If-Match that operate directly on an object
        supported = {"GetObject", "HeadObject", "PutObject", "CopyObject", "DeleteObject", "CompleteMultipartUpload"}
        ops = [
            o for o in _models().s3_conditional_operations("If-Match")
            if o["name"] in supported
        ]
        metafunc.parametrize("smithy_etag_match_op", ops, ids=[o["name"] for o in ops])

    if "smithy_if_none_match_op" in metafunc.fixturenames:
        supported = {"GetObject", "HeadObject", "PutObject", "CopyObject", "CompleteMultipartUpload"}
        ops = [
            o for o in _models().s3_conditional_operations("If-None-Match")
            if o["name"] in supported
        ]
        metafunc.parametrize("smithy_if_none_match_op", ops, ids=[o["name"] for o in ops])

    if "smithy_copy_source_cond_op" in metafunc.fixturenames:
        supported = {"CopyObject", "UploadPartCopy"}
        ops = [
            o for o in _models().s3_conditional_operations("x-amz-copy-source-if-match")
            if o["name"] in supported
        ]
        metafunc.parametrize("smithy_copy_source_cond_op", ops, ids=[o["name"] for o in ops])
