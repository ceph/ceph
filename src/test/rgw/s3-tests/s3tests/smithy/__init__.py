"""AWS Smithy-driven conformance model utilities for s3-tests."""

from .model import (
    AWS_COMMON_QUERY_ERRORS,
    DEFAULT_REF,
    DEFAULT_REPO,
    DEFAULT_SNAPSHOT_PATH,
    SERVICE_SPECS,
    ConformanceModels,
    build_snapshot,
    diff_snapshots,
    extract_service_contract,
    fetch_raw_models_from_github,
    load_conformance_models,
    load_from_raw_dir,
    load_snapshot_file,
    write_snapshot,
)

__all__ = [
    "AWS_COMMON_QUERY_ERRORS",
    "DEFAULT_REF",
    "DEFAULT_REPO",
    "DEFAULT_SNAPSHOT_PATH",
    "SERVICE_SPECS",
    "ConformanceModels",
    "build_snapshot",
    "diff_snapshots",
    "extract_service_contract",
    "fetch_raw_models_from_github",
    "load_conformance_models",
    "load_from_raw_dir",
    "load_snapshot_file",
    "write_snapshot",
]
