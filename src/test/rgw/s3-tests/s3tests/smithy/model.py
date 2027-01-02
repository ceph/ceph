"""Smithy 2.0 AST extraction and conformance model loader for S3, IAM, and STS.

Extracts a compact, deterministic conformance snapshot from the upstream AWS
Smithy models published in https://github.com/aws/api-models-aws, or loads the
vendored snapshot offline for deterministic CI / teuthology runs.
"""

from __future__ import annotations

import dataclasses
import json
import os
import urllib.parse
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

DEFAULT_REPO = "aws/api-models-aws"
DEFAULT_REF = "main"
SNAPSHOT_SCHEMA_VERSION = 1

SERVICE_SPECS: Dict[str, Dict[str, str]] = {
    "s3": {
        "api_version": "2006-03-01",
        "repo_path": "models/s3/service/2006-03-01/s3-2006-03-01.json",
        "filename": "s3-2006-03-01.json",
    },
    "iam": {
        "api_version": "2010-05-08",
        "repo_path": "models/iam/service/2010-05-08/iam-2010-05-08.json",
        "filename": "iam-2010-05-08.json",
    },
    "sts": {
        "api_version": "2011-06-15",
        "repo_path": "models/sts/service/2011-06-15/sts-2011-06-15.json",
        "filename": "sts-2011-06-15.json",
    },
}

# Standard AWS Query / SigV4 protocol errors that AWS services may return on
# any operation even though they are not repeated in each operation's Smithy
# `errors` list. Notably, service-specific resource errors such as
# `NoSuchEntity` or `ConcurrentModification` are NOT in this set.
AWS_COMMON_QUERY_ERRORS: Mapping[str, int] = {
    "AccessDenied": 403,
    "AccessDeniedException": 403,
    "AuthFailure": 401,
    "IncompleteSignature": 400,
    "InternalFailure": 500,
    "InvalidAction": 400,
    "InvalidClientTokenId": 403,
    "InvalidParameterCombination": 400,
    "InvalidParameterValue": 400,
    "InvalidQueryParameter": 400,
    "MalformedQueryString": 404,
    "MissingAction": 400,
    "MissingAuthenticationToken": 403,
    "MissingParameter": 400,
    "OptInRequired": 403,
    "RequestExpired": 400,
    "ServiceUnavailable": 503,
    "SignatureDoesNotMatch": 403,
    "Throttling": 400,
    "ThrottlingException": 400,
    "ValidationError": 400,
}

# Conditional / ETag / precondition HTTP headers to highlight in S3 extraction.
_CONDITIONAL_HEADER_PREFIXES = (
    "if-",
    "x-amz-copy-source-if-",
    "x-amz-if-match-",
    "x-amz-object-if-",
    "x-amz-rename-source-if-",
)

DEFAULT_SNAPSHOT_PATH = Path(__file__).resolve().parent / "aws_models_snapshot.json"


def _short_name(shape_id: str) -> str:
    return shape_id.split("#", 1)[1] if "#" in shape_id else shape_id


def _is_conditional_header(header_name: str) -> bool:
    low = header_name.lower()
    return any(low.startswith(p) for p in _CONDITIONAL_HEADER_PREFIXES)


def _parse_uri_subresources(uri: str) -> Tuple[str, List[str]]:
    """Split a Smithy HTTP URI into (path, static_subresources).

    Filters out pure SDK disambiguators (`x-id=...`) so only real S3
    sub-resource query parameters remain (e.g. `metrics`, `annotation`,
    `default-storage-class`, `select-type=2`).
    """
    if "?" not in uri:
        return uri, []
    path, raw_query = uri.split("?", 1)
    subresources: List[str] = []
    for part in raw_query.split("&"):
        if not part:
            continue
        key = part.split("=", 1)[0]
        if key == "x-id":
            continue
        subresources.append(part)
    return path, subresources


def _s3_target(path: str) -> str:
    if "{Key+}" in path or "{Key}" in path:
        return "object"
    if "{Bucket}" in path:
        return "bucket"
    return "service"


def _extract_error_info(shapes: Mapping[str, Any], error_shape_id: str) -> Tuple[str, Optional[int]]:
    shape = shapes.get(error_shape_id, {})
    traits = shape.get("traits", {})
    query_err = traits.get("aws.protocols#awsQueryError")
    if query_err:
        code = query_err.get("code") or _short_name(error_shape_id)
        status = query_err.get("httpResponseCode")
        return code, int(status) if status is not None else None

    code = _short_name(error_shape_id)
    http_err = traits.get("smithy.api#httpError")
    return code, int(http_err) if http_err is not None else None


def _extract_service_shape(raw_model: Mapping[str, Any]) -> Tuple[str, Mapping[str, Any]]:
    shapes = raw_model.get("shapes", {})
    for shape_id, shape in shapes.items():
        if shape.get("type") == "service":
            return shape_id, shape
    raise ValueError("No Smithy service shape found in model")


def extract_service_contract(service_key: str, raw_model: Mapping[str, Any]) -> Dict[str, Any]:
    """Extract a compact conformance contract from a raw Smithy 2.0 JSON AST."""
    shapes = raw_model.get("shapes", {})
    service_id, service_shape = _extract_service_shape(raw_model)
    service_traits = service_shape.get("traits", {})

    if "aws.protocols#awsQuery" in service_traits:
        protocol = "awsQuery"
    elif "aws.protocols#restXml" in service_traits:
        protocol = "restXml"
    else:
        protocol = "unknown"

    operations: Dict[str, Dict[str, Any]] = {}
    for op_ref in sorted(service_shape.get("operations", []), key=lambda x: x["target"]):
        op_id = op_ref["target"]
        op_shape = shapes.get(op_id, {})
        op_name = _short_name(op_id)
        op_traits = op_shape.get("traits", {})

        # Errors declared on the operation
        errors: Dict[str, Optional[int]] = {}
        for err_ref in op_shape.get("errors", []):
            code, http_status = _extract_error_info(shapes, err_ref["target"])
            errors[code] = http_status

        # Input shape metadata (headers, query params, required members)
        input_id = op_shape.get("input", {}).get("target")
        input_shape = shapes.get(input_id, {}) if input_id else {}
        headers: List[str] = []
        conditional_headers: List[str] = []
        query_params: Dict[str, bool] = {}
        required_inputs: List[str] = []

        for member_name, member_def in sorted(input_shape.get("members", {}).items()):
            m_traits = member_def.get("traits", {})
            is_req = "smithy.api#required" in m_traits
            if is_req:
                required_inputs.append(member_name)
            hdr = m_traits.get("smithy.api#httpHeader")
            if hdr:
                headers.append(hdr)
                if _is_conditional_header(hdr):
                    conditional_headers.append(hdr)
            qp = m_traits.get("smithy.api#httpQuery")
            if qp:
                query_params[qp] = is_req

        entry: Dict[str, Any] = {
            "name": op_name,
            "errors": dict(sorted(errors.items())),
        }

        http_trait = op_traits.get("smithy.api#http")
        if http_trait:
            uri = http_trait.get("uri", "/")
            path, subresources = _parse_uri_subresources(uri)
            entry.update({
                "method": http_trait.get("method", "GET"),
                "uri": uri,
                "path": path,
                "target": _s3_target(path),
                "http_code": int(http_trait.get("code", 200)),
                "subresources": subresources,
                "query_params": dict(sorted(query_params.items())),
                "headers": sorted(headers),
                "conditional_headers": sorted(conditional_headers),
            })
        else:
            entry["required_inputs"] = sorted(required_inputs)

        operations[op_name] = entry

    return {
        "service_id": service_id,
        "version": service_shape.get("version", SERVICE_SPECS.get(service_key, {}).get("api_version", "")),
        "protocol": protocol,
        "operation_count": len(operations),
        "operations": operations,
    }


def build_snapshot(
    raw_models: Mapping[str, Mapping[str, Any]],
    *,
    source_repo: str = DEFAULT_REPO,
    git_ref: str = DEFAULT_REF,
    commit_sha: Optional[str] = None,
    commit_date: Optional[str] = None,
    blob_shas: Optional[Mapping[str, str]] = None,
) -> Dict[str, Any]:
    """Build a complete multi-service extracted conformance snapshot."""
    services: Dict[str, Dict[str, Any]] = {}
    for svc_key in sorted(raw_models):
        svc_contract = extract_service_contract(svc_key, raw_models[svc_key])
        if blob_shas and svc_key in blob_shas:
            svc_contract["blob_sha"] = blob_shas[svc_key]
        if svc_key in SERVICE_SPECS:
            svc_contract["repo_path"] = SERVICE_SPECS[svc_key]["repo_path"]
        services[svc_key] = svc_contract

    return {
        "schema_version": SNAPSHOT_SCHEMA_VERSION,
        "source": {
            "repo": source_repo,
            "ref": git_ref,
            "commit_sha": commit_sha,
            "commit_date": commit_date,
        },
        "services": services,
    }


@dataclasses.dataclass(frozen=True)
class ConformanceModels:
    """Loaded S3/IAM/STS conformance contracts with query helpers."""

    snapshot: Dict[str, Any]
    origin: str

    @property
    def source(self) -> Dict[str, Any]:
        return self.snapshot.get("source", {})

    def service(self, name: str) -> Dict[str, Any]:
        return self.snapshot["services"][name]

    def operations(self, service_name: str) -> Dict[str, Dict[str, Any]]:
        return self.service(service_name)["operations"]

    def s3_subresource_operations(
        self,
        target: str,
        method: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Return S3 operations for `target` ('bucket'|'object') that declare a
        static sub-resource query parameter (excluding pure x-id)."""
        result: List[Dict[str, Any]] = []
        for op in self.operations("s3").values():
            if op.get("target") != target:
                continue
            if method and op.get("method") != method:
                continue
            if not op.get("subresources"):
                continue
            result.append(op)
        result.sort(key=lambda o: (o["method"], tuple(o["subresources"]), o["name"]))
        return result

    def s3_conditional_operations(self, header: Optional[str] = None) -> List[Dict[str, Any]]:
        """Return S3 operations declaring conditional headers (or a specific header)."""
        result: List[Dict[str, Any]] = []
        target_low = header.lower() if header else None
        for op in self.operations("s3").values():
            conds = op.get("conditional_headers", [])
            if not conds:
                continue
            if target_low and not any(h.lower() == target_low for h in conds):
                continue
            result.append(op)
        result.sort(key=lambda o: o["name"])
        return result

    def allowed_query_errors(
        self,
        service_name: str,
        op_name: str,
        *,
        include_common: bool = True,
    ) -> Dict[str, Optional[int]]:
        """Return `{error_code: http_status}` permitted for an IAM/STS operation."""
        op = self.operations(service_name)[op_name]
        allowed: Dict[str, Optional[int]] = dict(op.get("errors", {}))
        if include_common:
            for code, status in AWS_COMMON_QUERY_ERRORS.items():
                allowed.setdefault(code, status)
        return allowed


def _find_raw_model_file(base_dir: Path, service_key: str) -> Path:
    spec = SERVICE_SPECS[service_key]
    candidates = [
        base_dir / spec["repo_path"],
        base_dir / spec["filename"],
        base_dir / f"{service_key}.json",
    ]
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    raise FileNotFoundError(
        f"Could not find raw Smithy model for '{service_key}' in {base_dir} "
        f"(checked: {', '.join(str(c) for c in candidates)})"
    )


def load_from_raw_dir(model_dir: Path, services: Iterable[str] = ("s3", "iam", "sts")) -> ConformanceModels:
    raw_models: Dict[str, Any] = {}
    for svc in services:
        path = _find_raw_model_file(model_dir, svc)
        with path.open("r", encoding="utf-8") as fh:
            raw_models[svc] = json.load(fh)
    snapshot = build_snapshot(raw_models, source_repo=str(model_dir), git_ref="local")
    return ConformanceModels(snapshot=snapshot, origin=f"raw-dir:{model_dir}")


def fetch_raw_models_from_github(
    *,
    repo: str = DEFAULT_REPO,
    ref: str = DEFAULT_REF,
    services: Iterable[str] = ("s3", "iam", "sts"),
    timeout: int = 30,
) -> Dict[str, Any]:
    """Fetch the latest raw Smithy JSON models from GitHub and extract a snapshot."""
    import requests

    session = requests.Session()
    headers = {"User-Agent": "ceph-s3-tests-smithy"}
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"

    commit_sha: Optional[str] = None
    commit_date: Optional[str] = None
    try:
        meta_url = f"https://api.github.com/repos/{repo}/commits/{urllib.parse.quote(ref, safe='')}"
        resp = session.get(meta_url, headers=headers, timeout=timeout)
        if resp.status_code == 200:
            meta = resp.json()
            commit_sha = meta.get("sha")
            commit_date = meta.get("commit", {}).get("committer", {}).get("date")
    except requests.RequestException:
        # Non-fatal: raw.githubusercontent.com still works even if the API rate-limits.
        pass

    fetch_ref = commit_sha or ref
    raw_models: Dict[str, Any] = {}
    for svc in services:
        spec = SERVICE_SPECS[svc]
        raw_url = f"https://raw.githubusercontent.com/{repo}/{fetch_ref}/{spec['repo_path']}"
        resp = session.get(raw_url, headers=headers, timeout=timeout)
        resp.raise_for_status()
        raw_models[svc] = resp.json()

    return build_snapshot(
        raw_models,
        source_repo=repo,
        git_ref=ref,
        commit_sha=commit_sha,
        commit_date=commit_date,
    )


def diff_snapshots(old: Mapping[str, Any], new: Mapping[str, Any]) -> Dict[str, Any]:
    """Compute a structured conformance diff between two extracted snapshots."""
    changes: Dict[str, Any] = {}
    all_svcs = sorted(set(old.get("services", {})) | set(new.get("services", {})))
    for svc in all_svcs:
        old_ops = old.get("services", {}).get(svc, {}).get("operations", {})
        new_ops = new.get("services", {}).get(svc, {}).get("operations", {})
        added = sorted(set(new_ops) - set(old_ops))
        removed = sorted(set(old_ops) - set(new_ops))
        modified: Dict[str, Dict[str, Any]] = {}
        for name in sorted(set(old_ops) & set(new_ops)):
            if old_ops[name] != new_ops[name]:
                modified[name] = {"old": old_ops[name], "new": new_ops[name]}

        old_subres = {
            (o.get("target"), o.get("method"), "&".join(o.get("subresources", [])))
            for o in old_ops.values()
            if o.get("subresources")
        }
        new_subres = {
            (o.get("target"), o.get("method"), "&".join(o.get("subresources", [])))
            for o in new_ops.values()
            if o.get("subresources")
        }
        added_subres = sorted(new_subres - old_subres)
        removed_subres = sorted(old_subres - new_subres)

        if added or removed or modified or added_subres or removed_subres:
            svc_diff: Dict[str, Any] = {}
            if added:
                svc_diff["added_operations"] = added
            if removed:
                svc_diff["removed_operations"] = removed
            if added_subres:
                svc_diff["added_subresources"] = [list(x) for x in added_subres]
            if removed_subres:
                svc_diff["removed_subresources"] = [list(x) for x in removed_subres]
            if modified:
                svc_diff["modified_operations"] = sorted(modified)
            changes[svc] = svc_diff
    return changes


def write_snapshot(snapshot: Mapping[str, Any], path: Path = DEFAULT_SNAPSHOT_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        json.dump(snapshot, fh, indent=2, sort_keys=True)
        fh.write("\n")


def load_snapshot_file(path: Path = DEFAULT_SNAPSHOT_PATH) -> ConformanceModels:
    with path.open("r", encoding="utf-8") as fh:
        snapshot = json.load(fh)
    return ConformanceModels(snapshot=snapshot, origin=f"snapshot:{path}")


def load_conformance_models(
    *,
    model_dir: Optional[str] = None,
    snapshot_path: Optional[str] = None,
    live: bool = False,
    update: bool = False,
    repo: str = DEFAULT_REPO,
    ref: str = DEFAULT_REF,
) -> ConformanceModels:
    """Load conformance models according to CLI / environment settings.

    Precedence:
      1. `model_dir` / `S3TESTS_SMITHY_MODEL_DIR` (local raw Smithy JSON files)
      2. `update` / `S3TESTS_SMITHY_UPDATE=1` (fetch live & write snapshot)
      3. `live` / `S3TESTS_SMITHY_LIVE=1` (fetch live without writing snapshot)
      4. `snapshot_path` / `S3TESTS_SMITHY_SNAPSHOT`
      5. Vendored snapshot (`aws_models_snapshot.json`)
    """
    model_dir = model_dir or os.environ.get("S3TESTS_SMITHY_MODEL_DIR")
    snapshot_path = snapshot_path or os.environ.get("S3TESTS_SMITHY_SNAPSHOT")
    ref = os.environ.get("S3TESTS_SMITHY_REF", ref)
    repo = os.environ.get("S3TESTS_SMITHY_REPO", repo)
    if not update:
        update = os.environ.get("S3TESTS_SMITHY_UPDATE", "").lower() in ("1", "true", "yes")
    if not live:
        live = os.environ.get("S3TESTS_SMITHY_LIVE", "").lower() in ("1", "true", "yes")

    if model_dir:
        return load_from_raw_dir(Path(model_dir))

    if update or live:
        snapshot = fetch_raw_models_from_github(repo=repo, ref=ref)
        if update:
            target = Path(snapshot_path) if snapshot_path else DEFAULT_SNAPSHOT_PATH
            write_snapshot(snapshot, target)
            return ConformanceModels(snapshot=snapshot, origin=f"updated:{target}")
        return ConformanceModels(snapshot=snapshot, origin=f"live:{repo}@{ref}")

    if snapshot_path:
        return load_snapshot_file(Path(snapshot_path))

    return load_snapshot_file(DEFAULT_SNAPSHOT_PATH)
