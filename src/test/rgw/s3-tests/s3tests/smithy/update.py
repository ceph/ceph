"""CLI tool to pull the latest AWS Smithy models and refresh the vendored snapshot.

Usage examples:
  # Refresh vendored snapshot from aws/api-models-aws main:
  python3 -m s3tests.smithy.update

  # Check whether upstream has new operations/subresources/errors (CI drift check):
  python3 -m s3tests.smithy.update --check

  # Refresh from a specific git commit/tag or local clone of aws/api-models-aws:
  python3 -m s3tests.smithy.update --ref <sha>
  python3 -m s3tests.smithy.update --from-dir /path/to/api-models-aws
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from .model import (
    DEFAULT_REF,
    DEFAULT_REPO,
    DEFAULT_SNAPSHOT_PATH,
    diff_snapshots,
    fetch_raw_models_from_github,
    load_from_raw_dir,
    load_snapshot_file,
    write_snapshot,
)


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python3 -m s3tests.smithy.update",
        description=(
            "Fetch the latest S3, IAM, and STS Smithy 2.0 models from "
            "aws/api-models-aws and update the compact conformance snapshot."
        ),
    )
    parser.add_argument(
        "--repo",
        default=DEFAULT_REPO,
        help=f"GitHub repository hosting Smithy models (default: {DEFAULT_REPO})",
    )
    parser.add_argument(
        "--ref",
        default=DEFAULT_REF,
        help=f"Git branch, tag, or commit SHA to fetch (default: {DEFAULT_REF})",
    )
    parser.add_argument(
        "--from-dir",
        type=Path,
        default=None,
        help="Extract from a local checkout or directory containing raw Smithy JSON files",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_SNAPSHOT_PATH,
        help=f"Destination snapshot path (default: {DEFAULT_SNAPSHOT_PATH})",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Do not write; exit 1 if upstream conformance contracts differ from the snapshot",
    )
    parser.add_argument(
        "--diff",
        action="store_true",
        help="Print structured diff against the existing snapshot",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=30,
        help="HTTP timeout in seconds when fetching from GitHub (default: 30)",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)

    if args.from_dir is not None:
        new_snapshot = load_from_raw_dir(args.from_dir).snapshot
    else:
        new_snapshot = fetch_raw_models_from_github(
            repo=args.repo,
            ref=args.ref,
            timeout=args.timeout,
        )

    old_snapshot = None
    if args.output.is_file():
        old_snapshot = load_snapshot_file(args.output).snapshot

    changes = diff_snapshots(old_snapshot, new_snapshot) if old_snapshot is not None else {"initial": True}

    src = new_snapshot.get("source", {})
    counts = {
        svc: data.get("operation_count", 0)
        for svc, data in new_snapshot.get("services", {}).items()
    }
    print(
        f"Smithy source: {src.get('repo')}@{src.get('ref')} "
        f"(commit={src.get('commit_sha') or 'local'}, date={src.get('commit_date') or 'n/a'})"
    )
    print(f"Extracted operations: {counts}")

    if args.diff or args.check:
        if changes:
            print("Conformance diff:")
            print(json.dumps(changes, indent=2, sort_keys=True))
        else:
            print("No conformance differences detected.")

    if args.check:
        return 1 if changes else 0

    write_snapshot(new_snapshot, args.output)
    print(f"Wrote snapshot to {args.output} ({args.output.stat().st_size} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
