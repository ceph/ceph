"""Shared catalog-authority transitions for SALAD live tests."""

import json
import subprocess
import time


def catalog_authority(bucket, action, transition=None):
    command = [
        "./bin/radosgw-admin", "--format", "json",
        "bucket", "catalog", action, "--bucket", bucket
    ]

    if transition is not None:
        command.extend([
            "--transition-id", str(transition),
            "--confirm-fleet-quiesced"
        ])

    result = subprocess.run(command, capture_output=True, text=True)

    if result.returncode:
        raise RuntimeError(
            f"catalog authority {action} failed ({result.returncode}): "
            f"{result.stderr.strip()}"
        )

    document = json.loads(result.stdout)

    return document.get("catalog_authority", document)


def transition_catalog_authority(
    bucket, store, action="advance", transition=None, timeout=30
):
    if transition is None:
        transition = time.time_ns() & ((1 << 63) - 1)

    history = []
    deadline = time.monotonic() + timeout

    while True:
        status = catalog_authority(bucket, action, transition)
        progress = (
            status["phase"],
            status["effective_store"],
            status["effective_generation"],
            status["operations_fenced"],
            status.get("source_revision")
        )

        if not history or history[-1][0] != progress:
            history.append((progress, status))

        if (
            "stable" == status["phase"] and
            store == status["effective_store"]
        ):
            return [item for _, item in history]

        if deadline <= time.monotonic():
            raise RuntimeError(
                f"catalog authority did not become stable on {store}: "
                f"{history[-1][1]}"
            )

        time.sleep(0.1)
