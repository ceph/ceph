#!/usr/bin/env python3
"""Rewrite ControliQ GCP mirror URLs in a mock buildroot_lock.json to dl.rockylinux.org.

Metalink can pin RPM urls to incomplete ControliQ GCP mirrors (404 on some NEVRAs).
Used by nix/rpm-inner.sh hermetic-lock before mock-hermetic-repo.
"""
import json
import re
import sys
from urllib.parse import urlparse, urlunparse


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(f"usage: {sys.argv[0]} <buildroot_lock.json>")
    path = sys.argv[1]
    with open(path) as f:
        data = json.load(f)
    n = 0
    for rpm in data.get("buildroot", {}).get("rpms", []):
        u = rpm.get("url") or ""
        host = urlparse(u).netloc
        if not host.endswith("gcp.mirrors.ctrliq.cloud"):
            continue
        p = re.sub(r"/{2,}", "/", urlparse(u).path)
        rpm["url"] = urlunparse(("https", "dl.rockylinux.org", p, "", "", ""))
        n += 1
    if n:
        with open(path, "w") as f:
            json.dump(data, f, indent=4, sort_keys=True)
            f.write("\n")
        print(f"Rewrote {n} ControliQ mirror URL(s) → dl.rockylinux.org")


if __name__ == "__main__":
    main()
