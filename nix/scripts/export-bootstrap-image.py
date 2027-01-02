#!/usr/bin/env python3
"""Export the hermetic bootstrap image into the mock --hermetic-build repo layout.

Destination: <repo>/<name-without-tag>@<pull_digest>/

On-host (verify=1): export by image id, re-import, and check the image config
still matches the lock. In-container (verify=0): export by name, no verify.
Optional trailing args are prepended to skopeo/podman (e.g. sudo -n --).

Used by nix/rpm-inner.sh hermetic-lock.
"""
import json
import pathlib
import shutil
import subprocess
import sys


def main() -> None:
    if len(sys.argv) < 4:
        raise SystemExit(
            f"usage: {sys.argv[0]} <buildroot_lock.json> <repo-dir> <0|1> [as_root...]"
        )
    lock, repo = map(pathlib.Path, sys.argv[1:3])
    verify = sys.argv[3] == "1"
    as_root = sys.argv[4:]
    data = json.loads(lock.read_text())
    image = data["config"]["bootstrap_image"]
    bootstrap = data["bootstrap"]
    pull = bootstrap["pull_digest"]
    image_id = bootstrap["id"].removeprefix("sha256:")
    name = image.split(":", 1)[0]
    dest = repo / f"{name}@{pull}"
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)
    # Do not pass --preserve-digests: local builds often need layer recompression
    # when copying containers-storage → dir, and mock asserts RootFS digest instead.
    src = f"containers-storage:@{image_id}" if verify else f"containers-storage:{image}"
    cmd = [*as_root, "skopeo", "copy", src, f"dir:{dest}"]
    print(f"Exporting bootstrap {image} ({image_id}):", " ".join(cmd), flush=True)
    subprocess.check_call(cmd)
    if verify:
        imported_id = (
            subprocess.check_output(
                [*as_root, "podman", "pull", "--quiet", f"dir:{dest}"], text=True
            )
            .strip()
            .removeprefix("sha256:")
        )
        if imported_id != image_id:
            raise SystemExit(
                f"error: exported bootstrap image ID {imported_id}; expected {image_id}"
            )
        print("Verified bootstrap image in", dest)
    else:
        print("Bootstrap exported to", dest)


if __name__ == "__main__":
    main()
