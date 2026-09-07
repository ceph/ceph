#!/usr/bin/env python3
"""Print bootstrap_image for MOCK_CONFIG, following nested mock include() chains.

Rocky nests cfg -> cfg -> template; later assignments override earlier ones
(matching mock). Used by nix/rpm-inner.sh hermetic-lock.
"""
import os
import pathlib
import re
import sys

include_re = re.compile(r"""include\(\s*['"]([^'"]+)['"]\s*\)""")
assign_re = re.compile(
    r"config_opts\s*\[\s*['\"]bootstrap_image['\"]\s*\]\s*=\s*['\"]([^'\"]+)['\"]"
)


def expand(path: pathlib.Path, seen: set) -> str:
    key = path.resolve()
    if key in seen or not path.is_file():
        return ""
    seen.add(key)
    text = path.read_text()
    out = []
    pos = 0
    for m in include_re.finditer(text):
        out.append(text[pos : m.start()])
        inc = pathlib.Path(m.group(1))
        if not inc.is_absolute():
            inc = path.parent / inc
        out.append(expand(inc, seen))
        pos = m.end()
    out.append(text[pos:])
    return "".join(out)


def main() -> None:
    mock_config = os.environ.get("MOCK_CONFIG")
    if not mock_config:
        raise SystemExit("error: MOCK_CONFIG must be set")
    cfg = pathlib.Path(f"/etc/mock/{mock_config}.cfg")
    values = []
    for line in expand(cfg, set()).splitlines():
        if line.lstrip().startswith("#"):
            continue
        m = assign_re.search(line)
        if m:
            values.append(m.group(1))
    if not values:
        raise SystemExit(f"error: bootstrap_image not found in {cfg}")
    print(values[-1])


if __name__ == "__main__":
    main()
