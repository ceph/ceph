#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-2.1-or-later
#
# This is free software; you can redistribute it and/or modify it under the
# terms of the GNU Lesser General Public License version 2.1, as published by
# the Free Software Foundation.  See file COPYING.
"""
Check that the kernel CephFS client numbers the CephFS session feature bits
and the client metric types as Ceph does.

The MDS, the userspace clients and the kernel client share these numbers, but
the kernel has its own copy of the definitions:

  feature bits   src/mds/cephfs_features.h            CEPHFS_FEATURE_*
                 fs/ceph/mds_client.h (kernel)
  metric types   src/include/cephfs/metrics/Types.h   CLIENT_METRIC_TYPE_*
                 fs/ceph/metric.h (kernel)

Ceph allocates the numbers. The checks are:

  1. every name the kernel defines is defined by Ceph, with the same value;
  2. every feature bit the kernel advertises to the MDS, in
     CEPHFS_FEATURES_CLIENT_SUPPORTED, is a bit Ceph defines;
  3. the kernel does not advertise a bit listed in NOT_FOR_KERNEL below.

Names that only Ceph defines are fine: the kernel does not implement every
feature. The *_MAX names are not compared.

The values are worked out as a C compiler would, since some of the definitions
are enums that count from the previous entry.

The kernel headers are read from a kernel tree (--kernel) or, by default,
fetched from the testing branch of ceph-client, where a new bit shows up first.

Exit status: 0 if the checks pass, 1 if one fails, 2 if the headers cannot be
read or understood.

See https://tracker.ceph.com/issues/84978 and, for what a mismatch does,
https://tracker.ceph.com/issues/84954.
"""

import argparse
import ast
import re
import sys
import urllib.request
from pathlib import Path

KERNEL_URL = "https://raw.githubusercontent.com/ceph/ceph-client/testing"

FEATURES = {
    "what": "feature bit",
    "prefix": "CEPHFS_FEATURE_",
    "ceph": "src/mds/cephfs_features.h",
    "kernel": "fs/ceph/mds_client.h",
}
METRICS = {
    "what": "metric type",
    "prefix": "CLIENT_METRIC_TYPE_",
    "ceph": "src/include/cephfs/metrics/Types.h",
    "kernel": "fs/ceph/metric.h",
}

# The list of feature bits that the kernel sends to the MDS.
KERNEL_SUPPORTED = "CEPHFS_FEATURES_CLIENT_SUPPORTED"

# Feature bits that a kernel client must not advertise, and why.
NOT_FOR_KERNEL = {
    "CEPHFS_FEATURE_CHARMAP":
        "Linux 7.1 to 7.4 sent this bit to mean subvolume metrics, so the MDS "
        "ignores it from kernel clients (https://tracker.ceph.com/issues/84954); "
        "a kernel that applies charmaps needs a new bit",
}


class HeaderError(Exception):
    """A header that cannot be read or understood."""


def strip_comments(text):
    text = re.sub(r"/\*.*?\*/", " ", text, flags=re.S)
    return re.sub(r"//[^\n]*", "", text)


def evaluate(expr, known):
    """The value of a C integer constant expression."""
    expr = re.sub(r"\b(0[xX][0-9a-fA-F]+|[0-9]+)[uUlL]+\b", r"\1", expr.strip())

    def walk(node):
        if isinstance(node, ast.Expression):
            return walk(node.body)
        if isinstance(node, ast.Constant) and type(node.value) is int:
            return node.value
        if isinstance(node, ast.Name):
            if node.id not in known:
                raise HeaderError(f"'{node.id}' is not defined")
            return known[node.id]
        if isinstance(node, ast.UnaryOp):
            v = walk(node.operand)
            if isinstance(node.op, ast.USub):
                return -v
            if isinstance(node.op, ast.UAdd):
                return v
            if isinstance(node.op, ast.Invert):
                return ~v
        if isinstance(node, ast.BinOp):
            a, b = walk(node.left), walk(node.right)
            ops = {
                ast.Add: lambda: a + b,
                ast.Sub: lambda: a - b,
                ast.Mult: lambda: a * b,
                ast.LShift: lambda: a << b,
                ast.RShift: lambda: a >> b,
                ast.BitOr: lambda: a | b,
                ast.BitAnd: lambda: a & b,
                ast.BitXor: lambda: a ^ b,
            }
            if type(node.op) in ops:
                return ops[type(node.op)]()
        raise HeaderError("not an integer constant expression")

    try:
        return walk(ast.parse(expr, mode="eval"))
    except SyntaxError:
        raise HeaderError("not an integer constant expression") from None


def parse_constants(text, prefix):
    """
    The constants of a header whose names start with prefix, as {name: value}.
    They may be object-like macros or enumerators.
    """
    text = strip_comments(text).replace("\\\n", " ")
    values = {}

    def define(name, expr, where):
        try:
            value = evaluate(expr, values)
        except HeaderError as e:
            raise HeaderError(f"{where}: {name} = {expr.strip()}: {e}") from None
        if name in values and values[name] != value:
            raise HeaderError(f"{where}: {name} is defined twice, "
                              f"as {values[name]} and as {value}")
        values[name] = value
        return value

    for m in re.finditer(r"^[ \t]*#[ \t]*define[ \t]+(\w+)[ \t]+(\S[^\n]*)$",
                         text, re.M):
        if m.group(1).startswith(prefix):
            define(m.group(1), m.group(2), "#define")

    for m in re.finditer(r"\benum\b[^{};()]*\{([^{}]*)\}", text):
        entries = [e.strip() for e in m.group(1).split(",") if e.strip()]
        names = [e.split("=", 1)[0].strip() for e in entries]
        if not any(n.startswith(prefix) for n in names):
            continue
        if "#" in m.group(1):
            raise HeaderError("enum: a preprocessor directive inside the enum "
                              f"that defines {names[0]}")
        last = -1
        for entry, name in zip(entries, names):
            if not re.fullmatch(r"\w+", name):
                raise HeaderError(f"enum: cannot read '{entry}'")
            expr = entry.split("=", 1)[1] if "=" in entry else str(last + 1)
            last = define(name, expr, "enum")

    return {n: v for n, v in values.items() if n.startswith(prefix)}


def parse_supported(text, known):
    """The bits in the kernel's CEPHFS_FEATURES_CLIENT_SUPPORTED, as [(text, bit)]."""
    text = strip_comments(text).replace("\\\n", " ")
    m = re.search(r"^[ \t]*#[ \t]*define[ \t]+" + KERNEL_SUPPORTED +
                  r"[ \t]*\{([^{}]*)\}", text, re.M)
    if not m:
        raise HeaderError(f"{KERNEL_SUPPORTED} not found")
    bits = []
    for entry in (e.strip() for e in m.group(1).split(",")):
        if not entry:
            continue
        try:
            bits.append((entry, evaluate(entry, known)))
        except HeaderError as e:
            raise HeaderError(f"{KERNEL_SUPPORTED}: {entry}: {e}") from None
    return bits


def compare(spec, ceph, kernel):
    """Check 1. Returns the list of problems."""
    what = spec["what"]
    by_value = {}
    for name, value in ceph.items():
        if not name.endswith("_MAX"):
            by_value.setdefault(value, []).append(name)
    problems = []
    for name, value in sorted(kernel.items(), key=lambda nv: (nv[1], nv[0])):
        if name.endswith("_MAX"):
            continue
        if name not in ceph:
            owner = " and ".join(by_value[value]) if value in by_value \
                else "not allocated"
            problems.append(
                f"{what} {value}: the kernel calls it {name}, which Ceph does "
                f"not define; in Ceph {what} {value} is {owner}")
        elif ceph[name] != value:
            problems.append(
                f"{name}: the kernel has {value}, Ceph has {ceph[name]}")
    return problems


def check_supported(ceph, supported):
    """Checks 2 and 3. Returns the list of problems."""
    by_value = {}
    for name, value in ceph.items():
        if not name.endswith("_MAX"):
            by_value.setdefault(value, []).append(name)
    first = min(by_value)
    problems = []
    for entry, bit in supported:
        # the bits below the first named one are reserved for old releases
        if bit >= first and bit not in by_value:
            problems.append(
                f"{KERNEL_SUPPORTED}: the kernel advertises feature bit {bit} "
                f"({entry}), which Ceph does not define")
        for name in by_value.get(bit, []):
            if name in NOT_FOR_KERNEL:
                problems.append(
                    f"{KERNEL_SUPPORTED}: the kernel advertises {name} "
                    f"(feature bit {bit}), which it must not: "
                    f"{NOT_FOR_KERNEL[name]}")
    return problems


def run(read_ceph, read_kernel, out=sys.stdout):
    """
    Run the checks. read_ceph and read_kernel take a path relative to the
    source tree and return the file's text. Returns the number of problems.
    """
    total = 0
    for spec in (FEATURES, METRICS):
        ceph_text = read_ceph(spec["ceph"])
        kernel_text = read_kernel(spec["kernel"])
        try:
            ceph = parse_constants(ceph_text, spec["prefix"])
        except HeaderError as e:
            raise HeaderError(f"{spec['ceph']}: {e}") from None
        try:
            kernel = parse_constants(kernel_text, spec["prefix"])
        except HeaderError as e:
            raise HeaderError(f"{spec['kernel']}: {e}") from None
        for path, found in ((spec["ceph"], ceph), (spec["kernel"], kernel)):
            if not found:
                raise HeaderError(f"{path}: no {spec['prefix']}* definitions found")

        problems = compare(spec, ceph, kernel)
        if spec is FEATURES:
            try:
                supported = parse_supported(kernel_text, kernel)
            except HeaderError as e:
                raise HeaderError(f"{spec['kernel']}: {e}") from None
            problems += check_supported(ceph, supported)

        compared = len([n for n in kernel if not n.endswith("_MAX")])
        ceph_only = sorted((v, n) for n, v in ceph.items()
                           if n not in kernel and not n.endswith("_MAX"))
        print(f"{spec['what']}s: {spec['kernel']} (kernel) against "
              f"{spec['ceph']} (Ceph)", file=out)
        print(f"  {compared} kernel names compared, {len(problems)} "
              f"problem{'s' if len(problems) != 1 else ''}", file=out)
        for p in problems:
            print(f"  MISMATCH: {p}", file=out)
        if ceph_only:
            print("  only in Ceph (not an error): " +
                  ", ".join(f"{n}={v}" for v, n in ceph_only), file=out)
        total += len(problems)
    return total


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Check that the kernel CephFS client numbers the CephFS "
                    "feature bits and client metric types as Ceph does.")
    parser.add_argument(
        "--ceph", metavar="DIR", type=Path,
        default=Path(__file__).resolve().parents[2],
        help="Ceph source tree (default: the tree this script is in)")
    parser.add_argument(
        "--kernel", metavar="DIR", type=Path,
        help="kernel source tree to read the kernel headers from")
    parser.add_argument(
        "--kernel-url", metavar="URL", default=KERNEL_URL,
        help="where to fetch the kernel headers from when --kernel is not "
             "given: the URL of the top of a kernel tree (default: %(default)s)")
    args = parser.parse_args(argv)

    def read_ceph(path):
        return (args.ceph / path).read_text()

    def read_kernel(path):
        if args.kernel:
            return (args.kernel / path).read_text()
        url = args.kernel_url.rstrip("/") + "/" + path
        with urllib.request.urlopen(url, timeout=60) as r:
            return r.read().decode()

    try:
        problems = run(read_ceph, read_kernel)
    except (HeaderError, OSError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    if problems:
        print("\nThe kernel and Ceph must agree on these numbers. Ceph "
              "allocates them: a new\nbit or metric type goes into the Ceph "
              "header first, then into the kernel\nwith the same name and "
              "number.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
