#!/bin/bash
#
# Ceph - scalable distributed file system
#
# Copyright (C) 2026 Dongdong Tao <dongdong.tao@canonical.com>
#
# This is free software; you can redistribute it and/or
# modify it under the terms of the GNU Lesser General Public
# License version 2.1, as published by the Free Software
# Foundation.  See file COPYING.
#

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CEPH_SRC="$(cd "$SCRIPT_DIR/../../.." && pwd)"

# Output file can be passed as argument, defaults to current directory
OUTPUT_FILE="${1:-./bpf_ceph_exported.h}"
TEMP_FILE="$OUTPUT_FILE.tmp"
trap 'rm -f "$TEMP_FILE"' EXIT

echo "Generating $OUTPUT_FILE from Ceph headers..."

# Start the output file with header
cat > "$TEMP_FILE" << 'EOF'
/* SPDX-License-Identifier: LGPL-2.1 or LGPL-3.0 */
/* Auto-generated from Ceph headers - DO NOT EDIT directly */
/*
 * To regenerate this file, run:
 *   src/tools/CephBPF/gen_bpf_types.sh
 *
 * This file contains BPF-compatible definitions extracted from:
 *   - src/include/rados.h (OSD operations and flags)
 *
 * Sections are marked with BPF-EXPORT-START/END comments in source files.
 * BPF-specific structs and helper definitions remain in
 * bpf_ceph_types.h and are manually maintained.
 */

#ifndef BPF_CEPH_EXPORTED_H
#define BPF_CEPH_EXPORTED_H

EOF

# Function to extract all BPF-EXPORT blocks from a file
# Args: $1 = source file path, $2 = description
extract_bpf_blocks() {
    local source_file="$1"
    local description="$2"
    local relative_path="${source_file#$CEPH_SRC/}"

    if [ ! -f "$source_file" ]; then
        echo "ERROR: File not found: $source_file" >&2
        return 1
    fi

    # Use awk to find and extract all BPF-EXPORT blocks
    awk -v desc="$description" -v relpath="$relative_path" '
        /\/\* BPF-EXPORT-START \*\// {
            if (in_block) {
                printf "ERROR: Nested/unclosed BPF-EXPORT-START in %s:%d\n", relpath, NR > "/dev/stderr"
                bad = 1
                exit 1
            }
            in_block = 1
            block_num++
            content = ""
            next
        }

        /\/\* BPF-EXPORT-END \*\// {
            if (!in_block) {
                printf "ERROR: Unexpected BPF-EXPORT-END in %s:%d\n", relpath, NR > "/dev/stderr"
                bad = 1
                exit 1
            }
            # Print section header
            print "/* ========================================================================"
            if (block_num == 1) {
                printf " * %s (from %s)\n", desc, relpath
            } else {
                printf " * %s - Block %d (from %s)\n", desc, block_num, relpath
            }
            print " * ======================================================================== */"
            print "/* BPF-EXPORT-START */"

            # Print extracted content
            print content

            print "/* BPF-EXPORT-END */"
            print ""
            in_block = 0
            content = ""
            next
        }

        in_block {
            content = content $0 "\n"
        }

        END {
            if (bad) {
                exit 1
            }
            if (in_block) {
                printf "ERROR: Unclosed BPF-EXPORT-START in %s\n", relpath > "/dev/stderr"
                exit 1
            }
            if (block_num == 0) {
                printf "ERROR: No BPF-EXPORT blocks found in %s\n", relpath > "/dev/stderr"
                exit 1
            }
        }
    ' "$source_file" >> "$TEMP_FILE"

    echo "  Extracted BPF-EXPORT blocks from $relative_path"
}

extract_bpf_blocks "$CEPH_SRC/src/include/rados.h" "OSD Definitions"

cat >> "$TEMP_FILE" << 'EOF'
#endif /* BPF_CEPH_EXPORTED_H */
EOF

# Move temp file to output
mv "$TEMP_FILE" "$OUTPUT_FILE"

echo "Successfully generated $OUTPUT_FILE"
