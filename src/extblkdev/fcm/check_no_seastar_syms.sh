#!/bin/sh
# Fail if a Crimson ExtBlkDev plugin references Seastar symbols.
#
# Such a plugin compiles and links happily, then fails to dlopen() at OSD
# mount with an undefined symbol: crimson-osd statically links Seastar and
# holds its symbols as LOCAL, so they are not in .dynsym and can never
# satisfy a plugin's undefined reference. A plugin acquires these references
# merely by including a header that reaches Seastar -- it need not use a
# future itself -- which makes the mistake very easy to reintroduce.
#
# Turning that runtime failure into a build failure is the point of this
# check. Usage: check_no_seastar_syms.sh <plugin.so>
set -eu
so="$1"

if ! command -v nm >/dev/null 2>&1; then
    echo "note: nm not found, skipping Seastar symbol check for $so"
    exit 0
fi

syms=$(nm -D --undefined-only "$so" 2>/dev/null | grep -E '7seastar|seastar::' || true)
if [ -n "$syms" ]; then
    echo "ERROR: $so references Seastar symbols and will fail to dlopen():"
    echo "$syms" | sed 's/^/    /' | head -20
    echo ""
    echo "A Crimson ExtBlkDev plugin must not include any header that reaches"
    echo "Seastar -- notably common/ceph_context.h and osd/osd_types.h."
    echo "Treat CephContext as an opaque handle and register through"
    echo "crimson::common::register_plugin()."
    exit 1
fi
exit 0
