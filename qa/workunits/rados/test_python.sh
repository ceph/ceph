#!/bin/sh -ex

ceph osd pool create rbd
if [ -n "$CRIMSON_COMPAT" ]; then
    # crimson has no cache tiering: the monitor refuses 'osd tier add' for
    # a crimson pool. A -m given by the caller comes later and wins.
    set -- -m 'not tier' "$@"
fi
${PYTHON:-python3} -m pytest -v $(dirname $0)/../../../src/test/pybind/test_rados.py "$@"
exit 0
