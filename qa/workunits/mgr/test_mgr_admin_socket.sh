#!/usr/bin/env bash
set -ex

# Check the output of the admin socket commands served by the active mgr:
# mgr_status and the op tracker dumps of DaemonServer.  'ceph tell mgr'
# reaches the active mgr wherever it runs, and is not itself a tracked op.

function mgr_tell() {
    ceph tell mgr "$@" --format=json
}

mgr_tell mgr_status | jq -e '
    (.mgrmap_epoch | type == "number") and .mgrmap_epoch > 0 and
    .initialized == true and
    (.pending_modules | type == "array")'

# Send a few commands that the mgr itself handles, so the op history has
# entries to dump.
for i in 1 2 3; do
    ceph pg stat
    ceph osd perf
done

mgr_tell dump_ops_in_flight | jq -e '
    (.ops | type == "array") and .num_ops == (.ops | length)'

mgr_tell dump_blocked_ops | jq -e '
    (.ops | type == "array") and
    (.complaint_time | type == "number") and
    .num_blocked_ops == (.ops | length)'

# Only the count, without the list of ops.
mgr_tell dump_blocked_ops_count | jq -e '
    (.num_blocked_ops | type == "number") and (has("ops") | not)'

mgr_tell dump_historic_ops | jq -e '
    (.size | type == "number") and (.duration | type == "number") and
    (.ops | length) > 0 and
    all(.ops[]; has("description") and has("initiated_at") and has("duration"))'

mgr_tell dump_historic_ops_by_duration | jq -e '
    (.ops | length) > 0 and
    ([.ops[].duration] as $d | $d == ($d | sort | reverse))'

# Slow ops are kept apart from the regular history, with their own limits.
mgr_tell dump_historic_slow_ops | jq -e '
    has("num to keep") and has("threshold to keep") and
    (.Ops | type == "array")'

# Filters are client addresses; one that matches no client drops every op.
mgr_tell dump_historic_ops 192.0.2.1:0/1 | jq -e '.ops | length == 0'

echo OK
