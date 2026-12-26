#!/bin/bash
# Exit-code tests for radosgw-admin bilog autotrim --bucket
#
# Usage:
#   cd /path/to/ceph/build && bash ../src/test/rgw/radosgw-admin/test-bilog-autotrim-bucket.sh
#
# Types:
#   check_cluster() - needs radosgw; SKIPs when not running
#
# Does not run a successful autotrim (mutating). Verifies --bucket resolves
# the bucket before trim and rejects missing buckets.

RGW_ADMIN="${RGW_ADMIN:-./bin/radosgw-admin}"
export CEPH_CONF="${CEPH_CONF:-./ceph.conf}"
export CEPH_ARGS="--log-to-stderr=false${CEPH_ARGS:+ ${CEPH_ARGS}}"
PASS=0
FAIL=0
SKIP=0

filter() {
  grep -v "^[0-9]\{4\}-" | \
  grep -v "^did not load config" | \
  grep -v "^unable to get monitor" | \
  grep -v "^failed to fetch mon config"
}

cluster_running() { pgrep -x radosgw > /dev/null 2>&1; }

check_cluster() {
  local desc="$1" expected_exit="$2"
  shift 2
  shift  # --

  if ! cluster_running; then
    echo "SKIP [$desc]: no cluster running"
    SKIP=$((SKIP+1))
    return
  fi

  local tmpfile; tmpfile=$(mktemp)
  "$RGW_ADMIN" "$@" >"$tmpfile" 2>&1
  local exit_code=$?

  if [ "$exit_code" = "$expected_exit" ]; then
    echo "PASS [$desc]"
    PASS=$((PASS+1))
  else
    echo "FAIL [$desc]: expected exit $expected_exit, got $exit_code"
    echo "     output: $(filter <"$tmpfile")"
    FAIL=$((FAIL+1))
  fi
  rm -f "$tmpfile"
}

# missing bucket: init_bucket fails with ENOENT (exit 2), same as other bilog --bucket cmds
check_cluster "bilog autotrim missing bucket" 2 -- \
  bilog autotrim --bucket=radosgw-admin-bilog-autotrim-no-such-bucket

echo "----------------------------------------"
echo "Passed: $PASS  Failed: $FAIL  Skipped: $SKIP"
[ "$FAIL" -eq 0 ]