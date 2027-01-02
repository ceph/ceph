#!/bin/bash
# Exit-code tests for radosgw-admin bilog commands
#
# Usage:
#   ./test-bilog-exit-codes.sh
#   RGW_ADMIN=/path/to/radosgw-admin ./test-bilog-exit-codes.sh
#   CEPH_CONF=/path/to/ceph.conf ./test-bilog-exit-codes.sh
#
# Run from the build directory:
#   cd /path/to/ceph/build && bash ../src/test/rgw/radosgw-admin/test-bilog-exit-codes.sh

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

_run() { "$RGW_ADMIN" --no-mon-config "$@"; }

cluster_running() { pgrep -x radosgw > /dev/null 2>&1; }

check() {
  local desc="$1" expected_exit="$2"
  shift 2
  local tmpfile; tmpfile=$(mktemp)
  _run "$@" >"$tmpfile" 2>&1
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

check_cluster() {
  local desc="$1" expected_exit="$2"
  shift 2
  shift  # skip --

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

# ============================================================
echo "=== bilog (bare / parse) ==="
# ============================================================

check "bilog bare" 1 bilog
check "bilog unknown subcommand" 1 bilog banana
# Without a cluster, init can fail before the handler runs (exit 5); with a
# cluster the handler rejects a missing --bucket with EINVAL (exit 22).
check_cluster "bilog list: missing bucket" 22 -- bilog list
check_cluster "bilog trim: missing bucket" 22 -- bilog trim
check_cluster "bilog status: missing bucket" 22 -- bilog status
check "bilog list: --shard-id non-integer" 22 bilog list --bucket b --shard-id abc
check "bilog list: --gen non-integer" 22 bilog list --bucket b --gen abc

# ============================================================
echo ""
echo "=== bilog integration (cluster + bucket) ==="
# ============================================================

_test_bucket="${BILOG_TEST_BUCKET:-}"
_test_uid="bilog_exit_test_user"
_test_display="Bilog Exit Test User"
_have_bucket=0

if [ -z "$_test_bucket" ] && cluster_running; then
  "$RGW_ADMIN" user create --uid "$_test_uid" --display-name "$_test_display" \
    >/dev/null 2>&1 || true
  if command -v aws >/dev/null 2>&1; then
    _access_key=$("$RGW_ADMIN" user info --uid "$_test_uid" 2>/dev/null | \
      python3 -c "import sys,json; d=json.load(sys.stdin); print(d['keys'][0]['access_key'])" 2>/dev/null)
    _secret_key=$("$RGW_ADMIN" user info --uid "$_test_uid" 2>/dev/null | \
      python3 -c "import sys,json; d=json.load(sys.stdin); print(d['keys'][0]['secret_key'])" 2>/dev/null)
    _rgw_endpoint="${RGW_ENDPOINT:-http://localhost:8000}"
    export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-default}"
    _test_bucket="bilog-exit-test"
    if [ -n "$_access_key" ] && [ -n "$_secret_key" ]; then
      if AWS_ACCESS_KEY_ID="$_access_key" \
        AWS_SECRET_ACCESS_KEY="$_secret_key" \
        aws --endpoint-url "$_rgw_endpoint" \
          s3 mb "s3://$_test_bucket" >/dev/null 2>&1; then
        _have_bucket=1
      fi
    fi
  fi
elif [ -n "$_test_bucket" ] && cluster_running; then
  _have_bucket=1
fi

_log_gen0_num_shards() {
  "$RGW_ADMIN" bucket layout --bucket "$_test_bucket" --format json 2>/dev/null | \
    python3 -c '
import json, sys
d = json.load(sys.stdin)
for log in d.get("layout", {}).get("logs", []):
    if log.get("gen") != 0:
        continue
    lay = log.get("layout", {})
    in_index = lay.get("in_index")
    if in_index is not None:
        print(in_index["layout"]["num_shards"])
        sys.exit(0)
sys.exit(1)
'
}

if [ "$_have_bucket" = "1" ]; then
  if _num_shards=$(_log_gen0_num_shards); then
    _last_shard=$((_num_shards - 1))
    _oob_shard=$_num_shards
    check_cluster "bilog list: gen=0 valid shard" 0 -- bilog list --bucket "$_test_bucket" --gen 0 --shard-id "$_last_shard" --max-entries 1
    check_cluster "bilog list: gen=0 shard_id == num_shards" 22 -- bilog list --bucket "$_test_bucket" --gen 0 --shard-id "$_oob_shard"
    check_cluster "bilog status: gen=0 shard_id == num_shards" 22 -- bilog status --bucket "$_test_bucket" --gen 0 --shard-id "$_oob_shard"
    check_cluster "bilog trim: gen=0 shard_id == num_shards" 22 -- bilog trim --bucket "$_test_bucket" --gen 0 --shard-id "$_oob_shard" --end-marker "" --yes-i-really-mean-it
  else
    echo "SKIP [bilog shard bounds]: could not read log gen=0 num_shards from bucket layout"
    SKIP=$((SKIP+4))
  fi
else
  echo "SKIP [bilog integration]: no cluster or test bucket (set BILOG_TEST_BUCKET or run with aws + radosgw)"
  SKIP=$((SKIP+4))
fi

if [ "$_have_bucket" = "1" ] && [ "${BILOG_TEST_BUCKET:-}" != "$_test_bucket" ]; then
  "$RGW_ADMIN" bucket rm --bucket "$_test_bucket" --purge-objects >/dev/null 2>&1 || true
  "$RGW_ADMIN" user rm --uid "$_test_uid" --purge-data >/dev/null 2>&1 || true
fi

# ============================================================
echo ""
echo "========================================"
echo "Results: $PASS passed, $FAIL failed, $SKIP skipped"
echo "========================================"
[ "$FAIL" -eq 0 ] && exit 0 || exit 1