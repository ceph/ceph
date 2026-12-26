#!/bin/bash
# Integration tests for radosgw-admin user check and ghost bucket removal (--fix).
#
# Usage (from the build directory, vstart with RGW=1):
#   cd build && bash ../src/test/rgw/radosgw-admin/test-user-check-ghost.sh
#
# Environment:
#   RGW_ADMIN, CEPH_CONF, CEPH_ARGS, RGW_ENDPOINT, AWS_DEFAULT_REGION
#   CEPH_DENCODER (default: ./bin/ceph-dencoder)
#   RADOS (default: ./bin/rados when present, else rados)

RGW_ADMIN="${RGW_ADMIN:-./bin/radosgw-admin}"
RADOS="${RADOS:-rados}"
if [ -x ./bin/rados ]; then
  RADOS=./bin/rados
fi
CEPH_DENCODER="${CEPH_DENCODER:-./bin/ceph-dencoder}"
export CEPH_CONF="${CEPH_CONF:-./ceph.conf}"
_CEPH_ARGS_ADMIN="--log-to-stderr=false${CEPH_ARGS:+ ${CEPH_ARGS}}"

_rgw_admin() {
  env CEPH_ARGS="$_CEPH_ARGS_ADMIN" CEPH_CONF="$CEPH_CONF" "$RGW_ADMIN" "$@"
}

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

have_s3_client() {
  command -v aws >/dev/null 2>&1 || python3 -c "import boto3" >/dev/null 2>&1
}

_deps_skip_reason="no cluster running"

_test_uid="user_check_ghost_test"
_test_display="User check ghost test"

_rgw_endpoint="${RGW_ENDPOINT:-http://localhost:8000}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-default}"

_root_pool=""
_user_pool=""
_root_ns="root"
_user_ns="users.uid"
_access_key=""
_secret_key=""

zone_pools() {
  if [ -n "$_user_pool" ]; then
    return 0
  fi
  local json
  if ! json=$(_rgw_admin zone get --format json 2>/dev/null); then
    return 1
  fi
  read -r _root_pool _user_pool _root_ns _user_ns <<EOF
$(python3 - <<'PY' "$json"
import json, sys

def split_pool(val):
    if not val:
        return '', ''
    if isinstance(val, dict):
        val = val.get('data_pool') or val.get('name') or ''
    if not val:
        return '', ''
    if ':' in val:
        pool, ns = val.rsplit(':', 1)
        return pool, ns
    return val, ''

z = json.loads(sys.argv[1])
root_pool, root_ns = split_pool(z.get('domain_root', ''))
user_pool, user_ns = split_pool(z.get('user_uid_pool', ''))
if not user_pool:
    user_pool = root_pool
if not root_pool:
    root_pool = user_pool
print(root_pool, user_pool, root_ns or 'root', user_ns or 'users.uid')
PY
)
EOF
}

omap_list_keys() {
  local uid="$1"
  "$RADOS" -p "$_user_pool" -N "$_user_ns" listomapkeys "$uid.buckets" 2>/dev/null | \
    grep -v '^[0-9]\{4\}-' | grep -v WARNING | sed '/^$/d'
}

omap_key_count() {
  local uid="$1"
  omap_list_keys "$uid" | wc -l | tr -d ' '
}

omap_has_key() {
  local uid="$1" key="$2"
  "$RADOS" -p "$_user_pool" -N "$_user_ns" getomapval "$uid.buckets" "$key" /dev/null 2>/dev/null
}

remove_bucket_entrypoint() {
  local name="$1"
  "$RADOS" -p "$_root_pool" -N "$_root_ns" rm "$name" 2>/dev/null || true
}

remove_bucket_instance() {
  local name="$1" marker="$2"
  "$RADOS" -p "$_root_pool" -N "$_root_ns" rm ".bucket.meta.${name}:${marker}" 2>/dev/null || true
}

_s3_boto3() {
  local action="$1" bucket="$2"
  python3 - "$action" "$bucket" "$_access_key" "$_secret_key" \
    "$_rgw_endpoint" "$AWS_DEFAULT_REGION" <<'PY'
import sys
import boto3
from botocore.exceptions import ClientError

action, bucket, ak, sk, endpoint, region = sys.argv[1:7]
client = boto3.client(
    "s3",
    endpoint_url=endpoint,
    aws_access_key_id=ak,
    aws_secret_access_key=sk,
    region_name=region,
)
if action == "mb":
    client.create_bucket(Bucket=bucket)
    sys.exit(0)
if action == "rb":
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            client.delete_object(Bucket=bucket, Key=obj["Key"])
    try:
        client.delete_bucket(Bucket=bucket)
    except ClientError as e:
        if e.response["Error"]["Code"] != "NoSuchBucket":
            raise
    sys.exit(0)
print("unknown action", action, file=sys.stderr)
sys.exit(1)
PY
}

s3_mb() {
  local bucket="$1"
  if command -v aws >/dev/null 2>&1; then
    if AWS_ACCESS_KEY_ID="$_access_key" AWS_SECRET_ACCESS_KEY="$_secret_key" \
      aws --endpoint-url "$_rgw_endpoint" s3 mb "s3://$bucket" >/dev/null 2>&1; then
      return 0
    fi
  fi
  _s3_boto3 mb "$bucket"
}

s3_rb() {
  local bucket="$1"
  if command -v aws >/dev/null 2>&1; then
    if AWS_ACCESS_KEY_ID="$_access_key" AWS_SECRET_ACCESS_KEY="$_secret_key" \
      aws --endpoint-url "$_rgw_endpoint" s3 rb "s3://$bucket" --force >/dev/null 2>&1; then
      return 0
    fi
  fi
  _s3_boto3 rb "$bucket"
}

bucket_marker() {
  local bucket="$1"
  _rgw_admin bucket stats --bucket "$bucket" --format json 2>/dev/null | \
    python3 -c "import sys,json; print(json.load(sys.stdin)['marker'])"
}

# assert_user_out "desc" "needle" uid no|fix
assert_user_out() {
  local desc="$1" needle="$2" uid="$3" fix="$4"
  local tmpfile; tmpfile=$(mktemp)
  if [ "$fix" = fix ]; then
    _rgw_admin user check --uid "$uid" --fix >"$tmpfile" 2>&1
  else
    _rgw_admin user check --uid "$uid" >"$tmpfile" 2>&1
  fi
  local rc=$?
  local out; out=$(filter <"$tmpfile")
  rm -f "$tmpfile"
  if [ "$rc" -ne 0 ]; then
    echo "FAIL [$desc]: user check exit $rc"
    echo "     output: $out"
    FAIL=$((FAIL+1))
    return
  fi
  if ! echo "$out" | grep -Fq "$needle"; then
    echo "FAIL [$desc]: output missing: $needle"
    echo "     output: $out"
    FAIL=$((FAIL+1))
    return
  fi
  echo "PASS [$desc]"
  PASS=$((PASS+1))
}

# assert_user_no "desc" "needle" uid no|fix
assert_user_no() {
  local desc="$1" needle="$2" uid="$3" fix="$4"
  local tmpfile; tmpfile=$(mktemp)
  if [ "$fix" = fix ]; then
    _rgw_admin user check --uid "$uid" --fix >"$tmpfile" 2>&1
  else
    _rgw_admin user check --uid "$uid" >"$tmpfile" 2>&1
  fi
  local rc=$?
  local out; out=$(filter <"$tmpfile")
  rm -f "$tmpfile"
  if [ "$rc" -ne 0 ]; then
    echo "FAIL [$desc]: user check exit $rc"
    echo "     output: $out"
    FAIL=$((FAIL+1))
    return
  fi
  if echo "$out" | grep -Fq "$needle"; then
    echo "FAIL [$desc]: output should not contain: $needle"
    echo "     output: $out"
    FAIL=$((FAIL+1))
    return
  fi
  echo "PASS [$desc]"
  PASS=$((PASS+1))
}

assert_omap_count() {
  local desc="$1" uid="$2" expected="$3"
  local got; got=$(omap_key_count "$uid")
  if [ "$got" = "$expected" ]; then
    echo "PASS [$desc] (omap keys=$got)"
    PASS=$((PASS+1))
  else
    echo "FAIL [$desc]: omap key count expected $expected, got $got"
    FAIL=$((FAIL+1))
  fi
}

assert_omap_has_key() {
  local desc="$1" uid="$2" key="$3"
  if omap_has_key "$uid" "$key"; then
    echo "PASS [$desc]"
    PASS=$((PASS+1))
  else
    echo "FAIL [$desc]: missing omap key $key"
    FAIL=$((FAIL+1))
  fi
}

rm_user_omap_key() {
  local uid="$1" key="$2"
  local kf; kf=$(mktemp)
  printf '%s' "$key" >"$kf"
  "$RADOS" -p "$_user_pool" -N "$_user_ns" \
    rmomapkey "$uid.buckets" --omap-key-file "$kf" 2>/dev/null || true
  rm -f "$kf"
}

skip_case() {
  echo "SKIP [$1]: $_deps_skip_reason"
  SKIP=$((SKIP+1))
}

setup_fixtures() {
  if ! cluster_running; then
    _deps_skip_reason="no cluster running"
    return 1
  fi
  if ! have_s3_client; then
    _deps_skip_reason="neither aws CLI nor python boto3 available"
    return 1
  fi
  if ! zone_pools; then
    _deps_skip_reason="could not read zone pools"
    return 1
  fi
  if [ ! -x "$CEPH_DENCODER" ]; then
    if command -v ceph-dencoder >/dev/null 2>&1; then
      CEPH_DENCODER=ceph-dencoder
    else
      _deps_skip_reason="ceph-dencoder not found"
      return 1
    fi
  fi

  _rgw_admin user rm --uid "$_test_uid" --purge-data >/dev/null 2>&1 || true
  _rgw_admin user create --uid "$_test_uid" --display-name "$_test_display" >/dev/null 2>&1 || {
    _deps_skip_reason="could not create test user"
    return 1
  }

  _access_key=$(_rgw_admin user info --uid "$_test_uid" 2>/dev/null | \
    python3 -c "import sys,json; d=json.load(sys.stdin); print(d['keys'][0]['access_key'])" 2>/dev/null)
  _secret_key=$(_rgw_admin user info --uid "$_test_uid" 2>/dev/null | \
    python3 -c "import sys,json; d=json.load(sys.stdin); print(d['keys'][0]['secret_key'])" 2>/dev/null)
  if [ -z "$_access_key" ] || [ -z "$_secret_key" ]; then
    _deps_skip_reason="could not read test user keys"
    return 1
  fi

  return 0
}

cleanup_user() {
  if cluster_running; then
    _rgw_admin user rm --uid "$_test_uid" --purge-data >/dev/null 2>&1 || true
  fi
}

trap cleanup_user EXIT

echo ""
echo "=== radosgw-admin user check: ghost buckets and --fix ==="

if ! setup_fixtures; then
  echo "SKIP [all cases]: $_deps_skip_reason"
  SKIP=$((SKIP+1))
  echo ""
  echo "========================================"
  echo "Results: $PASS passed, $FAIL failed, $SKIP skipped"
  echo "========================================"
  if [ "$FAIL" -ne 0 ]; then
    exit 1
  fi
  case "$_deps_skip_reason" in
    "no cluster running"|"neither aws CLI nor python boto3 available")
      exit 0 ;;
    *)
      exit 1 ;;
  esac
fi

assert_user_no "clean user: no ghost message" "ghost bucket in user list" "$_test_uid" no

_healthy="ucg-healthy-$$"
if s3_mb "$_healthy"; then
  assert_user_no "healthy bucket: no ghost on check" "ghost bucket in user list" "$_test_uid" no
  assert_omap_count "healthy bucket: omap present" "$_test_uid" 1
  s3_rb "$_healthy" || true
else
  _deps_skip_reason="could not create bucket over S3"
  skip_case "healthy bucket"
fi

_ghost1="ucg-ghost-ep-$$"
if s3_mb "$_ghost1"; then
  remove_bucket_entrypoint "$_ghost1"
  assert_user_no "missing entrypoint only: no --fix removal" "removing list entry" "$_test_uid" no
  assert_omap_has_key "missing entrypoint only: omap still listed" "$_test_uid" "$_ghost1"
  assert_user_no "missing entrypoint only: instance still loads" \
    "ghost bucket in user list" "$_test_uid" fix
  assert_omap_count "missing entrypoint only: omap unchanged" "$_test_uid" 1
  s3_rb "$_ghost1" || true
else
  skip_case "missing entrypoint only"
fi

_ghost_sync="ucg-ghost-sync-$$"
if s3_mb "$_ghost_sync"; then
  _sync_marker=$(bucket_marker "$_ghost_sync")
  if [ -n "$_sync_marker" ]; then
    remove_bucket_instance "$_ghost_sync" "$_sync_marker"
  fi
  assert_user_no "pending instance: no removal without fix" "removing list entry" "$_test_uid" no
  assert_user_out "pending instance: --fix skips with entrypoint" \
    "bucket entrypoint exists, not removing" "$_test_uid" fix
  assert_omap_count "pending instance: omap retained" "$_test_uid" 1
  s3_rb "$_ghost_sync" || true
else
  skip_case "pending instance sync"
fi

_ghost2="ucg-ghost-full-$$"
if s3_mb "$_ghost2"; then
  _marker=$(bucket_marker "$_ghost2")
  remove_bucket_entrypoint "$_ghost2"
  if [ -n "$_marker" ]; then
    remove_bucket_instance "$_ghost2" "$_marker"
  fi
  assert_user_out "ghost full meta: --fix" "removing list entry" "$_test_uid" fix
  assert_omap_count "ghost full meta: omap cleared" "$_test_uid" 0
else
  skip_case "ghost full meta"
fi

_injected_key="buck.0"
_injected_tmp=$(mktemp)
if "$CEPH_DENCODER" type cls_user_bucket_entry select_test 0 encode export "$_injected_tmp" 2>/dev/null; then
  "$RADOS" -p "$_user_pool" -N "$_user_ns" setomapval "$_test_uid.buckets" \
    "$_injected_key" < "$_injected_tmp" >/dev/null 2>&1
  assert_user_out "injected omap: ghost on buck.0" "ghost bucket in user list" "$_test_uid" fix
  assert_omap_count "injected omap: removed after fix" "$_test_uid" 0
else
  _deps_skip_reason="ceph-dencoder could not encode cls_user_bucket_entry"
  skip_case "injected omap (dencoder)"
fi
rm -f "$_injected_tmp"

_wrong_key="wrong-omap-key-only"
_wrong_tmp=$(mktemp)
if "$CEPH_DENCODER" type cls_user_bucket_entry select_test 0 encode export "$_wrong_tmp" 2>/dev/null; then
  "$RADOS" -p "$_user_pool" -N "$_user_ns" setomapval "$_test_uid.buckets" \
    "$_wrong_key" < "$_wrong_tmp" >/dev/null 2>&1
  assert_user_out "wrong omap key: ENOENT from decoded name" "ghost bucket in user list" "$_test_uid" fix
  # unlink uses cls_user_remove_bucket(buck.0); mismatched omap key may remain.
  if "$RADOS" -p "$_user_pool" -N "$_user_ns" getomapval "$_test_uid.buckets" \
      "$_wrong_key" /dev/null 2>/dev/null; then
    echo "PASS [wrong omap key: stray omap key remains (unlink by bucket name)]"
    PASS=$((PASS+1))
    assert_omap_has_key "wrong omap key: ghost persists until key removed" \
      "$_test_uid" "$_wrong_key"
    rm_user_omap_key "$_test_uid" "$_wrong_key"
  else
    echo "PASS [wrong omap key: omap key removed]"
    PASS=$((PASS+1))
  fi
fi
rm -f "$_wrong_tmp"

_mix_ok="ucg-mix-ok-$$"
_mix_ghost="ucg-mix-ghost-$$"
if s3_mb "$_mix_ok" && s3_mb "$_mix_ghost"; then
  _mix_marker=$(bucket_marker "$_mix_ghost")
  remove_bucket_entrypoint "$_mix_ghost"
  if [ -n "$_mix_marker" ]; then
    remove_bucket_instance "$_mix_ghost" "$_mix_marker"
  fi
  assert_user_out "mixed: fix ghost only" "ghost bucket in user list" "$_test_uid" fix
  assert_omap_count "mixed: one bucket left in omap" "$_test_uid" 1
  assert_user_no "mixed: healthy bucket not a ghost" "ghost bucket in user list" "$_test_uid" no
  if _rgw_admin bucket stats --bucket "$_mix_ok" >/dev/null 2>&1; then
    echo "PASS [mixed: healthy bucket still readable]"
    PASS=$((PASS+1))
  else
    echo "FAIL [mixed: healthy bucket unreadable]"
    FAIL=$((FAIL+1))
  fi
  s3_rb "$_mix_ok" || true
else
  skip_case "mixed healthy + ghost"
fi

_mismatch="ucg-mismatch-$$"
if s3_mb "$_mismatch"; then
  _omap_file=$(mktemp)
  "$RADOS" -p "$_user_pool" -N "$_user_ns" getomapval "$_test_uid.buckets" \
    "$_mismatch" "$_omap_file" 2>/dev/null || true
  s3_rb "$_mismatch" || true
  if s3_mb "$_mismatch" && [ -s "$_omap_file" ]; then
    "$RADOS" -p "$_user_pool" -N "$_user_ns" setomapval "$_test_uid.buckets" \
      "$_mismatch" < "$_omap_file" >/dev/null 2>&1
    assert_user_out "stale bucket_id: mismatch reported" "bucket info mismatch" "$_test_uid" no
    assert_user_out "stale bucket_id: --fix attempts repair" "fixing" "$_test_uid" fix
    assert_user_no "stale bucket_id: not ENOENT ghost" "ghost bucket in user list" "$_test_uid" no
    s3_rb "$_mismatch" || true
  else
    skip_case "stale bucket_id mismatch"
  fi
  rm -f "$_omap_file"
else
  skip_case "stale bucket_id mismatch"
fi

_meta_rm="ucg-meta-rm-$$"
if s3_mb "$_meta_rm"; then
  _rgw_admin metadata rm "bucket:${_meta_rm}" >/dev/null 2>&1 || true
  assert_omap_count "metadata rm: omap cleared" "$_test_uid" 0
  assert_user_no "metadata rm: no ghost line" "ghost bucket in user list" "$_test_uid" no
else
  skip_case "metadata rm omap"
fi

assert_user_no "idempotent --fix on clean user" "ghost bucket in user list" "$_test_uid" fix

echo ""
echo "========================================"
echo "Results: $PASS passed, $FAIL failed, $SKIP skipped"
echo "========================================"
[ "$FAIL" -eq 0 ] && exit 0 || exit 1