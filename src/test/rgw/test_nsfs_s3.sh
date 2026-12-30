#!/bin/bash
#
# test_nsfs_s3.sh — integration test for nsfs hierarchical path mapping
#
# Runs against a vstart.sh cluster with --rgw_store nsfs.
# Self-contained: starts/stops the cluster, uses inline credentials.
#
# Usage:
#   cd <build-dir>
#   ../src/test/rgw/test_nsfs_s3.sh [--no-start] [--no-stop]
#
# Options:
#   --no-start   assume cluster is already running (skip vstart)
#   --no-stop    leave cluster running after tests (for debugging)
#
# Environment (all optional; detected when unset):
#   NSFS_ROOT    the gateway's data root (rgw_nsfs_base_path).  Otherwise asked from the running
#                gateway's admin socket, then read from ceph.conf, then vstart.sh's default.
#   CEPH_CONF    the config file to read it from (default: <build-dir>/ceph.conf)
#
# With rgw_nsfs_impersonate the gateway writes as the bucket owner's identity, whose directories
# this user may not be able to enter.  The on-disk checks and the sideloaded files then run as the
# uid and gid that own the bucket directory ("sudo -n setpriv", which needs no passwd or group
# entry for them).  These are skipped, and counted as skipped:  the checks that need the aws CLI
# when it is not installed, and sideloading when the gateway runs with
# rgw_nsfs_exclusive_access=true (asked through its admin socket), which rules out other writers.

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRC_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
BUILD_DIR="$(pwd)"

# well-known vstart test credentials
ACCESS_KEY="0555b35654ad1656d804"
SECRET_KEY="h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q=="
HOST="localhost"
PORT="8000"

DO_START=1
DO_STOP=1
VERBOSE=0

for arg in "$@"; do
  case "$arg" in
    --no-start) DO_START=0 ;;
    --no-stop)  DO_STOP=0 ;;
    --verbose)  VERBOSE=1 ;;
  esac
done

S3CFG=$(mktemp /tmp/nsfs-test-s3cfg.XXXXXX)
PASS=0
FAIL=0
TESTS=0
SKIPPED=0
FS_AS=()   # set after the bucket is created, when its directory belongs to another uid
HAVE_AWS=1
command -v aws > /dev/null 2>&1 || HAVE_AWS=0

stop_rgw() {
  local pidfile="$BUILD_DIR/out/radosgw.${PORT}.pid"
  if [ -f "$pidfile" ]; then
    kill $(cat "$pidfile") 2>/dev/null || true
    rm -f "$pidfile"
    sleep 1
  fi
}

cleanup() {
  rm -f "$S3CFG"
  if [ "$DO_STOP" -eq 1 ] && [ "$DO_START" -eq 1 ]; then
    stop_rgw
  fi
}
trap cleanup EXIT

cat > "$S3CFG" <<EOF
[default]
access_key = $ACCESS_KEY
secret_key = $SECRET_KEY
host_base = $HOST:$PORT
host_bucket = $HOST:$PORT/%(bucket)
use_https = False
signature_v2 = True
EOF

s3() {
  [ "$VERBOSE" -eq 1 ] && echo "  + s3cmd $*" >&2
  s3cmd -c "$S3CFG" "$@"
}

export AWS_ACCESS_KEY_ID="$ACCESS_KEY"
export AWS_SECRET_ACCESS_KEY="$SECRET_KEY"
export AWS_DEFAULT_REGION="us-east-1"
AWS_ENDPOINT="http://$HOST:$PORT"

awsapi() {
  [ "$VERBOSE" -eq 1 ] && echo "  + aws $*" >&2
  if [ "$VERBOSE" -eq 1 ]; then
    aws --endpoint-url "$AWS_ENDPOINT" "$@"
  else
    aws --endpoint-url "$AWS_ENDPOINT" "$@" 2>/dev/null
  fi
}

log() {
  echo "=== $*"
}

# fs <command...>: run a command on the data root, as the bucket owner's identity when that
# differs from this user (see the header)
fs() {
  if [ ${#FS_AS[@]} -gt 0 ]; then
    "${FS_AS[@]}" "$@"
  else
    "$@"
  fi
}

skip() {
  SKIPPED=$((SKIPPED + $1))
  echo "  SKIP ($1 checks): $2"
}

# gw_config <option>: the running gateway's value of a config option, asked through its admin
# socket;  empty when there is no socket to ask
GW_ASOK="$BUILD_DIR/out/radosgw.${PORT}.asok"
gw_config() {
  local out=""
  if [ -S "$GW_ASOK" ] && [ -x "$BUILD_DIR/bin/ceph" ]; then
    out=$("$BUILD_DIR/bin/ceph" --admin-daemon "$GW_ASOK" config get "$1" 2>/dev/null ||
          sudo -n "$BUILD_DIR/bin/ceph" --admin-daemon "$GW_ASOK" config get "$1" 2>/dev/null) || true
  fi
  echo "$out" | sed -n "s/.*\"$1\": *\"\(.*\)\".*/\1/p"
}

# sets NSFS_ROOT, the data root the gateway under test uses, and NSFS_ROOT_FROM, where it came
# from;  see the header for the order
detect_nsfs_root() {
  if [ -n "$NSFS_ROOT" ]; then
    NSFS_ROOT_FROM="the environment"
    return
  fi
  local v
  v=$(gw_config rgw_nsfs_base_path)
  if [ -n "$v" ]; then
    NSFS_ROOT=$v NSFS_ROOT_FROM="the running gateway ($GW_ASOK)"
    return
  fi
  local conf="${CEPH_CONF:-$BUILD_DIR/ceph.conf}"
  if [ -f "$conf" ]; then
    v=$(sed -n 's/^[[:space:]]*rgw[ _]nsfs[ _]base[ _]path[[:space:]]*=[[:space:]]*//p' "$conf" | tail -1)
    if [ -n "$v" ]; then
      NSFS_ROOT=$v NSFS_ROOT_FROM=$conf
      return
    fi
  fi
  NSFS_ROOT="$BUILD_DIR/dev/rgw/nsfs/root" NSFS_ROOT_FROM="the vstart.sh default"
}

check() {
  local desc="$1"
  shift
  TESTS=$((TESTS + 1))
  [ "$VERBOSE" -eq 1 ] && echo "  + check: $*" >&2
  if eval "$@"; then
    PASS=$((PASS + 1))
    # an "if", not "&&":  a false test as the last command would return 1, and set -e would end
    # the script after its first passing check
    if [ "$VERBOSE" -eq 1 ]; then echo "  PASS: $desc"; fi
  else
    FAIL=$((FAIL + 1))
    echo "  FAIL: $desc"
  fi
}

# --- cluster start ---

if [ "$DO_START" -eq 1 ]; then
  log "stopping any existing radosgw"
  stop_rgw

  log "starting vstart cluster with nsfs backend"
  cd "$BUILD_DIR"
  if [ "$VERBOSE" -eq 1 ]; then
    MON=0 OSD=0 MDS=0 MGR=0 RGW=1 \
      "$SRC_DIR/vstart.sh" -n -d --rgw_store nsfs \
      -o 'rgw_nsfs_cache_max_buckets=500' \
      -o 'rgw_multipart_min_part_size=32'
  else
    MON=0 OSD=0 MDS=0 MGR=0 RGW=1 \
      "$SRC_DIR/vstart.sh" -n -d --rgw_store nsfs \
      -o 'rgw_nsfs_cache_max_buckets=500' \
      -o 'rgw_multipart_min_part_size=32' \
      > /dev/null 2>&1
  fi
  sleep 2
fi

# --- environment ---

detect_nsfs_root
log "data root $NSFS_ROOT (from $NSFS_ROOT_FROM)"
[ "$HAVE_AWS" -eq 1 ] || log "aws CLI not found: the checks that need it are skipped"
# under rgw_nsfs_exclusive_access the gateway is the only writer of its tree, so files written
# beside it (sideloading) are outside what it promises to see
EXCLUSIVE=$(gw_config rgw_nsfs_exclusive_access)
[ "$EXCLUSIVE" = true ] && log "rgw_nsfs_exclusive_access=true: the sideloading checks are skipped"

# --- test bucket creation ---

BUCKET="nsfs-test-$$"
log "create bucket $BUCKET"
s3 mb "s3://$BUCKET" > /dev/null
check "bucket dir exists" '[ -d "$NSFS_ROOT/$BUCKET" ]'

# the bucket directory's owner: the identity the gateway writes as
if [ -d "$NSFS_ROOT/$BUCKET" ]; then
  read -r FS_UID FS_GID < <(stat -c '%u %g' "$NSFS_ROOT/$BUCKET")
  if [ "$FS_UID" != "$(id -u)" ] && [ "$(id -u)" != 0 ]; then
    FS_AS=(sudo -n setpriv --reuid="$FS_UID" --regid="$FS_GID" --clear-groups --)
    if ! fs test -x "$NSFS_ROOT/$BUCKET"; then
      echo "error: $NSFS_ROOT/$BUCKET belongs to uid $FS_UID, and \"${FS_AS[*]}\" cannot enter it" >&2
      exit 1
    fi
    log "bucket directory belongs to uid $FS_UID gid $FS_GID: on-disk checks run as that identity"
  fi
fi

# --- test flat object PUT/GET ---

log "flat object PUT/GET"
echo "flat content" > /tmp/nsfs-flat-$$.txt
s3 put /tmp/nsfs-flat-$$.txt "s3://$BUCKET/flat.txt" > /dev/null || true
check "flat file on disk" 'fs test -f "$NSFS_ROOT/$BUCKET/flat.txt"'

s3 get "s3://$BUCKET/flat.txt" /tmp/nsfs-flat-get-$$.txt > /dev/null || true
check "flat GET content matches" 'diff -q /tmp/nsfs-flat-$$.txt /tmp/nsfs-flat-get-$$.txt > /dev/null'

# --- test hierarchical PUT ---

log "hierarchical PUT"
echo "nested content" > /tmp/nsfs-nested-$$.txt
s3 put /tmp/nsfs-nested-$$.txt "s3://$BUCKET/dir1/dir2/file.txt" > /dev/null 2>&1 || true
check "dir1/ exists" 'fs test -d "$NSFS_ROOT/$BUCKET/dir1"'
check "dir1/dir2/ exists" 'fs test -d "$NSFS_ROOT/$BUCKET/dir1/dir2"'
check "dir1/dir2/file.txt on disk" 'fs test -f "$NSFS_ROOT/$BUCKET/dir1/dir2/file.txt"'

# --- test hierarchical GET ---

log "hierarchical GET"
s3 get "s3://$BUCKET/dir1/dir2/file.txt" /tmp/nsfs-nested-get-$$.txt > /dev/null 2>&1 || true
check "hierarchical GET content matches" 'diff -q /tmp/nsfs-nested-$$.txt /tmp/nsfs-nested-get-$$.txt > /dev/null'

# --- test multiple objects in same directory ---

log "sibling objects"
echo "sibling1" > /tmp/nsfs-sib1-$$.txt
echo "sibling2" > /tmp/nsfs-sib2-$$.txt
s3 put /tmp/nsfs-sib1-$$.txt "s3://$BUCKET/shared/a.txt" > /dev/null 2>&1 || true
s3 put /tmp/nsfs-sib2-$$.txt "s3://$BUCKET/shared/b.txt" > /dev/null 2>&1 || true
check "shared/a.txt on disk" 'fs test -f "$NSFS_ROOT/$BUCKET/shared/a.txt"'
check "shared/b.txt on disk" 'fs test -f "$NSFS_ROOT/$BUCKET/shared/b.txt"'

s3 get "s3://$BUCKET/shared/a.txt" /tmp/nsfs-sib1-get-$$.txt > /dev/null 2>&1 || true
s3 get "s3://$BUCKET/shared/b.txt" /tmp/nsfs-sib2-get-$$.txt > /dev/null 2>&1 || true
check "sibling a GET matches" 'diff -q /tmp/nsfs-sib1-$$.txt /tmp/nsfs-sib1-get-$$.txt > /dev/null'
check "sibling b GET matches" 'diff -q /tmp/nsfs-sib2-$$.txt /tmp/nsfs-sib2-get-$$.txt > /dev/null'

# --- test listing ---

log "listing"
LIST_OUT=$(s3 ls "s3://$BUCKET/" 2>/dev/null || true)
check "listing returns something" '[ -n "$LIST_OUT" ]'
check "listing shows flat.txt" 'echo "$LIST_OUT" | grep -q "flat.txt"'
check "listing shows dir1/" 'echo "$LIST_OUT" | grep -q "dir1/"'

LIST_DIR1=$(s3 ls "s3://$BUCKET/dir1/" 2>/dev/null || true)
check "dir1/ listing shows dir2/" 'echo "$LIST_DIR1" | grep -q "dir2/"'

LIST_DIR2=$(s3 ls "s3://$BUCKET/dir1/dir2/" 2>/dev/null || true)
check "dir1/dir2/ listing shows file.txt" 'echo "$LIST_DIR2" | grep -q "file.txt"'

LIST_SHARED=$(s3 ls "s3://$BUCKET/shared/" 2>/dev/null || true)
check "shared/ listing shows a.txt" 'echo "$LIST_SHARED" | grep -q "a.txt"'
check "shared/ listing shows b.txt" 'echo "$LIST_SHARED" | grep -q "b.txt"'

if [ "$VERBOSE" -eq 1 ]; then
  echo "  bucket listing:"
  echo "$LIST_OUT" | sed 's/^/    /'
  echo "  dir1/ listing:"
  echo "$LIST_DIR1" | sed 's/^/    /'
  echo "  shared/ listing:"
  echo "$LIST_SHARED" | sed 's/^/    /'
fi

# --- test DELETE with directory cleanup ---

log "hierarchical DELETE"
s3 del "s3://$BUCKET/dir1/dir2/file.txt" > /dev/null 2>&1 || true
check "file.txt removed from disk" '! fs test -f "$NSFS_ROOT/$BUCKET/dir1/dir2/file.txt"'
check "dir2/ cleaned up" '! fs test -d "$NSFS_ROOT/$BUCKET/dir1/dir2"'
check "dir1/ cleaned up" '! fs test -d "$NSFS_ROOT/$BUCKET/dir1"'

log "DELETE preserves neighbors"
check "shared/ still exists" 'fs test -d "$NSFS_ROOT/$BUCKET/shared"'
s3 del "s3://$BUCKET/shared/a.txt" > /dev/null 2>&1 || true
check "a.txt removed" '! fs test -f "$NSFS_ROOT/$BUCKET/shared/a.txt"'
check "shared/ preserved (b.txt remains)" 'fs test -d "$NSFS_ROOT/$BUCKET/shared"'
check "b.txt still exists" 'fs test -f "$NSFS_ROOT/$BUCKET/shared/b.txt"'

# --- test hierarchical copy ---

log "hierarchical copy"
s3 cp "s3://$BUCKET/flat.txt" "s3://$BUCKET/cp/nested/copy.txt" > /dev/null 2>&1 || true
check "cp/nested/copy.txt on disk" 'fs test -f "$NSFS_ROOT/$BUCKET/cp/nested/copy.txt"'
check "cp/ dir exists" 'fs test -d "$NSFS_ROOT/$BUCKET/cp"'
check "cp/nested/ dir exists" 'fs test -d "$NSFS_ROOT/$BUCKET/cp/nested"'

s3 get "s3://$BUCKET/cp/nested/copy.txt" /tmp/nsfs-copy-get-$$.txt > /dev/null 2>&1 || true
check "copy GET content matches original" 'diff -q /tmp/nsfs-flat-$$.txt /tmp/nsfs-copy-get-$$.txt > /dev/null'
rm -f /tmp/nsfs-copy-get-$$.txt

check "original flat.txt still exists" 'fs test -f "$NSFS_ROOT/$BUCKET/flat.txt"'

# --- test sideloaded files ---

log "sideloaded file GET/LIST"
if [ "$EXCLUSIVE" = true ]; then
  skip 9 "sideloading (rgw_nsfs_exclusive_access=true: the gateway is the only writer of its tree)"
else
  echo "sideloaded content" | fs tee "$NSFS_ROOT/$BUCKET/external.txt" > /dev/null
  fs mkdir -p "$NSFS_ROOT/$BUCKET/extdir"
  echo "nested sideload" | fs tee "$NSFS_ROOT/$BUCKET/extdir/nested.txt" > /dev/null

  s3 get "s3://$BUCKET/external.txt" /tmp/nsfs-sideload-$$.txt > /dev/null 2>&1 || true
  check "sideloaded GET succeeds" '[ -f /tmp/nsfs-sideload-$$.txt ]'
  check "sideloaded content matches" 'echo "sideloaded content" | diff -q - /tmp/nsfs-sideload-$$.txt > /dev/null'

  s3 get "s3://$BUCKET/extdir/nested.txt" /tmp/nsfs-sideload-nested-$$.txt > /dev/null 2>&1 || true
  check "nested sideloaded GET succeeds" '[ -f /tmp/nsfs-sideload-nested-$$.txt ]'
  check "nested sideloaded content matches" 'echo "nested sideload" | diff -q - /tmp/nsfs-sideload-nested-$$.txt > /dev/null'

  SIDELOAD_LIST=$(s3 ls "s3://$BUCKET/" 2>/dev/null || true)
  check "sideloaded file in listing" 'echo "$SIDELOAD_LIST" | grep -q "external.txt"'
  check "sideloaded dir in listing" 'echo "$SIDELOAD_LIST" | grep -q "extdir/"'

  if [ "$HAVE_AWS" -eq 1 ]; then
    SIDELOAD_HEADERS=$(awsapi s3api head-object --bucket "$BUCKET" --key "external.txt" 2>/dev/null || true)
    check "sideloaded HEAD has ETag" 'echo "$SIDELOAD_HEADERS" | grep -q "ETag"'
    check "sideloaded ETag contains dash" 'echo "$SIDELOAD_HEADERS" | grep "ETag" | grep -q "\-"'
    check "sideloaded HEAD has ContentType" 'echo "$SIDELOAD_HEADERS" | grep -q "ContentType"'
  else
    skip 3 "sideloaded HEAD (aws CLI not found)"
  fi

  rm -f /tmp/nsfs-sideload-$$.txt /tmp/nsfs-sideload-nested-$$.txt
fi

# --- test directory objects (keys ending in /) ---

log "directory objects"
if [ "$HAVE_AWS" -eq 0 ]; then
  # s3cmd appends the source file's name to a destination key that ends in "/"
  skip 7 "directory objects (aws CLI not found;  s3cmd cannot write a key that ends in /)"
else
  echo "folder body" > /tmp/nsfs-dirobj-$$.txt
  awsapi s3api put-object --bucket "$BUCKET" --key "myfolder/" --body /tmp/nsfs-dirobj-$$.txt > /dev/null || true
  check ".folder sentinel on disk" 'fs test -f "$NSFS_ROOT/$BUCKET/myfolder/.folder"'
  check "myfolder/ is a directory" 'fs test -d "$NSFS_ROOT/$BUCKET/myfolder"'

  awsapi s3api get-object --bucket "$BUCKET" --key "myfolder/" /tmp/nsfs-dirobj-get-$$.txt > /dev/null || true
  check "directory object GET succeeds" '[ -f /tmp/nsfs-dirobj-get-$$.txt ]'
  check "directory object content matches" 'diff -q /tmp/nsfs-dirobj-$$.txt /tmp/nsfs-dirobj-get-$$.txt > /dev/null'

  DIROBJ_LIST=$(s3 ls "s3://$BUCKET/" 2>/dev/null || true)
  check "directory object in listing" 'echo "$DIROBJ_LIST" | grep -q "myfolder/"'

  awsapi s3api delete-object --bucket "$BUCKET" --key "myfolder/" > /dev/null || true
  check ".folder removed after delete" '! fs test -f "$NSFS_ROOT/$BUCKET/myfolder/.folder"'
  check "empty dir cleaned up" '! fs test -d "$NSFS_ROOT/$BUCKET/myfolder"'

  rm -f /tmp/nsfs-dirobj-$$.txt /tmp/nsfs-dirobj-get-$$.txt
fi

# --- test multipart upload via aws s3api ---

log "multipart upload (aws s3api)"

if [ "$HAVE_AWS" -eq 0 ]; then
  skip 10 "multipart upload (aws CLI not found)"
else
  MP_KEY="mp/large.bin"
  UPLOAD_ID=$(awsapi s3api create-multipart-upload \
    --bucket "$BUCKET" --key "$MP_KEY" \
    --query 'UploadId' --output text || true)
  check "create-multipart-upload returns upload_id" '[ -n "$UPLOAD_ID" ] && [ "$UPLOAD_ID" != "None" ]'

  # create 3 x 1MB parts
  PARTS_JSON="["
  for i in 1 2 3; do
    dd if=/dev/urandom of="/tmp/nsfs-part-$$-$i.bin" bs=1M count=1 2>/dev/null
    ETAG=$(awsapi s3api upload-part \
      --bucket "$BUCKET" --key "$MP_KEY" \
      --upload-id "$UPLOAD_ID" --part-number "$i" \
      --body "/tmp/nsfs-part-$$-$i.bin" \
      --query 'ETag' --output text || true)
    check "upload-part $i returns etag" '[ -n "$ETAG" ] && [ "$ETAG" != "None" ]'
    [ "$i" -gt 1 ] && PARTS_JSON="$PARTS_JSON,"
    PARTS_JSON="$PARTS_JSON{\"ETag\":$ETAG,\"PartNumber\":$i}"
  done
  PARTS_JSON="$PARTS_JSON]"

  COMPLETE_OUT=$(awsapi s3api complete-multipart-upload \
    --bucket "$BUCKET" --key "$MP_KEY" \
    --upload-id "$UPLOAD_ID" \
    --multipart-upload "{\"Parts\":$PARTS_JSON}" || true)
  check "complete-multipart-upload succeeds" '[ -n "$COMPLETE_OUT" ]'

  check "multipart object is regular file" 'fs test -f "$NSFS_ROOT/$BUCKET/mp/large.bin"'
  check "multipart object is NOT a directory" '! fs test -d "$NSFS_ROOT/$BUCKET/mp/large.bin"'
  check "mp/ dir exists" 'fs test -d "$NSFS_ROOT/$BUCKET/mp"'

  # verify content: concatenate parts and compare
  cat /tmp/nsfs-part-$$-1.bin /tmp/nsfs-part-$$-2.bin /tmp/nsfs-part-$$-3.bin \
    > /tmp/nsfs-mp-expected-$$.bin
  awsapi s3api get-object --bucket "$BUCKET" --key "$MP_KEY" \
    /tmp/nsfs-mp-got-$$.bin > /dev/null || true
  check "multipart GET content matches" \
    'diff -q /tmp/nsfs-mp-expected-$$.bin /tmp/nsfs-mp-got-$$.bin > /dev/null'

  # no staging dirs left
  STAGING=$(fs find "$NSFS_ROOT/$BUCKET" -maxdepth 1 -name '.multipart_*' 2>/dev/null)
  check "no leftover staging dirs" '[ -z "$STAGING" ]'

  rm -f /tmp/nsfs-part-$$-*.bin /tmp/nsfs-mp-expected-$$.bin /tmp/nsfs-mp-got-$$.bin
fi

# --- verify xattr naming on disk ---

log "xattr naming verification"
XATTRS=$(fs getfattr -d -m '.*' "$NSFS_ROOT/$BUCKET/flat.txt" 2>/dev/null || true)
check "xattr uses user.nsfs: prefix" 'echo "$XATTRS" | grep -q "user.nsfs:"'
# Two decisions in the base, which these checks hold the driver to:
# - The owner is read from the ACL, user.nsfs:rgw.acl, as rados does
#   (4cf95b856d3).  The owner xattr it replaced held only a user, so an
#   object owned by an account crashed the gateway.
# - A staging directory is told by its .multipart_ name (d5d4d648870).
#   The object_type xattr it replaced cost an open and an xattr read per
#   directory entry, recorded what the name already says, and could not
#   work on a NooBaa-format tree.  A key with a reserved component is
#   refused (c5d486eb1e3), so no key passes for a staging directory.
# So neither the owner nor the object_type xattr is written.
check "xattr has user.nsfs:rgw.acl (the owner)" 'echo "$XATTRS" | grep -q "^user.nsfs:rgw.acl="'
check "no user.nsfs:owner or user.nsfs:object_type" '! echo "$XATTRS" | grep -q -E "^user.nsfs:(owner|object_type)(=|$)"'
check "xattr has user.nsfs:rgw.etag" 'echo "$XATTRS" | grep -q "user.nsfs:rgw.etag"'
check "no old user.X-RGW- prefix" '! echo "$XATTRS" | grep -q "user.X-RGW-"'

if [ "$VERBOSE" -eq 1 ]; then
  echo "  xattrs on flat.txt:"
  echo "$XATTRS" | sed 's/^/    /'
fi

# --- delete markers ---

log "delete markers"
if [ "$HAVE_AWS" -eq 0 ]; then
  skip 8 "delete markers (aws CLI not found)"
else
  VB="$BUCKET-versions"
  # refused <status> <s3api arguments...>:  the call fails, and with this HTTP status.  It is
  # read from the debug log:  some aws versions cannot parse an error without a message
  refused() {
    local status="$1" out
    shift
    if out=$(aws --debug --endpoint-url "$AWS_ENDPOINT" s3api "$@" 2>&1); then return 1; fi
    grep -qE "\"[A-Z]+ [^\"]* HTTP/1.1\" $status " <<< "$out"
  }
  vobj() {
    awsapi s3api "$1" --bucket "$VB" --key obj --output text --query VersionId "${@:2}" || true
  }
  awsapi s3api create-bucket --bucket "$VB" > /dev/null || true
  awsapi s3api put-bucket-versioning --bucket "$VB" --versioning-configuration Status=Enabled || true
  V1=$(vobj put-object)
  MARKER=$(vobj delete-object)
  V2=$(vobj put-object)
  vobj delete-object --version-id "$V2" > /dev/null
  # the newest version that is left is the marker
  check "HEAD of a deleted object is 404" 'refused 404 head-object --bucket "$VB" --key obj'
  check "GET of a deleted object is 404" 'refused 404 get-object --bucket "$VB" --key obj /dev/null'
  check "copy of a deleted object is 404" 'refused 404 copy-object --bucket "$VB" --key copy --copy-source "$VB/obj"'
  check "HEAD of the delete marker is 405" 'refused 405 head-object --bucket "$VB" --key obj --version-id "$MARKER"'
  check "GET of the delete marker is 405" 'refused 405 get-object --bucket "$VB" --key obj --version-id "$MARKER" /dev/null'
  check "copy of the delete marker is 400" 'refused 400 copy-object --bucket "$VB" --key copy --copy-source "$VB/obj?versionId=$MARKER"'
  check "the older version can be read" '[ "$(vobj head-object --version-id "$V1")" = "$V1" ]'
  vobj delete-object --version-id "$MARKER" > /dev/null
  check "deleting the marker brings the object back" '[ "$(vobj head-object)" = "$V1" ]'
  vobj delete-object --version-id "$V1" > /dev/null
  awsapi s3api delete-bucket --bucket "$VB" || true
fi

# --- filesystem layout dump ---

if [ "$VERBOSE" -eq 1 ]; then
  log "filesystem layout"
  fs find "$NSFS_ROOT/$BUCKET" | sed "s|$NSFS_ROOT/||" | sort | sed 's/^/    /'
fi

# --- cleanup temp files ---

rm -f /tmp/nsfs-flat-$$.txt /tmp/nsfs-flat-get-$$.txt
rm -f /tmp/nsfs-nested-$$.txt /tmp/nsfs-nested-get-$$.txt
rm -f /tmp/nsfs-sib1-$$.txt /tmp/nsfs-sib1-get-$$.txt
rm -f /tmp/nsfs-sib2-$$.txt /tmp/nsfs-sib2-get-$$.txt

# --- summary ---

echo ""
echo "=== $TESTS tests: $PASS passed, $FAIL failed, $SKIPPED skipped"
[ "$FAIL" -eq 0 ] && exit 0 || exit 1
