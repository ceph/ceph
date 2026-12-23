#!/usr/bin/env bash
#
# rgw-restore-bucket-index must treat object and bucket names as data:
# the restore list holds every version of every object whose name is
# printable ASCII, whatever characters it holds, and a bucket name is
# looked up as it was given.
#
# Needs the aws CLI and jq, which the rgw/tools suite installs, and the
# radosgw the rgw task started (${TESTDIR}/url_file); set RGW_ENDPOINT
# to use another one.

set -e

if [ -z "$RGW_ENDPOINT" ] && [ -f "${TESTDIR}/url_file" ]; then
    RGW_ENDPOINT=$(cat "${TESTDIR}/url_file")
fi
RGW_ENDPOINT=${RGW_ENDPOINT:-http://localhost:8000}

uid=rbi-test-$$
bucket=rbi-test-$$
work=$(mktemp -d)
mkdir "$work/tmp"

cleanup() {
    radosgw-admin bucket rm --bucket="$bucket" --purge-objects >/dev/null 2>&1 || true
    radosgw-admin user rm --uid="$uid" >/dev/null 2>&1 || true
    rm -rf "$work"
}
trap cleanup EXIT

radosgw-admin user create --uid="$uid" --display-name="$uid" >"$work/user.json"
AWS_ACCESS_KEY_ID=$(jq -r '.keys[0].access_key' "$work/user.json")
AWS_SECRET_ACCESS_KEY=$(jq -r '.keys[0].secret_key' "$work/user.json")
export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY

s3api() {
    aws --endpoint-url "$RGW_ENDPOINT" s3api "$@"
}

s3api create-bucket --bucket "$bucket" >/dev/null
s3api put-bucket-versioning --bucket "$bucket" \
      --versioning-configuration Status=Enabled

# characters that are special to awk, sed, regular expressions or the
# shell, and names that end in "_" and another name or begin with "_"
names=(
    'a/{b};c/'
    'c&d;e#f'
    'two words.txt'
    "it's (\$5).txt"
    'photos/cat.jpg'
    'my_cat.jpg'
    'a+b.txt'
    'back\slash.txt'
    '_leading.txt'
    'cat.jpg'
)
for name in "${names[@]}" ;do
    for _ in 1 2 ;do
	s3api put-object --bucket "$bucket" --key "$name" >/dev/null
    done
done

# `rados ls` prints names raw: what follows a TAB reads as the object
# locator, and a newline can add a line of its own to the bucket's listing.
# The script must set those lines aside, four here.
marker=$(radosgw-admin metadata get "bucket:$bucket" | jq -r .data.bucket.marker)
for name in $'g\ttab' $'h\n'"$marker"$'_i\ttab' ;do
    s3api put-object --bucket "$bucket" --key "$name" >/dev/null
done

# -d keeps the restore list; "q" answers the prompt
restore() {
    rm -f "$work"/tmp/*
    echo q | rgw-restore-bucket-index -d -t "$work/tmp" -b "$1" \
	>"$work/out" 2>&1
}

echo "restoring the index of $bucket"
restore "$bucket"
echo "keeping its restore list and output"
cp "$work"/tmp/rgwrbi-object-list-ver.* "$work/list"
cp "$work/out" "$work/out-bucket"

echo "restoring the index of a bucket that does not exist"
restore "$bucket\$x" || true # not $bucket followed by an unset variable

failed=0
if ! grep -q '^ERROR: Unable to read entry-point metadata' "$work/out" ;then
    echo "ERROR: a bucket name holding a '\$' was not looked up as given"
    failed=1
fi
if ! grep -q '^WARNING: skipped 4 line(s) of the listing' "$work/out-bucket" ;then
    echo "ERROR: the script did not report the 4 listing lines it set aside"
    failed=1
fi

echo "comparing the restore list with the bucket's versions"
s3api list-object-versions --bucket "$bucket" |
    jq -r '.Versions[] | select(.Key | test("[\t\n]") | not) | .Key + "\t" + .VersionId' \
    >"$work/versions"
test "$(wc -l <"$work/versions")" -eq $(( 2 * ${#names[@]} ))
while IFS= read -r version ;do
    if ! grep -qxF -- "$version" "$work/list" ;then
	echo "ERROR: the restore list lacks: $version"
	failed=1
    fi
done <"$work/versions"

[ "$failed" -eq 0 ]
echo OK.
