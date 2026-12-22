#!/usr/bin/env bash
#
# Watch/notify (linger requests) under a pool migration.  krbd maps an image,
# which registers a watch on its header object; the pool holding that header is
# then migrated four times in a row while rbd resize is run repeatedly.  Each
# resize notifies the kernel's watcher, so the kernel must keep its watch
# registered where the header object is and refresh the mapped device size.
#
# Checks:
#  (1) every migration is accepted by the monitor and finishes: the pool's name
#      ends up on a new pool id each time;
#  (2) a watcher is registered after map and stays registered throughout;
#  (3) every resize done during the migrations, and one done after the last, is
#      seen by the kernel (device size updates);
#  (4) once the migrations are over, the kernel's linger request is aimed at
#      the pool that has the name now, not at a pool that was left behind
#      (there, every ping would be redirected and the watch would not follow
#      the header's PG);
#  (5) the watch never timed out on its OSD (rbd "encountered watch error:
#      -110"), and there is no kernel splat.
#
# Runs on a replicated image and, when USE_EC is set, on an image whose data is
# in an EC pool (header/watch still in the replicated WPOOL).  krbd workunit
# (sudo); teuthology reaps the pools.

set -e
set -o pipefail

WPOOL=${WPOOL:-krbd-wn-pool-$$}        # replicated pool holding the image header + watch
EC_POOL=""                             # optional EC data pool (unique name when requested)
[ "${USE_EC:-0}" = 1 ] && EC_POOL=krbd-wn-ec-$$
IMAGE=${IMAGE:-krbd-wn-$$}
DATA=$(mktemp -d)
DEV=""

cleanup() {
    set +e
    [ -n "$DEV" ] && sudo rbd device unmap -o force "$DEV" 2>/dev/null
    rm -rf "$DATA"
}
trap cleanup EXIT

mountpoint -q /sys/kernel/debug || sudo mount -t debugfs none /sys/kernel/debug 2>/dev/null || true

# Pool migration is experimental: until this is set the monitor refuses
# "osd pool migrate", and nothing below would migrate.
ceph config set global enable_experimental_unrecoverable_data_corrupting_features poolmigration
# It also refuses while clients that cannot follow a migration are admitted.
# The kernel under test can; one that is already connected may not say so in
# its features, hence the second form.
ceph osd set-require-min-compat-client vampire ||
    ceph osd set-require-min-compat-client vampire --yes-i-really-mean-it

watchers() {
    # rbd takes --format (not -f) for json output; always print a number
    rbd status "$WPOOL/$IMAGE" --format json 2>/dev/null |
        python3 -c 'import json,sys
try:    print(len(json.load(sys.stdin).get("watchers", [])))
except Exception: print(0)' 2>/dev/null || echo 0
}
pgnum() {
    ceph osd pool get "$WPOOL" pg_num -f json |
        python3 -c 'import json,sys; print(json.load(sys.stdin)["pg_num"])'
}
pool_id() {     # id of the pool that has this name now
    ceph osd dump -f json | python3 -c '
import json, sys
print(next(p["pool"] for p in json.load(sys.stdin)["pools"] if p["pool_name"] == sys.argv[1]))' "$1"
}
migrating() {   # true while the pool of this name is the target of a migration
    ceph osd pool ls detail -f json | python3 -c '
import json, sys
p = next(p for p in json.load(sys.stdin) if p["pool_name"] == sys.argv[1])
sys.exit(0 if p.get("migration_src", -1) not in (None, -1) else 1)' "$1"
}
# migrate_pool <pool> <pg_num>: 0 once the pool has moved to a new pool of that
# many PGs.  The name stays with the data, so a finished migration shows as a
# new pool id under the same name.
migrate_pool() {
    local pool=$1 pg=$2 was now
    was=$(pool_id "$pool")
    ceph osd pool migrate "$pool" "$pg" "$pg" ||
        { echo "FAIL: the monitor refused to migrate $pool to pg_num $pg"; return 1; }
    for _ in $(seq 300); do
        now=$(pool_id "$pool")
        if [ "$now" != "$was" ] && ! migrating "$pool"; then
            echo "migrated $pool to pg_num $pg: pool id $was -> $now"
            return 0
        fi
        sleep 2
    done
    echo "FAIL: the migration of $pool to pg_num $pg did not finish (pool id $was -> $now)"
    return 1
}
linger_pools() {    # the pools the kernel's linger (watch) requests are aimed at
    sudo sh -c 'cat /sys/kernel/debug/ceph/*/osdc' |
        awk -F'\t' '/^LINGER REQUESTS/ {f = 1; next} /^[A-Z][A-Z_ ]*$/ {f = 0}
                    f && $3 ~ /^[0-9]+\./ {split($3, a, "."); print a[1]}' |
        sort -u | tr '\n' ' ' | sed 's/ $//'
}

# --- a replicated pool for the image header (+ watch) ------------------------
ceph osd pool create "$WPOOL" 8 8
ceph osd pool application enable "$WPOOL" rbd
dataopt=""
if [ -n "$EC_POOL" ]; then
    ceph osd erasure-code-profile set "wn-$$" \
        k=2 m=1 crush-failure-domain=osd plugin=jerasure technique=reed_sol_van
    ceph osd pool create "$EC_POOL" erasure "wn-$$"
    ceph osd pool set "$EC_POOL" allow_ec_overwrites true
    dataopt="--data-pool $EC_POOL"
fi

rbd create --size 64 $dataopt "$WPOOL/$IMAGE"
DEV=$(sudo rbd device map "$WPOOL/$IMAGE")

# the kernel registers its header watch shortly after map; give it a moment
for _ in $(seq 30); do [ "$(watchers)" -ge 1 ] && break; sleep 1; done
[ "$(watchers)" -ge 1 ] || { echo "FAIL: no watcher registered after map"; exit 1; }

dev_size() { sudo blockdev --getsize64 "$DEV"; }
resize_seen() {     # <MiB> <when>
    local mb=$1 want=$(($1 * 1024 * 1024)) seen=0
    rbd resize --size "$mb" "$WPOOL/$IMAGE"
    for _ in $(seq 30); do [ "$(dev_size)" = "$want" ] && { seen=1; break; }; sleep 1; done
    if [ "$seen" = 1 ]; then
        echo "resize ${mb}MiB: kernel saw $want ($2)"
    else
        echo "FAIL: kernel missed resize to ${mb}MiB (dev=$(dev_size) want=$want) $2 -- notify lost?"
        fail=1
    fi
    [ "$(watchers)" -ge 1 ] || { echo "FAIL: watcher gone ($2)"; fail=1; }
}

# --- migrate the header's pool in the background, four times ------------------
FIRST_ID=$(pool_id "$WPOOL")
BASE_PG=$(pgnum)
(
    for pg in $((BASE_PG * 4)) $((BASE_PG * 2)) $((BASE_PG * 4)) $BASE_PG; do
        migrate_pool "$WPOOL" "$pg" || exit 1
    done
) &
MIGPID=$!

# --- resize during the migrations; the kernel must see each new size ---------
fail=0
for mb in 128 192 256 320 384 448; do
    resize_seen $mb "during the migrations"
done

if ! wait $MIGPID; then
    echo "FAIL: the pool did not migrate four times"
    fail=1
fi

# --- after the migrations: where is the watch, and does it still work? -------
want=$(pool_id "$WPOOL")
if [ "$want" = "$FIRST_ID" ]; then
    echo "FAIL: $WPOOL still has pool id $FIRST_ID: nothing migrated"
    fail=1
fi
for _ in $(seq 30); do
    got=$(linger_pools)
    [ "$got" = "$want" ] && break
    sleep 1
done
if [ "$got" = "$want" ]; then
    echo "watch follows the pool: linger request aimed at pool $got (was $FIRST_ID at map)"
else
    echo "FAIL: linger request aimed at pool(s) '$got', but $WPOOL is pool $want now (was $FIRST_ID at map)"
    fail=1
fi
resize_seen 512 "after the migrations"

if sudo dmesg | grep -n 'encountered watch error: -110'; then
    echo "FAIL: a watch timed out on its OSD: the kernel had not registered it where the object is"
    fail=1
fi
if sudo dmesg | grep -nE 'Call Trace|kernel BUG|WARNING:|KASAN|Oops|general protection'; then
    echo "FAIL: kernel splat during watch/notify under migration"
    fail=1
fi

[ "$fail" = 0 ] || { echo "watch-notify-migration: FAILED"; exit 1; }
echo PASS
