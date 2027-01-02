#!/usr/bin/env bash
#
# Keep krbd EC direct-read I/O going while the server migrates the image's
# data pool ("ceph osd pool migrate" through a series of pg_num changes), to
# check the kernel follows the migration -- it re-targets reads to the new
# interval and never returns wrong data, oopses or stalls.  Exercises the
# kernel's "follow pool migrations" path (decode the migration watermark,
# route/resend across migration_src/target) on the EC direct-read path.
#
# Preconditions: bluestore, >= 6 OSDs (k=4 m=2 default; k=2 m=1 also works),
# image mapped read_from_replica=balance|localize + allow_ec_optimizations.
# Run as a krbd workunit (sudo).  No OSD thrash: the migration is the churn.

set -e
set -o pipefail

EC_PROFILE=${EC_PROFILE:-krbd-pmig-k2m1-$$}
EC_POOL=${EC_POOL:-krbd-pmig-ec-$$}
POOL=${POOL:-rbd}
IMAGE=${IMAGE:-krbd-pmig-$$}
OBJECTS=${OBJECTS:-32}
BLOCK=${BLOCK:-65536}
DURATION=${DURATION:-900}
OBJECT_SIZE=$((4 << 20))
OFFSET=8192
DATA=$(mktemp -d)
MIGPID=""

cleanup() {
    set +e
    [ -n "$MIGPID" ] && kill "$MIGPID" 2>/dev/null
    [ -n "${DEV:-}" ] && sudo rbd device unmap "$DEV" 2>/dev/null
    rm -rf "$DATA"
    # leave the image/pool for teuthology teardown (removal under migration can
    # block), like the other krbd workunits.
}
trap cleanup EXIT

ec_counters() {
    sudo sh -c 'cat /sys/kernel/debug/ceph/*/osdc' 2>/dev/null |
        grep -m1 '^EC_DIRECT_READS' || true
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

mountpoint -q /sys/kernel/debug || sudo mount -t debugfs none /sys/kernel/debug

# Pool migration is experimental: until this is set the monitor refuses
# "osd pool migrate", and nothing below would migrate.
ceph config set global enable_experimental_unrecoverable_data_corrupting_features poolmigration
# It also refuses while clients that cannot follow a migration are admitted.
# The kernel under test can; one that is already connected may not say so in
# its features, hence the second form.
ceph osd set-require-min-compat-client vampire ||
    ceph osd set-require-min-compat-client vampire --yes-i-really-mean-it

ceph osd erasure-code-profile set "$EC_PROFILE" \
    k=2 m=1 crush-failure-domain=osd plugin=jerasure technique=reed_sol_van
ceph osd pool create "$EC_POOL" 16 16 erasure "$EC_PROFILE"
ceph osd pool set "$EC_POOL" allow_ec_overwrites true
ceph osd pool set "$EC_POOL" allow_ec_optimizations true
ceph osd pool ls detail | grep "'$EC_POOL'" | grep -q split_reads
ceph osd pool application enable "$EC_POOL" rbd 2>/dev/null || true

rbd create --size $((OBJECTS * OBJECT_SIZE)) --data-pool "$EC_POOL" "$POOL/$IMAGE"
DEV=$(sudo rbd device map "$POOL/$IMAGE")
OPTIONS=$(sudo cat "/sys/bus/rbd/devices/${DEV#/dev/rbd}/config_info" 2>/dev/null || true)
[ -n "$OPTIONS" ] || OPTIONS=$(ceph-conf --name client.${CEPH_ID:-admin} \
    --lookup rbd_default_map_options 2>/dev/null || true)
if ! [[ $OPTIONS =~ read_from_replica=(balance|localize) ]]; then
    echo "SKIP: image not mapped balance/localize (map options: '$OPTIONS')"
    exit 0
fi

write_object() {
    local i=$1 skip=$((i * OBJECT_SIZE + OFFSET))
    dd if=/dev/urandom of="$DATA/$i" bs=$BLOCK count=1 status=none
    sudo dd if="$DATA/$i" of="$DEV" bs=$BLOCK count=1 \
        oflag=direct,seek_bytes seek=$skip status=none
}
verify_object() {
    local i=$1 skip=$((i * OBJECT_SIZE + OFFSET))
    sudo dd if="$DEV" of="$DATA/got" bs=$BLOCK count=1 \
        iflag=direct,skip_bytes skip=$skip status=none
    cmp -s "$DATA/$i" "$DATA/got" ||
        { echo "FAIL: object $i read back differ (during/after migration)"; return 1; }
}

for ((i = 0; i < OBJECTS; i++)); do write_object $i; done
for ((i = 0; i < OBJECTS; i++)); do verify_object $i; done

# background: migrate the data pool five times in a row, each to a new pool of
# another pg_num; the kernel must keep serving reads through each migration.  A
# migration the monitor refuses, or one that does not finish, fails the test.
( for pg in 32 64 48 32 16; do
    migrate_pool "$EC_POOL" "$pg" || exit 1
    echo "$pg" >> "$DATA/migrated"
    sleep 5
  done ) &
MIGPID=$!

end=$((SECONDS + DURATION))
cycle=0
while ((SECONDS < end)) && kill -0 "$MIGPID" 2>/dev/null; do
    cycle=$((cycle + 1))
    for ((i = cycle % 2; i < OBJECTS; i += 2)); do write_object $i; done
    for ((i = 0; i < OBJECTS; i++)); do verify_object $i; done
    echo "cycle $cycle OK $(ec_counters)"
done
mig_rc=0
if kill -0 "$MIGPID" 2>/dev/null; then
    # out of time with a migration still going: the ones that finished must do
    kill "$MIGPID" 2>/dev/null
    wait "$MIGPID" 2>/dev/null || true
else
    wait "$MIGPID" || mig_rc=$?
fi
MIGPID=""
migrated=$(wc -l < "$DATA/migrated" 2>/dev/null || echo 0)
if [ "$mig_rc" != 0 ] || [ "$migrated" -eq 0 ]; then
    echo "FAIL: the data pool did not migrate ($migrated of 5 migrations finished, rc $mig_rc)"
    exit 1
fi
echo "$migrated of 5 migrations finished under I/O"

if sudo dmesg | grep -nE 'Call Trace|kernel BUG|WARNING:|general protection|KASAN|Oops'; then
    echo "FAIL: kernel splat during pool migration"
    exit 1
fi

counters=$(ec_counters)
echo "after $cycle cycles across $migrated migrations: ${counters:-no EC direct read counters}"
if [ -n "$counters" ]; then
    read -r _ direct _ _ _ split _ _ <<< "$counters"
    # balance always takes the direct-read path; localize needs a crush_location
    # to have a local shard, so without one it (correctly) reads from the primary
    # and does no direct reads -- only require them on balance.
    if ((direct == 0 || split == 0)); then
        if [[ $OPTIONS =~ read_from_replica=balance ]]; then
            echo "no EC direct reads ($direct) or split reads ($split) across migration on balance"
            exit 1
        else
            echo "WARNING: 0 direct/split reads ($direct/$split) on localize without a crush_location (primary reads)"
        fi
    fi
fi

echo PASS
