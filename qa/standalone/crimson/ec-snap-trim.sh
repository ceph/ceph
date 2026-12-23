#!/usr/bin/env bash
# Snap trim on an EC pool of crimson OSDs: removing a snapshot
# removes its clones. Each shard's snap mapper must know them, and the trim
# of a clone also changes or removes the head.
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-snap-trim.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7217" # git grep '\<7217\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

OBJECTS=16

# start_cluster <dir> [<number of PGs>]
function start_cluster() {
    local dir=$1
    local pgs=${2:-8}

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_store_osd $dir $id || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
        crush-failure-domain=osd || return 1
    create_pool ecpool $pgs $pgs erasure ecprofile || return 1
    wait_for_clean || return 1
}

# writes obj1..objN from new files $dir/<prefix><i>
function write_objects() {
    local dir=$1
    local prefix=$2
    local last=${3:-$OBJECTS}
    local i
    for i in $(seq 1 $last); do
        head -c $((20000 + i * 1000)) /dev/urandom > $dir/$prefix$i
        timeout 60 rados -p ecpool put obj$i $dir/$prefix$i || return 1
    done
}

# waits until the PGs hold $1 objects (clones included) and none is trimming
function wait_for_trim() {
    local expected=$1
    local try n
    for try in $(seq 1 60); do
        n=$(ceph pg ls-by-pool ecpool -f json |
                jq '[.pg_stats[].stat_sum.num_objects] | add')
        if [ "$n" = "$expected" ] &&
               ! ceph pg ls-by-pool ecpool | grep -q snaptrim; then
            return 0
        fi
        sleep 2
    done
    ceph pg ls-by-pool ecpool
    echo "the pool has $n objects, not $expected, or a PG is still trimming"
    return 1
}

# reads obj<from>..obj<to> back from the head, or from a snapshot
function check_objects() {
    local dir=$1
    local prefix=$2
    local from=$3
    local to=$4
    local snap=$5
    local i
    for i in $(seq $from $to); do
        timeout 60 rados -p ecpool ${snap:+-s $snap} get obj$i $dir/actual ||
            return 1
        if ! cmp $dir/$prefix$i $dir/actual; then
            echo "obj$i ${snap:+at $snap }differs"
            return 1
        fi
    done
}

# waits until obj1..objN have one clone each, and that belongs to snapshot $2
# only
function wait_for_clone_snaps() {
    local last=$1
    local snap=$2
    local snapid try i ok
    snapid=$(rados -p ecpool lssnap | awk -v s=$snap '$2 == s {print $1}')
    [ -n "$snapid" ] || return 1
    for try in $(seq 1 60); do
        ok=yes
        for i in $(seq 1 $last); do
            if ! timeout 60 rados -p ecpool listsnaps obj$i |
                    awk -v id=$snapid '$1 ~ /^[0-9]+$/ {n++; if ($2 == id) good++}
                                       END {exit !(n == 1 && good == 1)}'; then
                ok=no
                break
            fi
        done
        if [ $ok = yes ]; then
            return 0
        fi
        sleep 2
    done
    rados -p ecpool listsnaps obj$i
    echo "a clone of obj$i still belongs to a snapshot other than $snap"
    return 1
}

# counts the clones of obj1..objN: listsnaps lines that start with a clone id
function count_clones() {
    local last=$1
    local i out n=0
    for i in $(seq 1 $last); do
        if ! out=$(timeout 60 rados -p ecpool listsnaps obj$i); then
            echo "cannot list the clones of obj$i" >&2
            return 1
        fi
        n=$((n + $(grep -c '^[0-9]' <<< "$out")))
    done
    echo $n
}

function check_no_crash() {
    local dir=$1
    local id
    for id in 0 1 2; do
        # a fatal signal, a failed assert included, logs "Aborting Got
        # SIG... on shard N - Stopping all shards"
        if grep 'Stopping all shards' $dir/osd.$id.log; then
            echo "osd.$id crashed"
            return 1
        fi
    done
}

# Overwriting an object clones it; removing one leaves a whiteout head and
# a clone. Removing the snapshot trims every clone and whiteout.
function TEST_ec_snap_trim() {
    local dir=$1

    start_cluster $dir || return 1
    write_objects $dir old || return 1
    ceph osd pool mksnap ecpool snap1 || return 1
    write_objects $dir new $((OBJECTS - 4)) || return 1
    local i
    for i in $(seq $((OBJECTS - 3)) $OBJECTS); do
        rados -p ecpool rm obj$i || return 1
    done
    check_objects $dir old 1 $OBJECTS snap1 || return 1
    # every object has a clone, and the removed ones a whiteout head
    wait_for_trim $((OBJECTS * 2)) || return 1

    ceph osd pool rmsnap ecpool snap1 || return 1
    # the count leaves out the whiteouts too: a removed object reads as
    # missing before the trim already
    wait_for_trim $((OBJECTS - 4)) || return 1
    check_objects $dir new 1 $((OBJECTS - 4)) || return 1
    without_each_osd $dir "0 1 2" \
        check_objects $dir new 1 $((OBJECTS - 4)) || return 1
    local clones
    clones=$(count_clones $((OBJECTS - 4)))
    if [ "$clones" != 0 ]; then
        echo "$clones clones left"
        return 1
    fi
    check_no_crash $dir || return 1
}

# A clone made after two snapshots belongs to both: removing the first one
# only updates its snaps, removing the second one removes it.
function TEST_ec_snap_trim_shared_clone() {
    local dir=$1

    start_cluster $dir || return 1
    write_objects $dir old || return 1
    ceph osd pool mksnap ecpool snap1 || return 1
    ceph osd pool mksnap ecpool snap2 || return 1
    write_objects $dir new || return 1
    wait_for_trim $((OBJECTS * 2)) || return 1

    ceph osd pool rmsnap ecpool snap1 || return 1
    # Wait for the trim of snap1 to update every clone: snap2 removed
    # while snap1 is still queued would remove the clones at once.
    wait_for_clone_snaps $OBJECTS snap2 || return 1
    wait_for_trim $((OBJECTS * 2)) || return 1
    check_objects $dir old 1 $OBJECTS snap2 || return 1
    without_each_osd $dir "0 1 2" \
        check_objects $dir old 1 $OBJECTS snap2 || return 1

    ceph osd pool rmsnap ecpool snap2 || return 1
    wait_for_trim $OBJECTS || return 1
    check_objects $dir new 1 $OBJECTS || return 1
    local clones
    clones=$(count_clones $OBJECTS)
    if [ "$clones" != 0 ]; then
        echo "$clones clones left"
        return 1
    fi
    check_no_crash $dir || return 1
}

# prints the acting primary of each PG of the pool
function pg_primaries() {
    ceph pg ls-by-pool ecpool -f json | jq '.pg_stats[].acting_primary'
}

# The shards that are not the primary get their snap mapper keys with the
# sub-writes. Move the primary of some PGs to another shard before the
# snapshot goes, so that the new primary finds the clones in those keys.
function TEST_ec_snap_trim_new_primary() {
    local dir=$1

    start_cluster $dir || return 1
    write_objects $dir old || return 1
    ceph osd pool mksnap ecpool snap1 || return 1
    write_objects $dir new || return 1
    wait_for_trim $((OBJECTS * 2)) || return 1

    # Move the PGs that the OSD with the most primaries leads to the OSD
    # of their shard 2. On this pool shard 1 cannot be primary, and
    # peering puts the primary back on shard 0 when primary affinity
    # rejects it, so use primary-temp.
    local osd pgid target
    osd=$(pg_primaries | sort | uniq -c | sort -rn | awk 'NR == 1 {print $2}')
    ceph pg ls-by-pool ecpool -f json |
        jq -r ".pg_stats[] | select(.acting_primary == $osd) |
               \"\\(.pgid) \\(.acting[2])\"" > $dir/moves || return 1
    while read pgid target; do
        ceph osd primary-temp $pgid $target || return 1
    done < $dir/moves
    local try
    for try in $(seq 1 60); do
        if ! pg_primaries | grep -qx $osd; then
            break
        fi
        sleep 2
    done
    if pg_primaries | grep -qx $osd; then
        echo "osd.$osd is still a primary"
        return 1
    fi
    wait_for_clean || return 1
    check_objects $dir old 1 $OBJECTS snap1 || return 1

    ceph osd pool rmsnap ecpool snap1 || return 1
    wait_for_trim $OBJECTS || return 1
    check_objects $dir new 1 $OBJECTS || return 1
    local clones
    clones=$(count_clones $OBJECTS)
    if [ "$clones" != 0 ]; then
        echo "$clones clones left"
        return 1
    fi
    check_no_crash $dir || return 1
}

# scrubs the only PG of the pool, and removes a snapshot while that runs
function rmsnap_during_scrub() {
    local snap=$1
    local pgid try
    pgid=$(ceph pg ls-by-pool ecpool -f json | jq -r '.pg_stats[0].pgid')
    wait_for_clean || return 1
    ceph pg scrub $pgid || return 1
    for try in $(seq 1 120); do
        if timeout 60 ceph pg $pgid query | jq -r .state | grep scrubbing; then
            ceph osd pool rmsnap ecpool $snap || return 1
            return 0
        fi
        sleep 1
    done
    echo "$pgid was not scrubbed"
    return 1
}

function snap_mapper_is_fine() {
    local dir=$1
    if grep 'found snap mapper error' $dir/osd.*.log; then
        echo "a scrub repaired a snap mapper that was right"
        return 1
    fi
}

# A snapshot that goes during a scrub is trimmed as soon as the scrub ends.
# The scrub compares the snap mapper with the clones. That has to be over by
# then: else it takes a clone that was just trimmed for an error, and maps it
# to the old snapshots again.
function TEST_ec_snap_trim_after_scrub() {
    local dir=$1
    # the objects and their clones have to fit in one chunk of the scrub
    local OBJECTS=30

    start_cluster $dir 1 || return 1
    # The scrub sleeps before the chunk, which is the time to remove the
    # snapshot. With few slots, all that the scrub starts takes longer.
    ceph config set osd osd_scrub_sleep 20 || return 1
    ceph config set osd crimson_osd_scheduler_concurrency 3 || return 1

    write_objects $dir old || return 1
    ceph osd pool mksnap ecpool snap1 || return 1
    ceph osd pool mksnap ecpool snap2 || return 1
    write_objects $dir new || return 1
    wait_for_trim $((OBJECTS * 2)) || return 1

    # changes the snapshots of every clone
    rmsnap_during_scrub snap1 || return 1
    wait_for_clone_snaps $OBJECTS snap2 || return 1
    wait_for_trim $((OBJECTS * 2)) || return 1
    snap_mapper_is_fine $dir || return 1
    check_objects $dir old 1 $OBJECTS snap2 || return 1

    # removes every clone
    rmsnap_during_scrub snap2 || return 1
    wait_for_trim $OBJECTS || return 1
    snap_mapper_is_fine $dir || return 1
    check_objects $dir new 1 $OBJECTS || return 1
    local clones
    clones=$(count_clones $OBJECTS)
    if [ "$clones" != 0 ]; then
        echo "$clones clones left"
        return 1
    fi
    check_no_crash $dir || return 1
}

# Makes a new interval for a PG each time that it trims, until each PG has had
# $3 of them, or all is trimmed. Its arguments are the pool, the number of
# objects, and that number. A fast host has trimmed all of them after a few
# intervals, and gets more snapshots then.
function trim_interrupter() {
    cat > $1 <<'EOF_CLIENT'
import json
import sys
import time
import rados

pool, count, wanted = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
cluster = rados.Rados(conffile='')
cluster.conf_parse_env()
cluster.connect()
ioctx = cluster.open_ioctx(pool)


def write_all(data):
    ops = []
    for i in range(count):
        ops.append(ioctx.aio_write_full(f'many{i}', data))
        if len(ops) == 128:
            ops.pop(0).wait_for_complete()
    for op in ops:
        op.wait_for_complete()


def mon(**cmd):
    ret, out, err = cluster.mon_command(json.dumps(dict(cmd, format='json')), b'')
    if ret:
        sys.exit(f'SETUP FAILED: {cmd}: {ret} {err}')
    return out


def interrupt_trims():
    idle_since = time.time()
    while min(intervals.values()) < wanted and time.time() < idle_since + 15:
        for pgid in intervals:
            ret, out, _ = cluster.pg_command(
                pgid, json.dumps({'prefix': 'query', 'pgid': pgid, 'format': 'json'}), b'')
            # an error: the PG has no primary now
            if ret == 0 and 'snaptrim' in json.loads(out)['state'].split('+'):
                mon(prefix='pg repeer', pgid=pgid)
                intervals[pgid] += 1
                idle_since = time.time()


pool_id = cluster.pool_lookup(pool)
pg_num = int(json.loads(mon(prefix='osd pool get', pool=pool, var='pg_num'))['pg_num'])
intervals = {f'{pool_id}.{n:x}': 0 for n in range(pg_num)}
write_all(b'a' * 4096)
rounds = 0
while rounds < 12 and sum(intervals.values()) < 10 * pg_num:
    rounds += 1
    ioctx.create_snap(f'many{rounds}')
    write_all(b'b' * 4096)
    ioctx.remove_snap(f'many{rounds}')
    interrupt_trims()
print(f'new intervals during a trim, in {rounds} rounds: {intervals}')
if sum(intervals.values()) < 10 * pg_num:
    sys.exit('SETUP FAILED: there were too few')
EOF_CLIENT
}

# The trim of a clone takes it out of the snap mapper of each shard. If a new
# interval drops the trim, the snap mapper must still have the clone, or nobody
# trims it later.
#
# An interval has to change at the right moment for that, so do it many times. A
# scrub then compares the snap mapper of each shard with the clones that are
# left.
function TEST_ec_snap_trim_with_new_intervals() {
    local dir=$1

    start_cluster $dir || return 1
    trim_interrupter $dir/interrupt.py
    if ! timeout 900 python3 $dir/interrupt.py ecpool 12000 60; then
        check_no_crash $dir
        return 1
    fi
    ceph osd set nosnaptrim || return 1
    wait_for_clean || return 1
    local clones
    clones=$(ceph pg ls-by-pool ecpool -f json |
                 jq '[.pg_stats[].stat_sum.num_object_clones] | add')
    echo "$clones clones are left"
    local pgid
    for pgid in $(ceph pg ls-by-pool ecpool -f json | jq -r '.pg_stats[].pgid'); do
        pg_scrub $pgid || return 1
    done
    local result=0
    if grep 'found snap mapper error' $dir/osd.*.log > $dir/errors; then
        head $dir/errors
        echo "WRONG: the snap mapper is wrong for $(wc -l < $dir/errors) clones"
        result=1
    fi

    # and nothing is left in the end
    ceph config set osd osd_pg_max_concurrent_snap_trims 16 || return 1
    ceph osd unset nosnaptrim || return 1
    if [ $result = 0 ] && ! wait_for_trim 12000; then
        echo "WRONG: clones are left"
        result=1
    fi
    check_no_crash $dir || result=1
    return $result
}

main ec-snap-trim "$@"
