#!/usr/bin/env bash
# Snap trim on an EC pool of crimson OSDs on BlueStore: removing a snapshot
# removes its clones. Each shard's snap mapper must know them, and the trim
# of a clone also changes or removes the head.
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-snap-trim.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7217" # git grep '\<7217\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

OBJECTS=16

function start_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_crimson_osd $dir $id --osd-objectstore=bluestore \
            --crimson-reactor-backend=epoll || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
        crush-failure-domain=osd || return 1
    create_pool ecpool 8 8 erasure ecprofile || return 1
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

# waits until each clone of obj1..objN belongs to snapshot $2 only
function wait_for_clone_snaps() {
    local last=$1
    local snap=$2
    local snapid try i ok
    snapid=$(rados -p ecpool lssnap | awk -v s=$snap '$2 == s {print $1}')
    for try in $(seq 1 60); do
        ok=yes
        for i in $(seq 1 $last); do
            if rados -p ecpool listsnaps obj$i |
                    awk -v id=$snapid '$1 ~ /^[0-9]+$/ && $2 != id {bad=1}
                                       END {exit !bad}'; then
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
    local i n=0
    for i in $(seq 1 $last); do
        n=$((n + $(rados -p ecpool listsnaps obj$i | grep -c '^[0-9]')))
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

main ec-snap-trim "$@"
