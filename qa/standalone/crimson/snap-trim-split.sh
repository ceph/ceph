#!/usr/bin/env bash
# Snap trim after the PGs of a pool were split or merged, on crimson OSDs on
# BlueStore. Each PG has a snap mapper object of its own, which has to follow
# the clones to the other PG: a clone that the snap mapper does not know is
# never trimmed.
# Run from build/:
#   ../qa/run-standalone.sh crimson/snap-trim-split.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7213" # git grep '\<7213\>' : there must be only one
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

POOL=trimpool
OBJECTS=32

# starts the cluster, and creates a pool of type $2 with 4 PGs
function start_cluster() {
    local dir=$1
    local type=$2

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    # a scrub would repair a snap mapper that lost keys
    ceph osd set noscrub || return 1
    ceph osd set nodeep-scrub || return 1
    local id
    for id in 0 1 2; do
        run_crimson_osd $dir $id --osd-objectstore=bluestore \
            --crimson-reactor-backend=epoll || return 1
    done
    local -a type_args=()
    if [ $type = erasure ]; then
        ceph osd erasure-code-profile set ecprofile k=2 m=1 \
            crush-failure-domain=osd || return 1
        type_args=(erasure ecprofile)
    fi
    # pgp_num is less than pg_num, and so does not follow it. No PG moves to
    # other OSDs then: recovery would give them the keys of the clones.
    create_pool $POOL 4 2 ${type_args[@]} || return 1
    wait_for_clean || return 1
}

# writes obj<from>..obj<to> from new files $dir/<prefix><i>
function write_objects() {
    local dir=$1
    local prefix=$2
    local from=$3
    local to=$4
    local i
    for i in $(seq $from $to); do
        head -c $((20000 + i * 1000)) /dev/urandom > $dir/$prefix$i
        timeout 60 rados -p $POOL put obj$i $dir/$prefix$i || return 1
    done
}

# reads all objects back from the head, or from a snapshot
function check_objects() {
    local dir=$1
    local prefix=$2
    local snap=$3
    local i
    for i in $(seq 1 $OBJECTS); do
        timeout 60 rados -p $POOL ${snap:+-s $snap} get obj$i $dir/actual ||
            return 1
        if ! cmp $dir/$prefix$i $dir/actual; then
            echo "obj$i ${snap:+at $snap }differs"
            return 1
        fi
    done
}

# counts the clones: listsnaps lines that start with a clone id
function count_clones() {
    local i out n=0
    for i in $(seq 1 $OBJECTS); do
        if ! out=$(timeout 60 rados -p $POOL listsnaps obj$i); then
            echo "cannot list the clones of obj$i" >&2
            return 1
        fi
        n=$((n + $(grep -c '^[0-9]' <<< "$out")))
    done
    echo $n
}

function check_clones() {
    local expected=$1
    local n
    n=$(count_clones) || return 1
    if [ "$n" != $expected ]; then
        echo "the objects have $n clones, not $expected"
        return 1
    fi
}

# removes snapshot $1, and waits until no clone is left
function remove_snap() {
    local snap=$1
    local try n
    ceph osd pool rmsnap $POOL $snap || return 1
    for try in $(seq 1 60); do
        n=$(count_clones) || return 1
        if [ "$n" = 0 ] && ! ceph pg ls-by-pool $POOL | grep -q snaptrim; then
            return 0
        fi
        sleep 2
    done
    ceph pg ls-by-pool $POOL
    echo "$n clones left, or a PG is still trimming"
    return 1
}

# changes pg_num, and waits until the monitor made all the steps to it
function set_pg_num() {
    local pg_num=$1
    local try n
    ceph osd pool set $POOL pg_num $pg_num || return 1
    for try in $(seq 1 150); do
        n=$(ceph osd pool get $POOL pg_num -f json | jq '.pg_num')
        if [ "$n" = $pg_num ]; then
            return 0
        fi
        sleep 2
    done
    ceph osd pool ls detail
    echo "the pool has $n PGs, not $pg_num"
    return 1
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

# Most of the clones move to a new PG.
function split_test() {
    local dir=$1
    local type=$2

    start_cluster $dir $type || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $OBJECTS || return 1
    check_clones $OBJECTS || return 1

    set_pg_num 16 || return 1
    wait_for_clean || return 1
    check_clones $OBJECTS || return 1
    check_objects $dir old snap1 || return 1

    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

function TEST_replicated_split() {
    split_test $1 replicated
}

function TEST_ec_split() {
    split_test $1 erasure
}

# An OSD that comes back after the split gets several maps at once.
function split_behind_test() {
    local dir=$1
    local type=$2

    start_cluster $dir $type || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $OBJECTS || return 1
    check_clones $OBJECTS || return 1

    # The primary does the trimming, with the keys it has itself. Without a
    # change of the CRUSH map this OSD is primary again when it is back.
    local osd
    osd=$(ceph pg ls-by-pool $POOL -f json | jq '.pg_stats[0].acting_primary')
    kill -STOP $(cat $dir/osd.$osd.pid) || return 1
    ceph osd down $osd || return 1
    wait_for_osd down $osd || return 1
    local result=0
    set_pg_num 16 || result=1
    # more maps after the one with the split
    ceph osd pool set $POOL min_size 2 || result=1
    ceph osd pool mksnap $POOL snap2 || result=1
    kill -CONT $(cat $dir/osd.$osd.pid) || return 1
    [ $result = 0 ] || return 1
    wait_for_osd up $osd || return 1
    wait_for_clean || return 1
    check_clones $OBJECTS || return 1

    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

function TEST_replicated_split_behind() {
    split_behind_test $1 replicated
}

function TEST_ec_split_behind() {
    split_behind_test $1 erasure
}

# Half of the clones are made before the split, and move to the new PGs and
# back. The others are made in the new PGs: only those have their keys.
function merge_test() {
    local dir=$1
    local type=$2

    start_cluster $dir $type || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $((OBJECTS / 2)) || return 1

    set_pg_num 8 || return 1
    wait_for_clean || return 1
    write_objects $dir new $((OBJECTS / 2 + 1)) $OBJECTS || return 1
    check_clones $OBJECTS || return 1

    ceph osd pool set $POOL crimson_allow_pg_merge true || return 1
    set_pg_num 4 || return 1
    wait_for_clean || return 1
    check_clones $OBJECTS || return 1
    check_objects $dir old snap1 || return 1

    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

function TEST_replicated_merge() {
    merge_test $1 replicated
}

function TEST_ec_merge() {
    merge_test $1 erasure
}

main snap-trim-split "$@"
