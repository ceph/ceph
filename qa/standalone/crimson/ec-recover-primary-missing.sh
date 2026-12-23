#!/usr/bin/env bash
# A crimson EC primary that comes back missing objects must recover them
# from the other shards, and the objects must then read back with their new
# data and attrs: objects it has no copy of, and objects it has an older
# version of.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-recover-primary-missing.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7215" # git grep '\<7215\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=ecpool

# Three crimson OSDs and a k=2 m=1 pool with one PG, so that every object
# has the same primary, which takes writes with one shard down.
function setup_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        # A small recovery chunk, so that a large object takes several
        # rounds of recovery.
        run_store_osd $dir $id --debug-osd=20 \
            --osd-recovery-max-chunk=65536 || return 1
    done
    # a plugin and technique for which a deep scrub can check the parity
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
        plugin=isa technique=reed_sol_van stripe_unit=16K \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure ecprofile || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1
}

# Stop the primary of the pool's PG, run "$@" while it is down, and start it
# again: it then recovers its own shard of what "$@" wrote.
function with_primary_down() {
    local dir=$1
    shift

    local primary=$(get_primary $POOL obj)
    echo "primary is osd.$primary"
    local pid=$(cat $dir/osd.$primary.pid)
    local -a cmd
    mapfile -d '' cmd < /proc/$pid/cmdline
    ceph osd set noout || return 1
    # KILL: test the recovery, not the shutdown
    kill_daemons $dir KILL osd.$primary || return 1
    ceph osd down $primary || return 1
    wait_for_osd down $primary || return 1

    "$@" || return 1

    # the command line that run_crimson_osd built
    "${cmd[@]}" &
    wait_for_osd up $primary || return 1
    ceph osd unset noout || return 1
    local result=0
    wait_for_clean || result=1
    ceph pg ls-by-pool $POOL
    if grep -B3 'Stopping all shards' $dir/osd.$primary.log; then
        echo "osd.$primary crashed while it recovered"
        return 1
    fi
    [ $result = 0 ] || return 1
    # it must have been the primary again, so that it recovered itself
    [ "$(get_primary $POOL obj)" = $primary ] || return 1
}

function make_file() {
    local path=$1
    local kib=$2
    dd if=/dev/urandom of=$path bs=1024 count=$kib 2>/dev/null
}

function put_objects() {
    local dir=$1
    local suffix=$2
    shift 2
    local name
    for name in "$@"; do
        timeout 120 rados -p $POOL put $name $dir/$name.$suffix || return 1
        timeout 120 rados -p $POOL setxattr $name version $suffix || return 1
    done
}

# read through the primary, which decodes with its own shard
function check_objects() {
    local dir=$1
    local suffix=$2
    shift 2
    local name
    for name in "$@"; do
        rados -p $POOL get $name $dir/$name.out || return 1
        if ! cmp $dir/$name.$suffix $dir/$name.out; then
            echo "$name: wrong data after recovery"
            return 1
        fi
        local version=$(rados -p $POOL getxattr $name version)
        if [ "$version" != $suffix ]; then
            echo "$name: xattr version is '$version', not $suffix"
            return 1
        fi
    done
}

# Each object must have been recovered, and by the primary.
function check_recovered() {
    local dir=$1
    shift
    local primary=$(get_primary $POOL obj)
    local name
    for name in "$@"; do
        if ! grep "recover_object: [^ ]*:::$name:head, " $dir/osd.$primary.log; then
            echo "$name was not recovered: this test says nothing"
            return 1
        fi
    done
}

# A deep scrub compares the attrs of the shards and their data with the
# parity, so it finds a shard that recovery has left wrong.
function check_scrub() {
    local dir=$1
    local pgid=$(ceph osd map $POOL obj -f json | jq -r .pgid)
    if ! pg_deep_scrub $pgid; then
        echo "WRONG: the deep scrub of $pgid did not complete"
        return 1
    fi
    local errors=$(ceph pg ls-by-pool $POOL -f json |
        jq '.pg_stats[0].stat_sum.num_scrub_errors')
    timeout 60 rados list-inconsistent-obj $pgid > $dir/inconsistent || return 1
    if [ "$errors" != 0 ] ||
            ! jq -e '.inconsistents == []' $dir/inconsistent > /dev/null; then
        echo "WRONG: $errors scrub errors"
        jq . $dir/inconsistent
        return 1
    fi
}

# small and medium: smaller than a stripe unit, so that a data shard holds
# no data at all; large: several recovery chunks
OBJECTS="small medium large"

# the objects are created while the primary is down
function TEST_recover_objects_the_primary_never_had() {
    local dir=$1

    setup_cluster $dir || return 1
    make_file $dir/small.new 1
    make_file $dir/medium.new 8
    make_file $dir/large.new 1024
    with_primary_down $dir put_objects $dir new $OBJECTS || return 1
    check_recovered $dir $OBJECTS || return 1
    check_objects $dir new $OBJECTS || return 1
    check_scrub $dir || return 1
}

# the objects are rewritten while the primary is down
function TEST_recover_objects_the_primary_has_an_older_version_of() {
    local dir=$1

    setup_cluster $dir || return 1
    make_file $dir/small.v1 1
    make_file $dir/medium.v1 4
    make_file $dir/large.v1 64
    put_objects $dir v1 $OBJECTS || return 1
    # new data and xattrs, larger than before
    make_file $dir/small.v2 2
    make_file $dir/medium.v2 8
    make_file $dir/large.v2 1024
    with_primary_down $dir put_objects $dir v2 $OBJECTS || return 1
    check_recovered $dir $OBJECTS || return 1
    check_objects $dir v2 $OBJECTS || return 1
    check_scrub $dir || return 1
}

main ec-recover-primary-missing "$@"
