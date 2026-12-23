#!/usr/bin/env bash
# Recover clones onto shards of an EC pool of crimson OSDs. A
# shard that gets a clone pushed updates its snap mapper, which reads the
# store and so suspends: https://tracker.ceph.com/issues/84440
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-clone-recovery.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7205" # git grep '\<7205\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

OBJECTS=16
# a test can have its own
OSD_ARGS=

function start_cluster() {
    local dir=$1
    local osds=$2

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $(seq 0 $((osds - 1))); do
        run_store_osd $dir $id $OSD_ARGS --debug-osd=20 || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
        crush-failure-domain=osd || return 1
    create_pool ecpool 8 8 erasure ecprofile || return 1
    wait_for_clean || return 1

    local i
    for i in $(seq 1 $OBJECTS); do
        head -c $((40000 + i * 1000)) /dev/urandom > $dir/old$i
        timeout 60 rados -p ecpool put obj$i $dir/old$i || return 1
    done
    ceph osd pool mksnap ecpool snap1 || return 1
}

# each overwrite clones the object
function make_clones() {
    local dir=$1
    local i
    for i in $(seq 1 $OBJECTS); do
        head -c $((30000 + i * 500)) /dev/urandom > $dir/new$i
        timeout 60 rados -p ecpool put obj$i $dir/new$i || return 1
    done
}

function check_objects_and_osds() {
    local dir=$1
    local osds=$2
    local i
    for i in $(seq 1 $OBJECTS); do
        timeout 60 rados -p ecpool get obj$i $dir/actual || return 1
        cmp $dir/new$i $dir/actual || return 1
        timeout 60 rados -p ecpool -s snap1 get obj$i $dir/actual || return 1
        cmp $dir/old$i $dir/actual || return 1
    done
    local id
    for id in $(seq 0 $((osds - 1))); do
        # a fatal signal, a failed assert included, logs "Aborting Got
        # SIG... on shard N - Stopping all shards"
        if grep 'Stopping all shards' $dir/osd.$id.log; then
            echo "osd.$id crashed"
            return 1
        fi
    done
}

# backfill pushes heads and clones to the OSD that replaces osd.0
function TEST_ec_clone_backfill() {
    local dir=$1

    local OSD_ARGS=$SHORT_PG_LOG
    start_cluster $dir 4 || return 1
    make_clones $dir || return 1
    ceph osd out 0 || return 1
    wait_until_moved ecpool 0 || return 1
    if ! cat $dir/osd.*.log |
            grep 'PGRecovery::enqueue_push: obj=[^ ]*:::obj[0-9]*:[0-9a-f]* '; then
        echo "no clone was backfilled: this test says nothing"
        return 1
    fi
    check_objects_and_osds $dir 4 || return 1
    without_each_osd $dir "1 2 3" check_objects_and_osds $dir 4 || return 1
}

# the primary of obj1's PG misses the clones and recovers them onto itself
function TEST_ec_clone_primary_recovery() {
    local dir=$1

    start_cluster $dir 3 || return 1
    local primary
    primary=$(ceph osd map ecpool obj1 --format=json | jq '.acting_primary')
    echo "obj1's primary is osd.$primary"
    # marked down, the OSD restarts its boot and waits for noup to clear
    ceph osd add-noup osd.$primary || return 1
    ceph osd down osd.$primary || return 1
    wait_for_osd down $primary || return 1
    make_clones $dir || return 1
    ceph osd rm-noup osd.$primary || return 1
    wait_for_osd up $primary || return 1
    wait_for_clean || return 1
    if ! grep 'recover_object: [^ ]*:::obj1:[0-9a-f]*, ' $dir/osd.$primary.log; then
        echo "the clone of obj1 was not recovered: this test says nothing"
        return 1
    fi
    check_objects_and_osds $dir 3 || return 1
    without_each_osd $dir "0 1 2" check_objects_and_osds $dir 3 || return 1
}

main ec-clone-recovery "$@"
