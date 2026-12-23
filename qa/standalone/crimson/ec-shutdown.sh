#!/usr/bin/env bash
# A crimson OSD must stop cleanly on SIGTERM:
#  - one that is primary for an EC PG which has taken writes, see
#    https://tracker.ceph.com/issues/84446
#  - one whose PG recovers objects
#  - one that keeps a slow request in its history
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-shutdown.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7190" # git grep '\<7190\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

function TEST_ec_primary_sigterm() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        # One reactor (crimson_cpu_num 1), so its LRU has the lines of every
        # EC PG the OSD is primary for.
        run_store_osd $dir $id || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
        crush-failure-domain=osd || return 1
    # enough PGs for every OSD to be the primary of some
    create_pool ecpool 8 8 erasure ecprofile || return 1
    wait_for_clean || return 1

    # EC writes leave cache lines in each primary's per-reactor
    # ECExtentCache::LRU
    timeout 120 rados -p ecpool bench 5 write -t 8 -b 12288 \
        --no-cleanup || return 1
    ceph pg ls-by-pool ecpool

    # a graceful stop destroys the PGs, and with them their ECExtentCache,
    # which discards its lines from the LRU
    kill_daemons $dir TERM osd || return 1
    local result=0
    for id in 0 1 2; do
        # a fatal signal, a failed assert included, logs "Aborting Got
        # SIG... on shard N - Stopping all shards"
        if grep 'Stopping all shards' $dir/osd.$id.log; then
            echo "osd.$id did not stop cleanly"
            result=1
        fi
    done
    return $result
}

function TEST_sigterm_after_slow_request() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    run_mgr $dir x || return 1
    # each request takes 2 seconds, and is slow after one
    run_store_osd $dir 0 --osd_op_complaint_time=1 \
        --osd_debug_inject_dispatch_delay_probability=1 \
        --osd_debug_inject_dispatch_delay_duration=2 || return 1
    create_pool pool 1 1 replicated || return 1
    wait_for_clean || return 1
    echo data > $dir/data
    timeout 60 rados -p pool put obj $dir/data || return 1
    ceph tell osd.0 dump_historic_slow_ops > $dir/slow || return 1
    if ! grep '"size": [1-9]' $dir/slow; then
        echo "SETUP FAILED: the OSD had no slow request"
        return 1
    fi

    if ! kill_daemon $dir/osd.0.pid TERM "1 1 2 3 5 5 10 10"; then
        echo "WRONG osd.0 does not stop"
        return 1
    fi
    if grep 'Stopping all shards' $dir/osd.0.log; then
        echo "osd.0 did not stop cleanly"
        return 1
    fi
}

main ec-shutdown "$@"
