#!/usr/bin/env bash
# A crimson OSD that is primary for an EC PG which has taken writes must stop
# cleanly on SIGTERM: https://tracker.ceph.com/issues/84446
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

    run_mon $dir a --osd_pool_default_crimson=true $STORE_MON_ARGS || return 1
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

main ec-shutdown "$@"
