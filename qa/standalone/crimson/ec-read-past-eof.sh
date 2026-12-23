#!/usr/bin/env bash
# Reads of objects whose last stripe ends in chunk 0, short of its last page,
# on an EC pool of crimson OSDs: https://tracker.ceph.com/issues/84449
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-read-past-eof.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7206" # git grep '\<7206\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

SIZES="1 9306 12288 12289 20000 42074"

function check_objects() {
    local dir=$1
    local size
    for size in $SIZES; do
        timeout 60 rados -p ecpool get obj$size $dir/actual || return 1
        if ! cmp $dir/expected$size $dir/actual; then
            echo "obj$size differs"
            return 1
        fi
    done
}

function TEST_ec_read_short_tail() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_store_osd $dir $id || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 stripe_unit=16K \
        crush-failure-domain=osd || return 1
    create_pool ecpool 8 8 erasure ecprofile || return 1
    wait_for_clean || return 1
    ceph osd pool ls detail

    # stripes of two 16 KiB chunks: tails that end in chunk 0 short of its
    # last page, and, for comparison, tails that reach it or chunk 1
    local size
    for size in $SIZES; do
        head -c $size /dev/urandom > $dir/expected$size
        timeout 60 rados -p ecpool put obj$size $dir/expected$size || return 1
    done
    check_objects $dir || return 1
    # with the tail worked out from the parity
    without_each_osd $dir "0 1 2" check_objects $dir || return 1

    for id in 0 1 2; do
        # a fatal signal, a failed assert included, logs "Aborting Got
        # SIG... on shard N - Stopping all shards"
        if grep 'Stopping all shards' $dir/osd.$id.log; then
            echo "osd.$id crashed"
            return 1
        fi
    done
}

main ec-read-past-eof "$@"
