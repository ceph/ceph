#!/usr/bin/env bash
# Partial-stripe overwrites on an EC pool of crimson OSDs. Each one pre-reads
# the head and the tail of the stripes it touches, so a shard gets a sub-read
# with two extents of the object. On BlueStore, AlienStore completes the reads
# on its own threads: https://tracker.ceph.com/issues/84439
# The EC extent cache is off, or it would serve the pre-reads.
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-overwrite-reads.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7204" # git grep '\<7204\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

function check_obj() {
    local dir=$1
    timeout 60 rados -p ecpool get obj $dir/actual || return 1
    cmp $dir/expected $dir/actual || return 1
}

function TEST_ec_overwrite_head_and_tail() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_store_osd $dir $id --ec-extent-cache-size=0 \
            --debug-osd=20 || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 stripe_unit=16K \
        crush-failure-domain=osd || return 1
    create_pool ecpool 8 8 erasure ecprofile || return 1
    ceph osd pool set ecpool allow_ec_overwrites true || return 1
    wait_for_clean || return 1
    ceph osd pool ls detail

    # four stripes of two 16 KiB chunks, then writes that start and end
    # inside a stripe
    local expected=$dir/expected
    head -c $((4 * 32768)) /dev/urandom > $expected
    timeout 60 rados -p ecpool put obj $expected || return 1
    local off_len off len
    for off_len in 1000:65536 5000:40000 100:100000 20000:50000 33000:2000; do
        off=${off_len%:*}
        len=${off_len#*:}
        head -c $len /dev/urandom > $dir/patch
        timeout 60 rados -p ecpool put obj $dir/patch --offset $off || return 1
        dd if=$dir/patch of=$expected bs=$len count=1 seek=$off \
            oflag=seek_bytes conv=notrunc status=none || return 1
        timeout 60 rados -p ecpool get obj $dir/actual || return 1
        if ! cmp $expected $dir/actual; then
            echo "obj differs after writing $len bytes at $off"
            return 1
        fi
    done

    # the test is only worth something if a shard got a sub-read with two
    # extents of one object
    if ! grep -E 'handle_rep_read_op: tid=[0-9]+ to_read=\{[^}]*\([0-9]+, [0-9]+, [0-9]+\), \(' \
            $dir/osd.*.log; then
        echo "no sub-read with two extents of an object"
        return 1
    fi

    # the parity that the overwrites made
    without_each_osd $dir "0 1 2" check_obj $dir || return 1

    for id in 0 1 2; do
        # a fatal signal, a failed assert included, logs "Aborting Got
        # SIG... on shard N - Stopping all shards"
        if grep 'Stopping all shards' $dir/osd.$id.log; then
            echo "osd.$id crashed"
            return 1
        fi
    done
}

main ec-overwrite-reads "$@"
