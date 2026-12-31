#!/usr/bin/env bash
# Direct and split reads on an EC pool of crimson OSDs with EC
# optimizations: the client reads each data shard from its own OSD, and
# goes to the primary only when a shard cannot serve the read.
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-direct-reads.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7233" # git grep '\<7233\>' : there must be only one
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

function TEST_ec_direct_reads() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_crimson_osd $dir $id --osd-objectstore=seastore \
            --crimson-reactor-backend=epoll || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 stripe_unit=4K \
        crush-failure-domain=osd || return 1
    create_pool ecpool 8 8 erasure ecprofile || return 1
    ceph osd pool set ecpool allow_ec_optimizations true || return 1
    wait_for_clean || return 1
    ceph osd pool ls detail | grep "'ecpool'" | grep -q split_reads || return 1

    # reads within one chunk, across shards and across stripes, dense and
    # sparse, with partial writes in between
    CEPH_ARGS="$CEPH_ARGS --debug-objecter=20 --log-file=$dir/client.log" \
        ceph_test_rados --pool ecpool --max-ops 4000 --objects 50 \
        --max-in-flight 16 --size 65536 --min-stride-size 512 \
        --max-stride-size 16384 --op read 100 --op write 50 \
        --balance-reads --no-omap > $dir/test_rados.out || return 1
    grep -q ': read oid' $dir/test_rados.out || return 1
    # split reads completed on the shards
    grep -q ' success this=' $dir/client.log || return 1
    # a split read went to the primary only for an uncommitted write
    if grep ' retry this=' $dir/client.log | grep -v 'rc=-11$'; then
        return 1
    fi
}

main ec-direct-reads "$@"
