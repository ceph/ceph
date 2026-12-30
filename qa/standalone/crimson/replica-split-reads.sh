#!/usr/bin/env bash
# Split reads on a replicated pool of crimson OSDs: the client reads parts
# of an object from different replicas, and checks their versions with
# GET_INTERNAL_VERSIONS.
# Run from build/:
#   ../qa/run-standalone.sh crimson/replica-split-reads.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7232" # git grep '\<7232\>' : there must be only one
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

function TEST_replica_split_reads() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_crimson_osd $dir $id --osd-objectstore=seastore \
            --crimson-reactor-backend=epoll || return 1
    done
    create_pool rep 8 8 replicated || return 1
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
        crush-failure-domain=osd || return 1
    create_pool ecpool 1 1 erasure ecprofile || return 1
    ceph osd pool set ecpool allow_ec_optimizations true || return 1
    wait_for_clean || return 1

    # EC pools of crimson OSDs do not split reads yet
    ceph osd pool ls detail | grep "'rep'" | grep -q split_reads || return 1
    ceph osd pool ls detail | grep "'ecpool'" | grep -q split_reads && return 1

    CEPH_ARGS="$CEPH_ARGS --debug-objecter=20 --log-file=$dir/client.log" \
        ceph_test_rados --pool rep --max-ops 2000 --objects 50 \
        --max-in-flight 16 --size 65536 --min-stride-size 4096 \
        --max-stride-size 16384 --op read 100 --op write 50 \
        --balance-reads --min-split-size 4096 --no-omap \
        > $dir/test_rados.out || return 1
    grep -q ': read oid' $dir/test_rados.out || return 1
    # split reads completed, so the version op worked
    grep -q ' success this=' $dir/client.log || return 1
}

main replica-split-reads "$@"
