#!/usr/bin/env bash
# A write to an EC pool that first has to read is sent to the shards when the
# read is done. If the interval changes before that, the write is dropped and
# the client's request is executed again. The PG must count it once.
#
# The read is held up by stopping one shard with SIGSTOP.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-write-stats.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7246" # git grep '\<7246\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=ecpool

function start_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_store_osd $dir $id --debug-osd=20 || return 1
    done
    # The first 16 KiB of an object are on shard 0, the next on shard 1.
    ceph osd erasure-code-profile set ecprofile k=2 m=1 stripe_unit=16K \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure ecprofile || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1
    # A stopped OSD misses its heartbeats, but it must stay in the PG.
    ceph osd set nodown || return 1
}

function interval() {
    timeout 60 ceph pg $1 query | jq .info.history.same_interval_since
}

# new_interval <pg>: returns when the PG is clean again
function new_interval() {
    local pg=$1
    local before=$(interval $pg)
    ceph pg repeer $pg || return 1
    local i
    for ((i = 0; i < 60; i++)); do
        [ "$(interval $pg)" -gt "$before" ] && break
        sleep 1
    done
    [ $i -lt 60 ] || return 1
    wait_for_clean || return 1
}

# wait_for_bytes <number>: until the PG reports that its objects have so many
function wait_for_bytes() {
    local expected=$1
    local i n
    for ((i = 0; i < 30; i++)); do
        flush_pg_stats || return 1
        n=$(ceph pg ls-by-pool $POOL -f json |
                jq '[.pg_stats[].stat_sum.num_bytes] | add')
        [ "$n" = "$expected" ] && return 0
        sleep 1
    done
    echo "the PG counts $n bytes, not $expected"
    return 1
}

function TEST_dropped_write_is_counted_once() {
    local dir=$1

    if ! start_cluster $dir; then
        echo "SETUP FAILED: this says nothing about the stats"
        return 1
    fi
    # it ends in the middle of a page of shard 1
    head -c 21384 /dev/urandom > $dir/old
    head -c 1000 /dev/urandom > $dir/tail
    cat $dir/old $dir/tail > $dir/new
    timeout 120 rados -p $POOL put obj $dir/old || return 1
    local pg=$(get_pg $POOL obj)
    # the OSD forgets what it has cached of the object
    if ! new_interval $pg || ! wait_for_bytes 21384; then
        echo "SETUP FAILED: the stats are wrong before the test"
        return 1
    fi

    local -a acting=($(get_osds $POOL obj))
    local log=$dir/osd.${acting[0]}.log
    local stopped=$(cat $dir/osd.${acting[1]}.pid)
    local before=$(grep -c 'hoid=.*:::obj:head starting' $log)
    kill -STOP $stopped || return 1
    timeout 240 rados -p $POOL append obj $dir/tail &
    local client=$!
    local i
    for ((i = 0; i < 100; i++)); do
        [ $(grep -c 'hoid=.*:::obj:head starting' $log) -gt $before ] && break
        sleep 0.2
    done
    if [ $i = 100 ] || ! kill -0 $client; then
        kill -CONT $stopped
        echo "SETUP FAILED: the write does not wait for the stopped shard"
        return 1
    fi
    ceph pg repeer $pg || return 1
    # the OSDs get the new map while the shard still does not answer
    sleep 5
    kill -CONT $stopped || return 1

    local result=0
    if ! wait $client; then
        echo "WRONG obj: the write failed"
        return 1
    fi
    wait_for_clean || return 1
    timeout 60 rados -p $POOL get obj $dir/out || return 1
    if ! cmp $dir/new $dir/out; then
        echo "WRONG obj: wrong data"
        result=1
    fi
    if ! wait_for_bytes 22384; then
        echo "WRONG obj: the write is not counted once"
        result=1
    fi
    return $result
}

main ec-write-stats "$@"
