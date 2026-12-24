#!/usr/bin/env bash
# When an EC pool becomes idle, the primary tells the shards that logged the
# last write that they will not have to undo it any more. A shard that logged
# the write but had nothing to change must be told as well. Otherwise it keeps
# the write as one that can be undone for as long as the PG is idle.
#
# Usually such a shard does not even get the log entry. It does after an
# operation that failed: that is logged on every shard without a write, and
# the next write then goes to every shard.
#
# Nothing but the log of the OSDs shows this, so count the sub-writes there.
#
# This happens after each write if there is no other, so it must also be cheap
# with a long PG log.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-roll-forward.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7243" # git grep '\<7243\>' : there must be only one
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

POOL=ecpool
OSDS="0 1 2"

# Three crimson OSDs on object store $2, and a k=2 m=1 pool with one PG
function setup_cluster() {
    local dir=$1
    local store=$2

    local -a store_args=(--osd-objectstore=$store)
    if [ $store = seastore ]; then
        store_args+=(--seastore-device-size=8G)
    fi
    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        run_crimson_osd $dir $id "${store_args[@]}" \
            --crimson-reactor-backend=epoll --debug-osd=20 || return 1
    done
    # the first 16 KiB of an object are on shard 0, the next on shard 1
    ceph osd erasure-code-profile set ecprofile k=2 m=1 stripe_unit=16K \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure ecprofile || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1
}

function no_osd_crashed() {
    local dir=$1
    if grep -l 'Stopping all shards\|ceph_assert\|Assertion .* failed' $dir/osd.*.log; then
        echo "WRONG an OSD crashed"
        return 1
    fi
}

# How many sub-writes osd.$2 has committed. The order to roll the log forward
# is one as well.
function commits() {
    grep -c 'transaction commited!' $1/osd.$2.log
}

# wait_for_commits <dir> <id> <number>
function wait_for_commits() {
    local i
    for ((i = 0; i < 100; i++)); do
        [ $(commits $1 $2) -ge $3 ] && return 0
        sleep 0.2
    done
    echo "osd.$2 has committed $(commits $1 $2) sub-writes after 20 seconds, not $3"
    return 1
}

# Write 4 KiB that are on shard 0, and wait until osd.$2, the primary, has
# committed the write and its roll-forward.
function write_to_shard_0() {
    local dir=$1
    local primary=$2
    local before=$(commits $dir $primary)
    timeout 60 rados -p $POOL put obj $dir/4k --offset 8192 || return 1
    if ! wait_for_commits $dir $primary $((before + 2)); then
        echo "SETUP FAILED: no write and roll-forward on the primary"
        return 1
    fi
}

function roll_forward_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about the roll-forward"
        return 1
    fi
    dd if=/dev/urandom of=$dir/64k bs=1024 count=64 2>/dev/null
    dd if=/dev/urandom of=$dir/4k bs=1024 count=4 2>/dev/null
    local -a acting=($(get_osds $POOL obj))
    local primary=${acting[0]}
    local shard_1=${acting[1]}

    # this goes to every shard, and so does its roll-forward
    timeout 60 rados -p $POOL put obj $dir/64k || return 1
    if ! wait_for_commits $dir $primary 2 ||
       ! wait_for_commits $dir $shard_1 2; then
        echo "SETUP FAILED: no roll-forward after the first write"
        return 1
    fi

    local before=$(commits $dir $shard_1)
    write_to_shard_0 $dir $primary || return 1
    if [ $(commits $dir $shard_1) != $before ]; then
        echo "SETUP FAILED: shard 1 takes part in a write to shard 0"
        return 1
    fi

    # fails, and is logged on every shard
    if timeout 60 rados -p $POOL rm missing; then
        echo "SETUP FAILED: an object that does not exist could be removed"
        return 1
    fi
    write_to_shard_0 $dir $primary || return 1
    if ! wait_for_commits $dir $shard_1 $((before + 1)); then
        echo "SETUP FAILED: the write after the error did not go to every shard"
        return 1
    fi
    if ! wait_for_commits $dir $shard_1 $((before + 2)); then
        echo "WRONG shard 1 logged the write, but was not told to roll it forward"
        return 1
    fi

    # only one write goes to every shard
    before=$(commits $dir $shard_1)
    write_to_shard_0 $dir $primary || return 1
    if [ $(commits $dir $shard_1) != $before ]; then
        echo "WRONG shard 1 still takes part in a write to shard 0"
        return 1
    fi

    dd if=$dir/4k of=$dir/64k bs=1024 seek=8 conv=notrunc 2>/dev/null || return 1
    timeout 60 rados -p $POOL get obj $dir/out || return 1
    cmp $dir/64k $dir/out || return 1
    no_osd_crashed $dir || return 1
}

# How many blocks of the stored PG log osd.$1 has read for its transactions
function log_blocks_read() {
    ceph tell osd.$1 dump_metrics | jq '[.metrics[].cache_committed_extents
        | objects | select(.ext == "LOG_NODE" and .effort == "READ") | .value]
        | add'
}

# write_objects <number> <name>: small writes, one after the other. The log is
# rolled forward after each of them.
function write_objects() {
    timeout 300 rados -p $POOL bench 300 write -b 4096 -t 1 --max-objects $1 \
        --run-name $2 --no-cleanup > /dev/null
}

# SeaStore keeps the PG log in a list of blocks. A write must not look through
# all of them, or each write is slower than the one before.
function TEST_writes_do_not_search_the_log_seastore() {
    local dir=$1

    if ! setup_cluster $dir seastore || ! write_objects 600 fill; then
        echo "SETUP FAILED: this says nothing about the writes"
        return 1
    fi
    local primary=$(get_primary $POOL obj)
    local before=$(log_blocks_read $primary)
    write_objects 100 count || return 1
    local after=$(log_blocks_read $primary)
    if ! [ "$before" -gt 0 -a "$after" -gt "$before" ]; then
        echo "SETUP FAILED: no count of the blocks: '$before', '$after'"
        return 1
    fi
    local blocks=$(((after - before) / 100))
    echo "$blocks blocks of the log read for each write"
    if [ $blocks -gt 15 ]; then
        echo "WRONG each write reads $blocks blocks of the log"
        return 1
    fi
    no_osd_crashed $dir || return 1
}

function TEST_roll_forward_bluestore() {
    roll_forward_test $1 bluestore
}

function TEST_roll_forward_seastore() {
    roll_forward_test $1 seastore
}

main ec-roll-forward "$@"
