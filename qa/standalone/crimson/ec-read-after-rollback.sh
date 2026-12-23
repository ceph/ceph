#!/usr/bin/env bash
# A shard must not answer a read for a partial write with data from before a
# write that it received earlier. The primary would compute the parity from
# data that is gone. Nobody notices until a shard is lost and its data is
# rebuilt from that parity.
#
# The primary usually has the data of recent writes in its cache, but not that
# of an object that was just rolled back to a snapshot. So stop one shard with
# SIGSTOP, roll objects back, and write a part of each. When the shard goes on
# it finds all the rollbacks, and behind them a read of each object.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-read-after-rollback.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7244" # git grep '\<7244\>' : there must be only one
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
# The more rollbacks the shard has to do, the later the last of them is done.
OBJECTS=24

# Three crimson OSDs on object store $2, and a k=2 m=1 pool with one PG, so
# that the same OSD has shard 1 of all objects
function setup_cluster() {
    local dir=$1
    local store=$2

    local -a store_args=(--osd-objectstore=$store)
    if [ $store = seastore ]; then
        store_args+=(--seastore-device-size=8G)
    fi
    # the monitors take overwrites on BlueStore only
    run_mon $dir a --osd_pool_default_crimson=true \
        --mon-debug-no-require-bluestore-for-ec-overwrites=true || return 1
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

    # A stopped OSD misses its heartbeats. No OSD may go down unless the test
    # says so. This stays set until the end.
    ceph osd set noout || return 1
    ceph osd set nodown || return 1
    save_command_lines $dir
}

# the OSD's command line, as run_crimson_osd built it
declare -A OSD_CMDLINE

function save_command_lines() {
    local dir=$1
    local id
    for id in $OSDS; do
        local -a cmd
        mapfile -d '' cmd < /proc/$(cat $dir/osd.$id.pid)/cmdline
        OSD_CMDLINE[$id]=$(printf '%q ' "${cmd[@]}")
    done
}

function up_from() {
    ceph osd dump -f json | jq ".osds[] | select(.osd == $1) | .up_from"
}

# Wait for each to boot: with nodown set, the map can call it up all along.
function start_osds() {
    local -A before
    local id
    for id in "$@"; do
        before[$id]=$(up_from $id)
        eval "${OSD_CMDLINE[$id]}" '&'
    done
    for id in "$@"; do
        local i
        for ((i = 0; i < 90; i++)); do
            [ "$(up_from $id)" != ${before[$id]} ] && break
            sleep 1
        done
        if [ $i = 90 ]; then
            echo "osd.$id did not boot"
            return 1
        fi
    done
}

function no_osd_crashed() {
    local dir=$1
    if grep -l 'Stopping all shards\|ceph_assert\|Assertion .* failed' $dir/osd.*.log; then
        echo "WRONG an OSD crashed"
        return 1
    fi
}

# how many sub-writes osd.$2 has committed
function commits() {
    grep -c 'transaction commited!' $1/osd.$2.log
}

# how many reads osd.$2 has sent to other shards
function reads_sent() {
    grep -c 'do_read_op: will send msg' $1/osd.$2.log
}

# wait_for_count <what> <number> <command>...: until it prints that number
function wait_for_count() {
    local what=$1
    local expected=$2
    shift 2
    local i
    for ((i = 0; i < 300; i++)); do
        [ $("$@") -ge $expected ] && return 0
        sleep 0.2
    done
    echo "SETUP FAILED: $what: $("$@") after 60 seconds, not $expected"
    return 1
}

# check_objects <dir>: compare each with $dir/expected
function check_objects() {
    local dir=$1
    local result=0
    local i
    for ((i = 1; i <= OBJECTS; i++)); do
        if ! timeout 60 rados -p $POOL get obj$i $dir/out; then
            echo "WRONG obj$i: cannot read it"
            result=1
        elif ! cmp $dir/expected $dir/out; then
            echo "WRONG obj$i: wrong data"
            result=1
        fi
    done
    return $result
}

function read_after_rollback_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about the order of reads and writes"
        return 1
    fi
    dd if=/dev/urandom of=$dir/snapped bs=1024 count=64 2>/dev/null
    dd if=/dev/urandom of=$dir/later bs=1024 count=64 2>/dev/null
    dd if=/dev/urandom of=$dir/4k bs=1024 count=4 2>/dev/null
    cp $dir/snapped $dir/expected
    dd if=$dir/4k of=$dir/expected bs=1024 seek=8 conv=notrunc 2>/dev/null || return 1

    local i
    for ((i = 1; i <= OBJECTS; i++)); do
        timeout 60 rados -p $POOL put obj$i $dir/snapped || return 1
    done
    timeout 60 rados -p $POOL mksnap snap1 || return 1
    for ((i = 1; i <= OBJECTS; i++)); do
        timeout 60 rados -p $POOL put obj$i $dir/later || return 1
    done
    if [ "$(timeout 60 rados -p $POOL listsnaps obj1 | grep -c '^[0-9]')" != 1 ]; then
        echo "SETUP FAILED: the write after the snapshot did not make a clone"
        return 1
    fi

    local -a acting=($(get_osds $POOL obj1))
    local primary=${acting[0]}
    local frozen=${acting[1]}
    # Let the last write become idle, so that its roll-forward is not counted.
    local before=$(commits $dir $primary)
    timeout 60 rados -p $POOL put other $dir/later || return 1
    wait_for_count "commits of a write and its roll-forward" $((before + 2)) \
        commits $dir $primary || return 1

    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    local -a clients=()
    before=$(commits $dir $primary)
    for ((i = 1; i <= OBJECTS; i++)); do
        timeout 240 rados -p $POOL rollback obj$i snap1 &
        clients+=($!)
    done
    wait_for_count "rollbacks on the primary" $((before + OBJECTS)) \
        commits $dir $primary || return 1

    # This changes shard 0 and the parity, which needs the data of shard 1.
    before=$(reads_sent $dir $primary)
    for ((i = 1; i <= OBJECTS; i++)); do
        timeout 240 rados -p $POOL put obj$i $dir/4k --offset 8192 &
        clients+=($!)
    done
    wait_for_count "reads sent to the stopped shard" $((before + OBJECTS)) \
        reads_sent $dir $primary || return 1

    local result=0
    local id
    for id in ${clients[@]}; do
        if ! kill -0 $id; then
            echo "SETUP FAILED: a request completed without the stopped shard"
            result=1
        fi
    done
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    for id in ${clients[@]}; do
        if ! wait $id; then
            echo "WRONG a request failed after the stopped shard went on"
            result=1
        fi
    done
    [ $result = 0 ] || return 1

    check_objects $dir || result=1
    # Only this uses the parity: read without each OSD in turn.
    for id in $OSDS; do
        echo "without osd.$id"
        kill_daemons $dir KILL osd.$id || return 1
        ceph osd down $id || return 1
        wait_for_osd down $id || return 1
        wait_for_peered || return 1
        check_objects $dir || result=1
        start_osds $id || return 1
        wait_for_clean || return 1
    done
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_read_after_rollback_bluestore() {
    read_after_rollback_test $1 bluestore
}

function TEST_read_after_rollback_seastore() {
    read_after_rollback_test $1 seastore
}

main ec-read-after-rollback "$@"
