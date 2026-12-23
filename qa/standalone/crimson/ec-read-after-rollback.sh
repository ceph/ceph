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
# The other way round, a shard must not do a write before a read that it
# received earlier: see write_after_read_test().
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
K=2
STRIPE_UNIT=16K
# The more rollbacks the shard has to do, the later the last of them is done.
OBJECTS=24

# Crimson OSDs $OSDS on object store $2, and a k=$K m=1 pool with one PG, so
# that the same OSD has shard 1 of all objects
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
        # A stopped shard does not renew the read lease. It must not run out
        # during a test: all requests would wait then.
        run_crimson_osd $dir $id "${store_args[@]}" \
            --crimson-reactor-backend=epoll --debug-osd=20 \
            --osd_pool_default_read_lease_ratio=10 || return 1
    done
    # the first $STRIPE_UNIT of an object are on shard 0, the next on shard 1
    ceph osd erasure-code-profile set ecprofile k=$K m=1 stripe_unit=$STRIPE_UNIT \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure ecprofile || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size $K || return 1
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

# Has the OSD booted since it was up from epoch $2? An empty epoch does not
# tell: the command has failed.
function has_booted() {
    local now=$(up_from $1)
    [ -n "$now" ] && [ -n "$2" ] && [ "$now" != "$2" ]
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
            has_booted $id ${before[$id]} && break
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

# how many EC writes osd.$2 has started as the primary
function writes_started() {
    grep -c 'start_rmw op=' $1/osd.$2.log
}

# how many sub-writes have waited for a read on osd.$2
function writes_held() {
    grep -c 'waiting for earlier sub-reads' $1/osd.$2.log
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
        ceph osd down --definitely-dead $id || return 1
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

# The primary reads for a write as soon as it gets it, but sends the writes of a
# PG in order. With shard 0 down, so that the primary has the parity:
#
# 1. Stop shard 2, and write to shard 2 of an object. The read for that does
#    not end.
# 2. Write 4 KiB to shard 1 of each of the other objects. That needs only the
#    old data of shard 1 and of the parity. The primary has it in its cache,
#    from another write before step 1, but does not send these writes before the
#    first one. If it had to read, step 3 could not read before that read ends,
#    and the reads of a PG end in order.
# 3. Stop shard 1, and write all of shard 2 of each object. For the new parity
#    the primary has to rebuild shard 0, and so it reads the three others.
# 4. Let shard 2 go on. The primary sends the writes of steps 1 and 2.
# 5. Let shard 1 go on. It finds the reads of step 3, and behind them the
#    writes of step 2. The primary has read the parity before step 2 wrote to
#    it, so shard 1 must do the same.
#
# If it does not, the data of shard 0 is lost. Without the order only SeaStore
# is likely to fail: it starts a read again if a write gets in its way. In
# BlueStore the write waits for a read that has started.
#
# With $3 "apart", step 3 only writes the second half of shard 2. Then its reads
# have nothing to do with the writes of step 2, and these must not wait.
function write_after_read_test() {
    local dir=$1
    local store=$2
    local apart=$3
    local OSDS="0 1 2 3"
    local K=3
    # the larger the reads of step 3, the longer they take
    local STRIPE_UNIT=256K
    local chunk=$((256 * 1024))

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about the order of reads and writes"
        return 1
    fi
    head -c $((3 * chunk)) /dev/urandom > $dir/old
    head -c 4096 /dev/urandom > $dir/4k
    head -c 4096 /dev/urandom > $dir/4k.before
    local step3_offset=$((2 * chunk))
    [ -z "$apart" ] || step3_offset=$((2 * chunk + chunk / 2))
    head -c $((3 * chunk - step3_offset)) /dev/urandom > $dir/step3
    cp $dir/old $dir/expected
    dd if=$dir/4k of=$dir/expected bs=4096 seek=$((chunk / 4096)) \
        conv=notrunc 2>/dev/null || return 1
    dd if=$dir/step3 of=$dir/expected bs=4096 seek=$((step3_offset / 4096)) \
        conv=notrunc 2>/dev/null || return 1
    local i
    for ((i = 1; i <= OBJECTS; i++)); do
        timeout 60 rados -p $POOL put obj$i $dir/old || return 1
    done
    timeout 60 rados -p $POOL put other $dir/old || return 1

    local -a acting=($(get_osds $POOL obj1))
    kill_daemons $dir KILL osd.${acting[0]} || return 1
    ceph osd down --definitely-dead ${acting[0]} || return 1
    wait_for_osd down ${acting[0]} || return 1
    wait_for_peered || return 1
    local primary=${acting[3]}
    local frozen=${acting[1]}
    # so that it has to read from the disk
    kill_daemons $dir KILL osd.$frozen || return 1
    start_osds $frozen || return 1
    wait_for_peered || return 1
    if [ $(get_primary $POOL obj1) != $primary ]; then
        echo "SETUP FAILED: the primary does not have the parity"
        return 1
    fi
    # what step 2 will replace, for the cache of the primary
    for ((i = 1; i <= OBJECTS; i++)); do
        timeout 60 rados -p $POOL put obj$i $dir/4k.before --offset $chunk || return 1
    done

    local -a clients=()
    local before=$(reads_sent $dir $primary)
    kill -STOP $(cat $dir/osd.${acting[2]}.pid) || return 1
    timeout 240 rados -p $POOL put other $dir/4k --offset $((2 * chunk)) &
    clients+=($!)
    wait_for_count "reads sent for the first write" $((before + 1)) \
        reads_sent $dir $primary || return 1

    before=$(reads_sent $dir $primary)
    local started=$(writes_started $dir $primary)
    for ((i = 1; i <= OBJECTS; i++)); do
        timeout 240 rados -p $POOL put obj$i $dir/4k --offset $chunk &
        clients+=($!)
    done
    wait_for_count "writes to shard 1 started" $((started + OBJECTS)) \
        writes_started $dir $primary || return 1
    if [ $(reads_sent $dir $primary) != $before ]; then
        echo "SETUP FAILED: the cache does not have the data for the writes to shard 1"
        return 1
    fi

    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    before=$(reads_sent $dir $primary)
    for ((i = 1; i <= OBJECTS; i++)); do
        timeout 240 rados -p $POOL put obj$i $dir/step3 --offset $step3_offset &
        clients+=($!)
    done
    wait_for_count "reads sent to rebuild shard 0" $((before + 2 * OBJECTS)) \
        reads_sent $dir $primary || return 1

    before=$(commits $dir $primary)
    kill -CONT $(cat $dir/osd.${acting[2]}.pid) || return 1
    wait_for_count "writes of steps 1 and 2 on the primary" $((before + 1 + OBJECTS)) \
        commits $dir $primary || return 1

    local result=0
    local id
    # the first write does not need shard 1
    for id in ${clients[@]:1}; do
        if ! kill -0 $id; then
            echo "SETUP FAILED: a request completed without shard 1"
            result=1
        fi
    done
    before=$(writes_held $dir $frozen)
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    for id in ${clients[@]}; do
        if ! wait $id; then
            echo "WRONG a request failed after the stopped shards went on"
            result=1
        fi
    done
    [ $result = 0 ] || return 1

    local held=$(($(writes_held $dir $frozen) - before))
    # With 0 the reads of step 3 may have been done before the writes came. Then
    # good data proves nothing. SeaStore must hold some of the writes, unless
    # the reads are of something else.
    echo "$store: $held of $OBJECTS writes of step 2 waited for a read of step 3"
    if [ -n "$apart" ]; then
        if [ $held != 0 ]; then
            echo "WRONG $held writes waited for reads of something else"
            result=1
        fi
    elif [ $store = seastore ] && [ $held = 0 ]; then
        echo "SETUP FAILED: no write of step 2 met a read of step 3"
        result=1
    fi

    # shard 0 is still down, so this uses the parity
    check_objects $dir || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_write_after_read_bluestore() {
    write_after_read_test $1 bluestore
}

function TEST_write_after_read_seastore() {
    write_after_read_test $1 seastore
}

function TEST_write_and_read_apart_bluestore() {
    write_after_read_test $1 bluestore apart
}

function TEST_write_and_read_apart_seastore() {
    write_after_read_test $1 seastore apart
}

main ec-read-after-rollback "$@"
