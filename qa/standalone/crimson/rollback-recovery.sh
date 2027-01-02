#!/usr/bin/env bash
#
# Standalone tests for client rollbacks during recovery on Crimson OSDs.
#
# Run with:
#   cd build && ../qa/run-standalone.sh crimson/rollback-recovery.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

POOL=foo
# the background client of the running test, if any
CLIENT=

# a client left over from a failed test would join the next test's cluster
function _kill_client() {
    if [ -n "$CLIENT" ]; then
        kill $CLIENT 2>/dev/null
        wait $CLIENT 2>/dev/null
        CLIENT=
    fi
}

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7226" # git grep '\<7226\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || { _kill_client; teardown $dir; return 1; }
        _kill_client
        teardown $dir || return 1
    done
}

# wait for the (only) PG to be in a state that includes $1
function _wait_for_pg_state() {
    local i
    for ((i = 0; i < 120; i++)); do
        ceph pg dump pgs --format=json 2>/dev/null | \
            jq -e ".pg_stats[0].state | split(\"+\") | index(\"$1\")" > /dev/null && return 0
        sleep 0.5
    done
    return 1
}

# Roll an object back to a snap that is newer than its last modification, i.e.
# one that resolves to the head, while a clone of that object is being
# recovered.
#
# The rollback holds the lock on the head when the recovery of the clone asks
# for it, for reading. The rollback must not then wait for that same lock.
#
# $2: the last modification, which creates the clone: "write" or "delete"
function _rollback_to_head_during_clone_recovery() {
    local dir=$1
    local last_op=$2
    local osd_args="--osd-objectstore=seastore"

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for id in 0 1 ; do
        run_crimson_osd $dir $id $osd_args || return 1
    done
    create_pool $POOL 1 1 || return 1
    ceph osd pool set $POOL size 2 || return 1
    ceph osd pool set $POOL min_size 1 || return 1
    wait_for_clean || return 1

    dd if=/dev/urandom of=$dir/first bs=64K count=1 || return 1
    dd if=/dev/urandom of=$dir/second bs=64K count=1 || return 1
    rados -p $POOL put obj $dir/first || return 1
    rados -p $POOL mksnap snap1 || return 1

    # have both the clone and the head missing on the replica
    local primary=$(get_primary $POOL obj)
    local replica=$(get_not_primary $POOL obj)
    kill_daemons $dir TERM osd.$replica || return 1
    ceph osd down $replica || return 1
    if [ $last_op = write ]; then
        rados -p $POOL put obj $dir/second || return 1
    else
        rados -p $POOL rm obj || return 1
    fi
    rados -p $POOL mksnap snap2 || return 1

    # hold the recovery, until the rollback has locked the head
    ceph config set osd osd_max_backfills 0 || return 1
    activate_osd $dir $replica $osd_args || return 1
    _wait_for_pg_state recovery_wait || return 1

    # the injected delay is between the locking of the head and the execution
    # of the op
    ceph config set osd.$primary osd_debug_inject_dispatch_delay_duration 8 || return 1
    ceph config set osd.$primary osd_debug_inject_dispatch_delay_probability 1 || return 1
    sleep 2
    timeout 60 rados -p $POOL rollback obj snap2 &
    CLIENT=$!
    sleep 2
    ceph config set osd osd_max_backfills 1 || return 1
    _wait_for_pg_state recovering || return 1
    # the recovery had started before the rollback was executed
    kill -0 $CLIENT || return 1

    wait $CLIENT || return 1
    CLIENT=
    ceph config set osd.$primary osd_debug_inject_dispatch_delay_probability 0 || return 1
    wait_for_clean || return 1

    # the rollback should have changed nothing
    if [ $last_op = write ]; then
        rados -p $POOL get obj $dir/head || return 1
        cmp $dir/head $dir/second || return 1
    else
        expect_failure $dir "No such file" rados -p $POOL get obj $dir/head || return 1
    fi
    rados -p $POOL -s snap1 get obj $dir/clone || return 1
    cmp $dir/clone $dir/first || return 1
}

function TEST_rollback_to_head_during_clone_recovery() {
    _rollback_to_head_during_clone_recovery $1 write || return 1
}

function TEST_rollback_to_deleted_head_during_clone_recovery() {
    _rollback_to_head_during_clone_recovery $1 delete || return 1
}

main rollback-recovery "$@"
