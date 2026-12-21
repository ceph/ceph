#!/usr/bin/env bash
#
# A PG is marked laggy when its read lease expires: the primary then blocks
# the client operations until the lease is renewed. A cluster-log warning is
# only issued if the PG is still laggy osd_pg_laggy_complaint_time seconds
# after it was marked. Check that a PG that is laggy for a short while is not
# reported, and that a PG that stays laggy is reported exactly once.
#
# The PG is made laggy by stopping (SIGSTOP) its replica, which then no longer
# acknowledges the read lease. 'nodown' keeps the stopped OSD in the acting
# set: a new interval would clear the laggy state.

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

POOL=test
OBJ=obj
# the read lease is osd_heartbeat_grace (20s) times this ratio
LEASE_RATIO=0.25
LEASE=5

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7168" # git grep '\<7168\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function setup_cluster() {
    local dir=$1
    local complaint_time=$2

    run_mon $dir a --osd_pool_default_size=2 || return 1
    run_mgr $dir x || return 1
    for osd in 0 1 ; do
        run_osd $dir $osd \
            --osd_pool_default_read_lease_ratio=$LEASE_RATIO \
            --osd_pg_laggy_complaint_time=$complaint_time || return 1
    done
    create_pool $POOL 1 1 || return 1
    wait_for_clean || return 1
    rados -p $POOL put $OBJ /etc/passwd || return 1
    ceph osd set nodown || return 1
}

function pg_state() {
    local pgid=$1

    ceph --format json pg $pgid query 2>/dev/null | jq -r '.state'
}

function wait_for_pg_laggy() {
    local pgid=$1
    local expected=$2  # 'true' or 'false'

    for i in $(seq 1 30) ; do
        local laggy=false
        pg_state $pgid | grep -q laggy && laggy=true
        test $laggy = $expected && return 0
        sleep 1
    done
    echo "PG $pgid: timed out waiting for laggy=$expected ($(pg_state $pgid))"
    return 1
}

function laggy_warnings() {
    ceph log last 1000 debug cluster | grep -c 'marked LAGGY'
}

#
# stop the replica of the PG, and send a read to the primary after the read
# lease has expired: the PG is marked laggy and the read is blocked.
# Sets 'replica_pid' and 'reader_pid'.
#
function make_pg_laggy() {
    local dir=$1
    local pgid=$2

    local replica=$(get_not_primary $POOL $OBJ)
    replica_pid=$(cat $dir/osd.$replica.pid)
    kill -STOP $replica_pid || return 1
    sleep $((LEASE + 1))
    timeout 120 rados -p $POOL get $OBJ $dir/$OBJ.out &
    reader_pid=$!
    wait_for_pg_laggy $pgid true || return 1
}

# resume the replica: the lease is renewed and the blocked read completes
function resume_replica() {
    local pgid=$1

    kill -CONT $replica_pid || return 1
    wait $reader_pid || return 1
    wait_for_pg_laggy $pgid false || return 1
}

function TEST_laggy_short_no_warning() {
    local dir=$1

    setup_cluster $dir 300 || return 1
    local pgid=$(get_pg $POOL $OBJ)

    make_pg_laggy $dir $pgid || return 1
    # laggy for a few seconds: much less than the complaint time
    sleep 3
    resume_replica $pgid || return 1

    # the OSD noted that the PG was laggy, but did not warn about it
    local primary=$(get_primary $POOL $OBJ)
    grep -q "PG $pgid marked LAGGY" $dir/osd.$primary.log || return 1
    sleep 5 # for a warning, if (wrongly) sent, to reach the cluster log
    test "$(laggy_warnings)" = 0 || return 1
}

function TEST_laggy_prolonged_warning() {
    local dir=$1

    setup_cluster $dir 2 || return 1
    local pgid=$(get_pg $POOL $OBJ)

    make_pg_laggy $dir $pgid || return 1
    # the PG stays laggy for longer than the complaint time
    local warned=false
    for i in $(seq 1 30) ; do
        if test "$(laggy_warnings)" != 0 ; then
            warned=true
            break
        fi
        sleep 1
    done
    $warned || return 1
    ceph log last 1000 debug cluster | \
        grep "PG $pgid still marked LAGGY after .*; acting \[" || return 1
    # still laggy: no more warnings for this PG
    sleep 5
    resume_replica $pgid || return 1
    test "$(laggy_warnings)" = 1 || return 1
}

main osd-laggy-warning "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && \
#    ../qa/run-standalone.sh osd-laggy-warning.sh"
# End:
