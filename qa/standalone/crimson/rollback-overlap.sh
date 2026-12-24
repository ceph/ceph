#!/usr/bin/env bash
#
# Standalone test: rolling back an object to a shorter snapshot on a Crimson
# OSD.
#
# The snapset lists, for each clone, the ranges that it shares with the next
# newer one (or with the head). When a rollback shortens the head, the part
# that was cut off is no longer shared, and must be removed from the overlap
# of the newest clone.
#
# The recovery of a clone uses the overlap to copy data from a neighboring
# clone, instead of sending it. If the overlap extends beyond the end of that
# neighbor:
#  - with BlueStore: the OSD aborts;
#  - with SeaStore: the recovered clone has zeros instead of the data that was
#    not copied. Reading it fails if the data digest is known, or returns the
#    wrong data otherwise.
#
# See https://tracker.ceph.com/issues/85645
#
# Run with:
#   cd build && ../qa/run-standalone.sh crimson/rollback-overlap.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

POOL=foo
OBJ=rb_obj
SHORT=65536
LONG=196608

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7174" # git grep '\<7174\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    # crimson requires msgr2
    CEPH_ARGS+="--ms-bind-msgr2=true --ms-bind-msgr1=false "
    CEPH_ARGS+="--osd_pool_default_crimson=true "

    export -n CEPH_CLI_TEST_DUP_COMMAND
    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function start_cluster() {
    local dir=$1
    local store=$2

    run_mon $dir a --osd_pool_default_size=3 || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for id in 0 1 2 ; do
        run_crimson_osd $dir $id --osd_objectstore=$store || return 1
    done
    create_pool $POOL 1 1 --autoscale_mode=off || return 1
    wait_for_clean || return 1
}

# The data that is expected in each of the snapshots, and in the head
function create_data_files() {
    local dir=$1

    head -c $SHORT /dev/urandom > $dir/snap1
    head -c $LONG /dev/urandom > $dir/snap2
    cp $dir/snap1 $dir/snap3
    head -c $SHORT /dev/urandom > $dir/head
}

# Modify an object that has the data of snap1, and that snapshot. The clones:
#   snap1: short
#   snap2: long
#   snap3: short, as the head was rolled back to snap1
function modify_and_roll_back() {
    local dir=$1

    rados -p $POOL put $OBJ $dir/snap2 || return 1
    rados -p $POOL mksnap snap2 || return 1
    rados -p $POOL rollback $OBJ snap1 || return 1
    rados -p $POOL mksnap snap3 || return 1
    rados -p $POOL put $OBJ $dir/head || return 1
}

function check_snap() {
    local dir=$1
    local snap=$2

    timeout 60 rados -p $POOL -s $snap get $OBJ $dir/out || return 1
    cmp $dir/$snap $dir/out || return 1
}

function check_data() {
    local dir=$1

    for snap in snap1 snap2 snap3 ; do
        check_snap $dir $snap || return 1
    done
    timeout 60 rados -p $POOL get $OBJ $dir/out || return 1
    cmp $dir/head $dir/out || return 1
}

# fail if any clone claims to share a range that is beyond its own end, or
# beyond the end of the next one
function check_overlaps() {
    local dir=$1

    rados -p $POOL listsnaps $OBJ --format=json > $dir/listsnaps || return 1
    jq -c '.clones[] | [.id, .size, .overlaps]' $dir/listsnaps
    local bad=$(jq -c '.clones as $c | [range(0; ($c | length) - 1) as $i |
        ([$c[$i].size, $c[$i + 1].size] | min) as $end |
        $c[$i].overlaps[]? | select(.start + .length > $end) |
        {clone: $c[$i].id, start, length, end: $end}]' $dir/listsnaps)
    if [ "$bad" != "[]" ] ; then
        echo "clone overlaps that are out of range: $bad"
        return 1
    fi
}

function check_osds_alive() {
    local dir=$1

    for id in 0 1 2 ; do
        if ! kill -0 $(cat $dir/osd.$id.pid) 2> /dev/null ; then
            echo "osd.$id is not running:"
            grep -a "_clone_range.* = -\|unexpected error\|Aborting" $dir/osd.$id.log | tail -5
            return 1
        fi
    done
}

function wait_for_pg_state() {
    local pg=$1
    local state=$2

    for i in $(seq 1 60) ; do
        ceph pg dump pgs --format=json 2> /dev/null |
            jq -r ".pg_stats[] | select(.pgid == \"$pg\") | .state" |
            grep -q "$state" && return 0
        sleep 1
    done
    echo "PG $pg did not reach state $state"
    return 1
}

function TEST_rollback_clone_overlap() {
    local dir=$1

    start_cluster $dir seastore || return 1
    create_data_files $dir
    rados -p $POOL put $OBJ $dir/snap1 || return 1
    rados -p $POOL mksnap snap1 || return 1
    modify_and_roll_back $dir || return 1
    check_data $dir || return 1
    check_overlaps $dir || return 1
}

# The Primary is down while the clones are created. Once it is back, make it
# recover the clone of snap3 before that of snap2, so that the former is
# available as a source for the latter.
function recover_clone_after_rollback() {
    local dir=$1
    local store=$2

    start_cluster $dir $store || return 1
    create_data_files $dir
    rados -p $POOL put $OBJ $dir/snap1 || return 1
    rados -p $POOL mksnap snap1 || return 1

    local pg=$(get_pg $POOL $OBJ)
    local primary=$(get_primary $POOL $OBJ)
    # The original command line is used for the restart, as the helpers in
    # ceph-helpers.sh restart a Crimson OSD that uses BlueStore as a classic one
    local -a cmdline
    mapfile -d '' cmdline < /proc/$(cat $dir/osd.$primary.pid)/cmdline
    ceph osd set noout || return 1
    kill_daemons $dir KILL osd.$primary || return 1
    ceph osd down $primary || return 1

    modify_and_roll_back $dir || return 1

    # No background recovery, as no reservation is granted. An object that is
    # accessed by a client is recovered nevertheless.
    ceph config set osd osd_mclock_override_recovery_settings true || return 1
    ceph config set osd osd_max_backfills 0 || return 1
    "${cmdline[@]}" &
    wait_for_osd up $primary || return 1
    wait_for_pg_state $pg recovery_wait || return 1
    test "$(get_primary $POOL $OBJ)" = "$primary" || return 1

    check_snap $dir snap3 || return 1
    check_snap $dir snap2
    local r=$?
    check_osds_alive $dir || return 1
    [ $r = 0 ] || return 1

    ceph config rm osd osd_max_backfills || return 1
    wait_for_clean || return 1
    check_data $dir || return 1
    pg_deep_scrub $pg || return 1
    test "$(rados list-inconsistent-obj $pg | jq '.inconsistents | length')" = "0" || return 1
}

function TEST_recover_clone_after_rollback_seastore() {
    recover_clone_after_rollback $1 seastore
}

function TEST_recover_clone_after_rollback_bluestore() {
    recover_clone_after_rollback $1 bluestore
}

main rollback-overlap "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh crimson/rollback-overlap.sh"
# End:
