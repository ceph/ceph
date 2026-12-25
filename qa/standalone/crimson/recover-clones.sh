#!/usr/bin/env bash
# Recovery and backfill of objects that have clones, on a replicated pool of
# crimson OSDs. An OSD that misses such an object gets the changed parts from
# another OSD, and copies the parts that it shares with a clone from the clone.
# Afterwards each object is read with each OSD down in turn, so that every copy
# has to be right.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/recover-clones.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7311" # git grep '\<7311\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=testpool
# a test can have its own values of these
OSDS="0 1 2"
SIZE=2
OSD_ARGS=

# Crimson OSDs $OSDS and a pool with one PG of $SIZE copies. Sets PG.
function setup_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true $STORE_MON_ARGS || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        run_store_osd $dir $id $OSD_ARGS --debug-osd=20 || return 1
    done
    create_pool $POOL 1 1 replicated || return 1
    ceph osd pool set $POOL size $SIZE || return 1
    # one OSD has to take the writes that the others miss
    ceph osd pool set $POOL min_size 1 || return 1
    ceph osd set noout || return 1
    wait_for_clean || return 1
    PG=$(ceph osd map $POOL obj -f json | jq -r .pgid)
    for id in $OSDS; do
        save_cmdline $dir $id || return 1
    done
}

# the command line that run_crimson_osd built, for start_osd
function save_cmdline() {
    local dir=$1
    local id=$2
    mapfile -d '' -t "CMD_$id" < /proc/$(cat $dir/osd.$id.pid)/cmdline
}

# start_osd <id> [<option>...]
function start_osd() {
    local id=$1
    shift
    local -n cmd=CMD_$id
    "${cmd[@]}" "$@" &
    wait_for_osd up $id || return 1
}

function stop_osd() {
    local dir=$1
    local id=$2
    # KILL: test the peering and recovery, not the shutdown
    kill_daemons $dir KILL osd.$id || return 1
    ceph osd down $id || return 1
    wait_for_osd down $id || return 1
}

function no_osd_crashed() {
    local dir=$1
    if grep -l 'Stopping all shards\|ceph_assert\|Assertion .* failed' $dir/osd.*.log; then
        echo "an OSD crashed"
        return 1
    fi
}

# how many times the OSDs have logged $2
function count_in_logs() {
    local dir=$1
    cat $dir/osd.*.log | grep -c -- "$2"
}

function make_file() {
    dd if=/dev/urandom of=$1 bs=1024 count=$2 2>/dev/null
}

# The state as the primary has it now. What 'ceph pg ls' shows is some
# seconds old.
function pg_state() {
    timeout 60 ceph pg $PG query 2>/dev/null | jq -r .state
}

# wait_for_pg_state <part of the state>
function wait_for_pg_state() {
    local i
    for ((i = 0; i < 90; i++)); do
        [[ "$(pg_state)" == *$1* ]] && return 0
        sleep 1
    done
    echo "$PG did not become $1"
    timeout 60 ceph pg ls-by-pool $POOL
    return 1
}

# same_data <file> <object> [<snapshot>]
function same_data() {
    local file=$1
    local oid=$2
    local snap=$3
    local out=$(mktemp)
    local result=0
    if ! timeout 120 rados -p $POOL ${snap:+-s $snap} get $oid $out; then
        echo "WRONG $oid ${snap:+at $snap}: cannot read it"
        result=1
    elif ! cmp $file $out; then
        echo "WRONG $oid ${snap:+at $snap}: not the right data"
        result=1
    fi
    rm -f $out
    return $result
}

# The data of the object <name> is in $dir/<name>.data, and what it had at a
# snapshot in $dir/<name>.at.<snapshot>.
function check_objects() {
    local dir=$1
    local result=0
    local file name
    for file in $dir/*.data; do
        same_data $file $(basename $file .data) || result=1
    done
    for file in $(ls $dir | grep '\.at\.'); do
        same_data $dir/$file ${file%.at.*} ${file#*.at.} || result=1
    done
    return $result
}

# Check the objects with each OSD of the PG down in turn. Look at all of them
# before failing.
function check_every_copy() {
    local dir=$1
    local result=0
    local id
    for id in $(get_osds $POOL obj); do
        echo "without osd.$id"
        stop_osd $dir $id || return 1
        wait_for_peered || return 1
        check_objects $dir || result=1
        start_osd $id || return 1
        wait_for_clean || return 1
    done
    return $result
}

# wait_for_clients <pid>...: all of them have to succeed
function wait_for_clients() {
    local result=0
    local client
    for client in "$@"; do
        wait $client || result=1
    done
    [ $result = 0 ] || echo "a write failed"
    return $result
}

# These change an object, and the file that says what it should be. Sizes and
# offsets are in KiB.

# replace <dir> <object> <size>
function replace() {
    local dir=$1
    local oid=$2
    make_file $dir/$oid.write $3
    timeout 120 rados -p $POOL put $oid $dir/$oid.write || return 1
    mv $dir/$oid.write $dir/$oid.data
}

# write_at <dir> <object> <offset> <size>
function write_at() {
    local dir=$1
    local oid=$2
    make_file $dir/$oid.write $4
    timeout 120 rados -p $POOL put $oid $dir/$oid.write \
        --offset $(($3 * 1024)) || return 1
    dd if=$dir/$oid.write of=$dir/$oid.data bs=1024 seek=$3 conv=notrunc \
        2>/dev/null || return 1
    rm $dir/$oid.write
}

# cut_to <dir> <object> <size>
function cut_to() {
    timeout 120 rados -p $POOL truncate $2 $(($3 * 1024)) || return 1
    truncate -s $(($3 * 1024)) $1/$2.data
}

# append_to <dir> <object> <size>
function append_to() {
    make_file $1/$2.write $3
    timeout 120 rados -p $POOL append $2 $1/$2.write || return 1
    cat $1/$2.write >> $1/$2.data
    rm $1/$2.write
}

# roll_back <dir> <object> <snapshot>
function roll_back() {
    timeout 120 rados -p $POOL rollback $2 $3 || return 1
    cp $1/$2.at.$3 $1/$2.data
}

# write_before_truncate <dir> <object>
#
# What a client of CephFS does if it knows of a truncate to 120 before the OSD:
# it writes 4 at the start and 4 at 180. Each write has the size and the number
# of the truncate, which the rados tool cannot send.
function write_before_truncate() {
    local dir=$1
    local oid=$2
    CEPH_CONF=$dir/ceph.conf CEPH_TEST_POOL=$POOL CEPH_TEST_OBJECT=$oid \
        timeout 120 ceph_test_rados_api_misc_pp \
        --gtest_filter=LibRadosMiscScript.WriteBeforeTruncate || return 1
    head -c 4096 /dev/zero | tr '\0' w > $dir/$oid.write
    truncate -s $((120 * 1024)) $dir/$oid.data
    dd if=$dir/$oid.write of=$dir/$oid.data conv=notrunc 2>/dev/null || return 1
    truncate -s $((180 * 1024)) $dir/$oid.data
    cat $dir/$oid.write >> $dir/$oid.data
    rm $dir/$oid.write
}

CLONED="smaller smaller_hole empty_hole larger middle end appended cut_hole \
removed_hole rolled_smaller rolled_larger rolled_omap rolled_to_omap \
cleared_omap revived truncated_hole"

# One way to change an object that has clones. The second write of those with a
# hole leaves a gap: it reads as zeros, and is not what the clone has there.
function change_cloned_object() {
    local dir=$1
    local oid=$2
    case $oid in
        *_smaller_hole) replace $dir $oid 120 && write_at $dir $oid 180 20;;
        *_rolled_smaller) roll_back $dir $oid one && write_at $dir $oid 180 20;;
        *_rolled_larger) roll_back $dir $oid one && write_at $dir $oid 60 20;;
        *_rolled_omap)
            timeout 120 rados -p $POOL setomapval $oid key value &&
                roll_back $dir $oid one
            ;;
        *_rolled_to_omap) roll_back $dir $oid one;;
        *_revived)
            timeout 120 rados -p $POOL rm $oid && roll_back $dir $oid one
            ;;
        *_cleared_omap)
            timeout 120 rados -p $POOL setomapval $oid key value &&
                timeout 120 rados -p $POOL clearomap $oid
            ;;
        *_smaller) replace $dir $oid 120;;
        *_empty_hole) replace $dir $oid 0 && write_at $dir $oid 100 20;;
        *_larger) replace $dir $oid 240;;
        *_middle) write_at $dir $oid 60 20;;
        *_end) write_at $dir $oid 200 20;;
        *_appended) append_to $dir $oid 20;;
        *_cut_hole) cut_to $dir $oid 120 && write_at $dir $oid 180 20;;
        *_truncated_hole) write_before_truncate $dir $oid;;
        *_removed_hole)
            timeout 120 rados -p $POOL rm $oid && rm $dir/$oid.data &&
                write_at $dir $oid 100 20
            ;;
        *) return 1;;
    esac
}

# for_each_object "<object>..." <command> <dir> [<argument>...]
#
# Run the command for all of the objects at a time, with the object as its
# second argument.
function for_each_object() {
    local names=$1
    local func=$2
    local dir=$3
    shift 3
    local -a clients=()
    local oid
    for oid in $names; do
        $func $dir $oid "$@" &
        clients+=($!)
    done
    wait_for_clients ${clients[@]}
}

# Recovery copies what an object shares with its clone from the clone. The
# snapset says what that is, and the PG log says what has to be recovered at
# all, so every operation has to keep both right, together with the space that
# the PG uses.
#
# snapshot <dir> <name> <object>...
function snapshot() {
    local dir=$1
    local snap=$2
    shift 2
    timeout 120 rados -p $POOL mksnap $snap || return 1
    local oid
    for oid in "$@"; do
        cp $dir/$oid.data $dir/$oid.at.$snap
    done
}

# put_cloned_objects <dir> <object>...: with the snapshots "one" and "two"
function put_cloned_objects() {
    local dir=$1
    shift
    local names=$*
    local smaller=$(printf '%s\n' "$@" | grep '_rolled_smaller$')
    local larger=$(printf '%s\n' "$@" | grep '_rolled_larger$')
    local omap=$(printf '%s\n' "$@" | grep '_rolled_to_omap$')
    local oid
    for_each_object "$names" replace $dir 200 || return 1
    for_each_object "$smaller" replace $dir 100 || return 1
    for oid in $omap; do
        timeout 120 rados -p $POOL setomapval $oid key value || return 1
    done
    snapshot $dir one "$@" || return 1
    for oid in $omap; do
        timeout 120 rados -p $POOL rm $oid || return 1
    done
    for_each_object "$names" replace $dir 200 || return 1
    # Not 100: the scrub sees only the sum for the PG, and what a rollback to a
    # larger and one to a smaller snapshot count wrong must not cancel out.
    for_each_object "$larger" replace $dir 120 || return 1
    snapshot $dir two "$@" || return 1
}

# The object really shares most of its data with two clones, and one of them
# with the other. Whoever misses all of that has to copy from a clone.
function make_shared_object() {
    local dir=$1
    replace $dir shared 200 || return 1
    snapshot $dir three shared || return 1
    write_at $dir shared 60 20 || return 1
    snapshot $dir four shared || return 1
    write_at $dir shared 100 20 || return 1
}

# After the recovery: this test says something, and all copies are right.
function check_cloned_objects() {
    local dir=$1
    local copied=$(count_in_logs $dir 'submit_push_complete: clone_range')
    echo "$copied ranges were copied from a clone"
    if [ $copied = 0 ]; then
        echo "SETUP FAILED: nothing was copied from a clone"
        return 1
    fi

    local result=0
    pg_deep_scrub $PG || result=1
    local errors=$(ceph --format json pg dump pgs 2>/dev/null | \
        jq ".pg_stats[] | select(.pgid == \"$PG\") | .stat_sum.num_scrub_errors")
    if [ "$errors" != 0 ]; then
        echo "WRONG: the scrub found $errors errors"
        timeout 120 rados list-inconsistent-obj $PG --format=json-pretty
        grep -h '\[ERR\]' $dir/osd.*.log | tail -n 20
        result=1
    fi
    # the scrub corrects these without an error if it finds nothing else
    if grep -h ': stat mismatch, got' $dir/osd.*.log; then
        echo "WRONG: the statistics of the PG"
        result=1
    fi
    check_every_copy $dir || result=1
    no_osd_crashed $dir || result=1
    return $result
}

# recovery_of_cloned_objects <dir> <position of the OSD that is down>
function recovery_of_cloned_objects() {
    local dir=$1
    local position=$2

    setup_cluster $dir || return 1
    # changed before the OSD goes down, and while it is down
    local early=$(printf 'early_%s ' $CLONED)
    local late=$(printf 'late_%s ' $CLONED)
    put_cloned_objects $dir $early $late shared || return 1
    for_each_object "$early" change_cloned_object $dir || return 1
    wait_for_clean || return 1

    local -a acting=($(get_osds $POOL obj))
    local id=${acting[$position]}
    echo "acting ${acting[*]}: osd.$id misses the changes"
    stop_osd $dir $id || return 1
    wait_for_peered || return 1
    for_each_object "$early" write_at $dir 0 4 || return 1
    for_each_object "$late" change_cloned_object $dir || return 1
    make_shared_object $dir || return 1
    start_osd $id || return 1
    wait_for_clean || return 1
    check_cloned_objects $dir || return 1
}

function TEST_recovery_of_cloned_objects_on_primary() {
    recovery_of_cloned_objects $1 0
}

function TEST_recovery_of_cloned_objects_on_replica() {
    recovery_of_cloned_objects $1 1
}

# With these a backfill scans the PG once, queues the pushes of all objects,
# and then does 10 of them in a second. There is no osd_recovery_sleep in
# crimson, but mClock can limit a class to a part of the capacity.
SLOW_BACKFILL="--osd-backfill-scan-min=1000 --osd-backfill-scan-max=1000 \
--osd-op-queue=mclock_scheduler --osd-mclock-profile=custom \
--osd-mclock-scheduler-background-best-effort-lim=1 \
--osd-mclock-max-capacity-iops-hdd=10 --osd-mclock-max-capacity-iops-ssd=10"

# A backfill pushes whole objects, whatever the PG log says. It copies from the
# clones that are behind it, which the newest one is not when the object itself
# is pushed. So the objects have one more snapshot, and share nearly all with
# the clone before that. The pushes are slow, to have that clone there in time.
function TEST_backfill_of_cloned_objects() {
    local dir=$1

    # a short log, or the new OSD gets the objects by recovery from the log
    local OSD_ARGS="$SLOW_BACKFILL --osd-min-pg-log-entries=1 --osd-max-pg-log-entries=2 --osd-pg-log-trim-min=1"
    setup_cluster $dir || return 1
    local names=$(printf 'moved_%s ' $CLONED)
    put_cloned_objects $dir $names shared || return 1
    for_each_object "$names" write_at $dir 0 4 || return 1
    snapshot $dir between $names || return 1
    for_each_object "$names" change_cloned_object $dir || return 1
    make_shared_object $dir || return 1

    local -a acting=($(get_osds $POOL obj))
    echo "acting ${acting[*]}: moving a copy away from osd.${acting[1]}"
    ceph osd out ${acting[1]} || return 1
    wait_for_pg_state backfill || return 1
    wait_for_clean || return 1
    check_cloned_objects $dir || return 1
}

# check_statistics <dir> <what has changed them>
#
# A scrub counts the objects and what they are, and corrects the statistics of
# the PG. It only logs that, if it finds nothing else.
function check_statistics() {
    local dir=$1
    local message=': stat mismatch, got'
    local before=$(count_in_logs $dir "$message")
    pg_deep_scrub $PG || return 1
    if [ $(count_in_logs $dir "$message") != $before ]; then
        grep -h "$message" $dir/osd.*.log | tail -n 1
        echo "WRONG: the statistics of the PG after $2"
        return 1
    fi
}

# The PG counts its objects that have an omap. A scrub after each change: what
# one counts too much and another one too little would cancel out.
function TEST_statistics_of_omap_objects() {
    local dir=$1
    local result=0

    setup_cluster $dir || return 1
    replace $dir cleared 4 || return 1
    timeout 120 rados -p $POOL setomapval cleared key value || return 1
    timeout 120 rados -p $POOL clearomap cleared || return 1
    check_statistics $dir "an omap was cleared" || result=1

    replace $dir without 4 || return 1
    snapshot $dir one without || return 1
    timeout 120 rados -p $POOL setomapval without key value || return 1
    roll_back $dir without one || return 1
    check_statistics $dir "a rollback to a snapshot without an omap" || result=1

    replace $dir with 4 || return 1
    timeout 120 rados -p $POOL setomapval with key value || return 1
    snapshot $dir two with || return 1
    timeout 120 rados -p $POOL rm with || return 1
    replace $dir with 4 || return 1
    roll_back $dir with two || return 1
    check_statistics $dir "a rollback to a snapshot with an omap" || result=1

    no_osd_crashed $dir || result=1
    return $result
}

main recover-clones "$@"
