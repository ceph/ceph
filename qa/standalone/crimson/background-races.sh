#!/usr/bin/env bash
# What a PG of crimson OSDs does in the background, such as a scrub, a snap
# trim or the delete of an old copy, while something changes: the scrub finds
# damage, the PG starts a new interval, or the nosnaptrim flag is set. Nothing
# may crash or hang.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/background-races.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7261" # git grep '\<7261\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=testpool
# a test can have its own values of these
PG_NUM=1
SIZE=3
OSD_ARGS=

# setup_cluster <dir> [replicated|erasure]
#
# Three crimson OSDs and a pool. Sets PG and ACTING for the object obj.
function setup_cluster() {
    local dir=$1
    local type=${2:-replicated}

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        # without the backoff, a scrub starts soon after the request
        run_store_osd $dir $id $OSD_ARGS --debug-osd=20 \
            --osd_scrub_backoff_ratio=0 || return 1
    done
    if [ $type = erasure ]; then
        ceph osd erasure-code-profile set ecprofile k=2 m=1 \
            crush-failure-domain=osd || return 1
        create_pool $POOL $PG_NUM $PG_NUM erasure ecprofile || return 1
        ceph osd pool set $POOL allow_ec_overwrites true || return 1
    else
        create_pool $POOL $PG_NUM $PG_NUM replicated || return 1
        ceph osd pool set $POOL size $SIZE || return 1
    fi
    ceph osd set noout || return 1
    wait_for_clean || return 1
    PG=$(get_pg $POOL obj)
    ACTING=($(get_osds $POOL obj))
    for id in 0 1 2; do
        save_cmdline $dir $id || return 1
    done
}

# the command line that run_crimson_osd built, for start_osd
function save_cmdline() {
    local dir=$1
    local id=$2
    mapfile -d '' -t "CMD_$id" < /proc/$(cat $dir/osd.$id.pid)/cmdline
}

function start_osd() {
    local id=$1
    local -n cmd=CMD_$id
    "${cmd[@]}" &
    wait_for_osd up $id || return 1
}

function stop_osd() {
    local dir=$1
    local id=$2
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

function make_file() {
    dd if=/dev/urandom of=$1 bs=1024 count=$2 2>/dev/null
}

# The state as the primary has it now. What 'ceph pg ls' shows is some
# seconds old.
function pg_state() {
    timeout 60 ceph pg $PG query 2>/dev/null | jq -r .state
}

# log_size <log>: for wait_for_log, which only looks at what comes later
function log_size() {
    stat -c %s $1
}

# wait_for_log <log> <size> <pattern> [<seconds>]
function wait_for_log() {
    local log=$1
    local size=$2
    local pattern=$3
    local end=$((SECONDS + ${4:-60}))
    while [ $SECONDS -lt $end ]; do
        tail -c +$((size + 1)) $log | grep -q -- "$pattern" && return 0
        sleep 0.1
    done
    echo "nothing about '$pattern' in $log"
    return 1
}

SNAPPED="snapped0 snapped1 snapped2 snapped3 snapped4 snapped5 snapped6 snapped7"

# prints how many clones the objects in SNAPPED have
function count_clones() {
    local name snaps clones=0
    for name in $SNAPPED; do
        snaps=$(timeout 60 rados -p $POOL listsnaps $name) || return 1
        # the lines that start with the id of a clone
        clones=$((clones + $(grep -c '^[0-9]' <<< "$snaps")))
    done
    echo $clones
}

function wait_for_trim() {
    local dir=$1
    local i clones
    for ((i = 0; i < 60; i++)); do
        no_osd_crashed $dir || return 1
        clones=$(count_clones) || return 1
        [ $clones = 0 ] && return 0
        sleep 2
    done
    echo "$clones clones are not trimmed, the PG is $(pg_state)"
    return 1
}

# Remove a snapshot during a repair. The snap trim waits for the end of the
# repair, but then the PG first has to recover the copies that are lost.
function trim_after_repair_test() {
    local dir=$1
    local type=$2

    # Slow enough that the snapshot goes before the end of the repair, and
    # that the trim takes several rounds.
    local OSD_ARGS="--osd_scrub_sleep=2 --osd_scrub_chunk_max=1"
    OSD_ARGS+=" --osd_shallow_scrub_chunk_max=1"
    OSD_ARGS+=" --osd_pg_max_concurrent_snap_trims=1"
    setup_cluster $dir $type || return 1

    make_file $dir/old 64
    make_file $dir/new 64
    local name
    for name in $SNAPPED; do
        timeout 120 rados -p $POOL put $name $dir/old || return 1
    done
    ceph osd pool mksnap $POOL snap1 || return 1
    for name in $SNAPPED lost0 lost1; do
        timeout 120 rados -p $POOL put $name $dir/new || return 1
    done
    # The number is that of the copy or shard: lost0 is lost on the primary.
    local n
    for n in 0 1; do
        sleep 5
        stop_osd $dir ${ACTING[$n]} || return 1
        store_op $dir ${ACTING[$n]} --force lost$n remove || return 1
        start_osd ${ACTING[$n]} || return 1
        wait_for_clean || return 1
    done
    [ "$(get_osds $POOL obj)" = "${ACTING[*]}" ] || return 1

    local log=$dir/osd.${ACTING[0]}.log
    local size=$(log_size $log)
    timeout 60 ceph pg repair $PG || return 1
    local i
    for ((i = 0; i < 60; i++)); do
        [[ "$(pg_state)" == *scrubbing* ]] && break
        sleep 0.5
    done
    timeout 60 ceph osd pool rmsnap $POOL snap1 || return 1
    wait_for_log $log $size "new removed snaps" || return 1
    if [[ "$(pg_state)" != *scrubbing* ]]; then
        echo "the repair did not run any more: this tests nothing"
        return 1
    fi
    wait_for_log $log $size "posting DoRecovery event" || return 1

    wait_for_trim $dir || return 1
    wait_for_clean || return 1
    if [[ "$(pg_state)" == *snaptrim_error* ]]; then
        echo "the PG is $(pg_state)"
        return 1
    fi
    local result=0
    for name in $SNAPPED lost0 lost1; do
        timeout 120 rados -p $POOL get $name $dir/out || result=1
        if ! cmp $dir/new $dir/out; then
            echo "$name has the wrong data"
            result=1
        fi
    done
    ceph tell 'osd.*' config set osd_scrub_sleep 0 || return 1
    pg_deep_scrub $PG || return 1
    timeout 120 rados list-inconsistent-obj $PG --format=json > $dir/inconsistent || return 1
    if [ "$(jq '.inconsistents | length' $dir/inconsistent)" != 0 ]; then
        echo "the PG is not repaired"
        cat $dir/inconsistent
        result=1
    fi
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_trim_after_repair() {
    trim_after_repair_test $1 replicated
}

function TEST_trim_after_ec_repair() {
    trim_after_repair_test $1 erasure
}

function wait_for_trim_to_stop() {
    local i state
    for ((i = 0; i < 120; i++)); do
        state=$(pg_state)
        # no state: the query failed
        [ -n "$state" ] && [[ "$state" != *snaptrim* ]] && return 0
        sleep 0.5
    done
    echo "the PG is $state"
    return 1
}

# A PG trims no snaps while the nosnaptrim flag is set. It stops if it was
# trimming, and goes on once the flag is cleared.
function TEST_nosnaptrim() {
    local dir=$1
    local pause=5

    # one object at a time, with a pause after each
    local OSD_ARGS="--osd_pg_max_concurrent_snap_trims=1"
    OSD_ARGS+=" --osd_snap_trim_sleep=$pause"
    setup_cluster $dir || return 1
    make_file $dir/old 64
    make_file $dir/new 64
    local name
    for name in $SNAPPED; do
        timeout 120 rados -p $POOL put $name $dir/old || return 1
    done
    ceph osd pool mksnap $POOL snap1 || return 1
    for name in $SNAPPED; do
        timeout 120 rados -p $POOL put $name $dir/new || return 1
    done
    local all=$(count_clones)
    [ "$all" = $(wc -w <<< "$SNAPPED") ] || return 1

    # set before the snapshot goes: the trim does not start
    local log=$dir/osd.${ACTING[0]}.log
    local size=$(log_size $log)
    ceph osd set nosnaptrim || return 1
    ceph osd pool rmsnap $POOL snap1 || return 1
    wait_for_log $log $size "new removed snaps" || return 1
    sleep $pause
    wait_for_trim_to_stop || return 1
    local clones=$(count_clones)
    if [ "$clones" != $all ]; then
        echo "only $clones of $all clones are left"
        return 1
    fi

    # set during the trim: it stops, with some of the clones left
    ceph osd unset nosnaptrim || return 1
    local i
    for ((i = 0; i < 60; i++)); do
        clones=$(count_clones) || return 1
        [ $clones -lt $all ] && break
        sleep 0.5
    done
    ceph osd set nosnaptrim || return 1
    wait_for_trim_to_stop || return 1
    clones=$(count_clones) || return 1
    if [ $clones = 0 ] || [ $clones = $all ]; then
        echo "$clones of $all clones are left"
        return 1
    fi
    sleep $((2 * pause))
    if [ "$(count_clones)" != $clones ]; then
        echo "the PG goes on, it is $(pg_state)"
        return 1
    fi

    ceph tell 'osd.*' config set osd_snap_trim_sleep 0 || return 1
    ceph osd unset nosnaptrim || return 1
    wait_for_trim $dir || return 1
    wait_for_trim_to_stop || return 1
    for name in $SNAPPED; do
        timeout 120 rados -p $POOL get $name $dir/out || return 1
        cmp $dir/new $dir/out || return 1
    done
    no_osd_crashed $dir || return 1
}

# write_parts <dir> <objects>: writes 4 KiB to each of obj0, obj1 ...
function write_parts() {
    seq 0 $(($2 - 1)) | xargs -P 8 -I N \
        timeout 120 rados -p $POOL put objN $1/data.4 --offset 4096
}

# Start new intervals while a deep scrub records the digests of objects. It
# takes the same lock as the writes, and must not keep it. Which step a new
# interval interrupts is a matter of luck, so do it several times.
function TEST_new_intervals_during_scrub() {
    local dir=$1
    local objects=200

    local OSD_ARGS="--osd_deep_scrub_update_digest_min_age=0 --osd_scrub_sleep=0.1"
    setup_cluster $dir || return 1
    make_file $dir/data.4 4
    # an object has no digest after a write of a part of it
    write_parts $dir $objects || return 1

    local -a writers=()
    local i
    for ((i = 0; i < 4; i++)); do
        (
            while [ ! -e $dir/stop ]; do
                timeout 120 rados -p $POOL put obj$((RANDOM % objects)) \
                    $dir/data.4 --offset 4096 || exit 1
            done
        ) &
        writers+=($!)
    done
    local result=0
    local log=$dir/osd.${ACTING[0]}.log
    for ((i = 0; i < 15; i++)); do
        local size=$(log_size $log)
        local try
        for ((try = 0; try < 12; try++)); do
            # fails as long as the PG is peering
            timeout 60 ceph tell $PG deep-scrub
            wait_for_log $log $size "digest update submitted" 5 && break
        done
        if [ $try = 12 ]; then
            echo "the scrub hangs"
            result=1
            break
        fi
        sleep 0.$((RANDOM % 10))
        # a new interval with the same primary
        timeout 60 ceph osd pool set $POOL min_size $((1 + i % 2)) || result=1
    done
    touch $dir/stop
    for i in ${writers[@]}; do
        if ! wait $i; then
            echo "a write failed or hangs"
            result=1
        fi
    done
    [ $result = 0 ] || return 1

    wait_for_clean || return 1
    write_parts $dir $objects || return 1
    pg_deep_scrub $PG || return 1
    no_osd_crashed $dir || return 1
}

# An OSD gets PGs back while it deletes its old copies of them. The messages
# of the primary must not wait for a copy that is about to go. The OSD takes
# five seconds for the last step of each delete, and gets the map that brings
# the PGs back meanwhile.
function TEST_osd_returns_during_delete() {
    local dir=$1
    local PG_NUM=32
    local SIZE=2
    local OSD_ARGS="--crimson_osd_debug_pg_removal_delay=5000"

    setup_cluster $dir || return 1
    make_file $dir/data.4 4
    write_parts $dir 64 || return 1

    local log=$dir/osd.2.log
    local size=$(log_size $log)
    ceph osd out 2 || return 1
    wait_for_log $log $size "all objs removed, removing coll" || return 1
    ceph osd in 2 || return 1
    local epoch=$(ceph osd dump --format=json | jq '.epoch')
    [ -n "$epoch" ] || return 1
    # until the OSDs have the map, and the PGs are gone
    sleep 8
    # A map from before that does not count: no PG comes back with it.
    local maps=$(tail -c +$((size + 1)) $log |
        sed -n 's/.*PGAdvanceMap(.* to=\([0-9]*\).*pg is deleted, skipping advance.*/\1/p' |
        awk -v epoch=$epoch '$1 >= epoch' | wc -l)
    if [ $maps = 0 ]; then
        echo "NOT TESTED: osd.2 did not come back during a delete"
        return 1
    fi
    echo "$maps PGs came back during their delete"
    if ! wait_for_clean; then
        echo "a PG hangs after osd.2 came back"
        return 1
    fi
    write_parts $dir 64 || return 1
    no_osd_crashed $dir || return 1
}

# A client removes an object that a repair is looking at, and has to wait. The
# repair finds that a replica has lost its copy. The replica must get that back
# before the object goes: else its recovery finds nothing to copy, and the PG
# says that the object is unfound.
function TEST_remove_during_repair() {
    local dir=$1

    # one object after the other, with some time between them
    local OSD_ARGS="--osd_scrub_sleep=3 --osd_scrub_chunk_max=1"
    OSD_ARGS+=" --osd_shallow_scrub_chunk_max=1"
    setup_cluster $dir || return 1
    make_file $dir/data 64
    local names=$(seq -f lost%g 1 8)
    local name
    for name in $names; do
        timeout 120 rados -p $POOL put $name $dir/data || return 1
    done
    sleep 5
    local lost=${ACTING[1]} slow=${ACTING[2]}
    stop_osd $dir $lost || return 1
    for name in $names; do
        store_op $dir $lost --force $name remove || return 1
    done
    start_osd $lost || return 1
    wait_for_clean || return 1
    [ "$(get_osds $POOL obj)" = "${ACTING[*]}" ] || return 1

    # The third OSD stops between two objects. The repair then waits for what it
    # says about the next one. It must go on before its lease ends.
    ceph osd set nodown || return 1
    local log=$dir/osd.${ACTING[0]}.log
    local size=$(log_size $log)
    timeout 60 ceph pg repair $PG || return 1
    wait_for_log $log $size "releasing pg background_process_lock" || return 1
    size=$(log_size $log)
    local pid=$(cat $dir/osd.$slow.pid)
    kill -STOP $pid || return 1
    # The range ends behind the object: with its snapdir, which does not exist.
    if ! wait_for_log $log $size 'reserve_range: start: .*, end: .*:::lost[0-9]*:' 10; then
        kill -CONT $pid
        echo "SETUP FAILED: the repair does not come to the next object"
        return 1
    fi
    name=$(tail -c +$((size + 1)) $log |
        sed -n 's/.*reserve_range: start: .*, end: .*:::\(lost[0-9]*\):.*/\1/p' | head -1)
    timeout 120 rados -p $POOL rm $name &
    local client=$!
    wait_for_log $log $size "wait_scrub: blocked: .*hoid: .*:::$name:head" 10
    local waits=$?
    kill -CONT $pid || return 1
    ceph osd unset nodown || return 1
    if [ $waits != 0 ]; then
        echo "SETUP FAILED: the client does not wait for the repair of $name"
        return 1
    fi

    local result=0
    if ! wait $client; then
        echo "WRONG $name: cannot remove it"
        result=1
    fi
    if ! wait_for_log $log $size "Marked object .*:::$name:head.* as missing on shard $lost" 10; then
        echo "SETUP FAILED: the repair did not find that $name is lost"
        return 1
    fi
    if ! wait_for_clean; then
        echo "WRONG $name: the PG is $(pg_state)"
        timeout 60 ceph pg $PG list_unfound
        return 1
    fi
    is_gone $name || result=1
    for name in ${names/$name/}; do
        timeout 120 rados -p $POOL get $name $dir/out || result=1
        if ! cmp $dir/data $dir/out; then
            echo "WRONG $name: not the right data"
            result=1
        fi
    done
    no_osd_crashed $dir || result=1
    return $result
}

main background-races "$@"
