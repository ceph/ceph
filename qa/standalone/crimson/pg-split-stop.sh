#!/usr/bin/env bash
# Crimson OSDs that stop while they split PGs with many snap mapper keys.
# Run from build/:
#   ../qa/run-standalone.sh crimson/pg-split-stop.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/split-merge-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7250" # git grep '\<7250\>' : there must be only one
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

# waits until osd.$2 logs a line that matches $4, and $5 seconds later sends
# the OSD signal $3
function signal_on_log() {
    local dir=$1
    local osd=$2
    local signal=$3
    local pattern=$4
    local delay=$5
    local pid=$(cat $dir/osd.$osd.pid)
    if ! timeout 120 grep -q -m 1 "$pattern" \
            < <(tail -n 0 -F --pid=$pid $dir/osd.$osd.log); then
        echo "osd.$osd did not log '$pattern'"
        return 1
    fi
    sleep $delay
    kill -$signal $pid
}

# whether osd.$2 stopped after the split of a PG of the pool began, and before
# it was committed
function stopped_in_split() {
    local dir=$1
    local osd=$2
    local pool
    pool=$(ceph osd pool ls detail -f json |
        jq ".[] | select(.pool_name == \"$POOL\") | .pool_id") || return 1
    awk -v pool="$pool." '
        /PGAdvanceMap::split_pg: PGAdvanceMap\(pg=/ {
            pg = $0
            sub(/.*PGAdvanceMap\(pg=/, "", pg)
            sub(/ .*/, "", pg)
            if (index(pg, pool) != 1)
                next
            if (/: start/)
                splitting[pg] = 1
            else if (/: split committed/)
                delete splitting[pg]
        }
        END {
            n = 0
            for (pg in splitting) {
                print "stopped during the split of", pg
                n++
            }
            exit n == 0
        }' $dir/osd.$osd.log
}

# Splits the PGs and stops the OSDs, see split_stop_test
function split_and_stop() {
    local dir=$1
    local signal=$2
    shift 2

    local -a pids=() waiting=()
    local id
    for id in $OSDS; do
        pids[$id]=$(cat $dir/osd.$id.pid)
        signal_on_log $dir $id $signal "$1" $2 &
        waiting+=($!)
        shift 2
    done
    # let them open the logs
    sleep 1
    ceph osd pool set $POOL pg_num 16 || return 1
    local result=0
    local job
    for job in ${waiting[@]}; do
        wait $job || result=1
    done
    [ $result = 0 ] || return 1
    local i
    for id in $OSDS; do
        for ((i = 0; i < 60; i++)); do
            kill -0 ${pids[$id]} 2> /dev/null || break
            sleep 1
        done
        if [ $i = 60 ]; then
            echo "osd.$id does not stop"
            return 1
        fi
    done
}

# Splits the PGs, and stops each OSD at another moment of the split: signal $3
# for osd.0, osd.1 and osd.2, each with a pattern for the log and a delay in
# the arguments that follow. An OSD has done a split in full or not at all: it
# must start again, and do what is left. The moment for osd.0 has to be before
# its split is committed. If the split was faster, try again with more keys.
function split_stop_test() {
    local dir=$1
    local type=$2
    local signal=$3
    shift 3
    # the shutdown does not wait for the monitor to mark the OSD down
    local OSD_ARGS="--debug-osd=10 --osd-mon-shutdown-timeout=0"
    local BULK_SNAPS=$BULK_SNAPS

    start_cluster $dir $type 2 1 || return 1
    save_command_lines $dir
    ceph osd set noout || return 1

    local try
    for try in 1 2 3; do
        make_bulk $dir || return 1
        split_and_stop $dir $signal "$@" || return 1
        local hit=no
        stopped_in_split $dir 0 && hit=yes

        start_osds $OSDS || return 1
        set_pg_num 16 || return 1
        wait_for_clean || return 1
        [ $hit = yes ] && break
        if [ $try = 3 ]; then
            echo "SETUP FAILED: osd.0 never got SIG$signal during a split"
            return 1
        fi
        echo "osd.0 did not get SIG$signal during a split, trying more keys"
        BULK_SNAPS=$((BULK_SNAPS * 2))
        delete_pool $POOL || return 1
        create_test_pool $type 2 1 || return 1
    done

    check_and_trim_bulk $dir || return 1
    check_no_crash $dir || return 1
}

# while the keys move, when they have been moved, and when the first child runs
function split_kill_test() {
    split_stop_test $1 $2 KILL \
        'PGAdvanceMap::split_pg: .*: start' 0.1 \
        'moved [0-9]* snap mapper entries' 0 \
        'PGAdvanceMap::start new pg' 0
}

function TEST_ec_split_kill() {
    split_kill_test $1 erasure
}

function TEST_replicated_split_kill_seastore() {
    local STORE=seastore
    split_kill_test $1 replicated
}

function TEST_replicated_split_term() {
    split_stop_test $1 replicated TERM \
        'PGAdvanceMap::split_pg: .*: start' 0 \
        'PGAdvanceMap::split_pg: .*: start' 0.05 \
        'PGAdvanceMap::split_pg: .*: start' 0.2
}

main pg-split-stop "$@"
