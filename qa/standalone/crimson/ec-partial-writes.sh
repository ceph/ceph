#!/usr/bin/env bash
# A write to an EC pool of crimson OSDs skips the data shards that it does not
# change. They do not even log it, so the primary notes up to which version
# such a shard misses nothing: partial_writes_last_complete, or pwlc. Without
# it, peering takes a shard that was only skipped for one that is behind, and
# once the log has been trimmed, for one that needs a backfill.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-partial-writes.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7310" # git grep '\<7310\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=ecpool
OSDS="0 1 2"
OBJECTS="obj1 obj2 obj3 obj4"

# Crimson OSDs $OSDS and a k=2 m=1 pool with one PG. Sets PG and ACTING: shard n
# is on osd.${ACTING[n]}. The log is short: a shard without a valid pwlc soon
# needs a backfill.
function setup_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        run_store_osd $dir $id --debug-osd=20 --osd-pg-log-trim-min=1 \
            --osd-min-pg-log-entries=5 --osd-max-pg-log-entries=10 || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 stripe_unit=16K \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure ecprofile || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    ceph osd set noout || return 1
    wait_for_clean || return 1
    save_command_lines $dir
    PG=$(ceph osd map $POOL obj1 -f json | jq -r .pgid)
    ACTING=($(get_osds $POOL obj1))

    local oid
    for oid in $OBJECTS; do
        head -c 65536 /dev/urandom > $dir/$oid
        timeout 120 rados -p $POOL put $oid $dir/$oid || return 1
    done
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

# wait_for_boot <id> <up_from before>: the map can call an OSD up that was
# killed. An empty epoch does not tell: the command has failed.
function wait_for_boot() {
    local i now
    for ((i = 0; i < 90; i++)); do
        now=$(up_from $1)
        [ -n "$now" ] && [ -n "$2" ] && [ "$now" != "$2" ] && return 0
        sleep 1
    done
    echo "osd.$1 did not boot"
    return 1
}

# restart_osds <dir> <id>...
function restart_osds() {
    local dir=$1
    shift
    local -A before
    local id
    for id in "$@"; do
        before[$id]=$(up_from $id)
        kill -KILL $(cat $dir/osd.$id.pid) || return 1
    done
    sleep 1
    for id in "$@"; do
        eval "${OSD_CMDLINE[$id]}" '&'
    done
    for id in "$@"; do
        wait_for_boot $id ${before[$id]} || return 1
    done
}

function no_osd_crashed() {
    local dir=$1
    if grep -l 'Stopping all shards\|ceph_assert\|Assertion .* failed' $dir/osd.*.log; then
        echo "an OSD crashed"
        return 1
    fi
}

# skipping_writes <dir> <number>: writes inside the first chunk of a stripe,
# which only change shard 0 and the parity. More of them than the log holds.
function skipping_writes() {
    local dir=$1
    local number=$2
    local i oid
    for ((i = 0; i < number; i++)); do
        for oid in $OBJECTS; do
            local block=$((i % 4 + i % 2 * 8))
            head -c 4096 /dev/urandom > $dir/piece
            timeout 60 rados -p $POOL put $oid $dir/piece \
                --offset $((block * 4096)) || return 1
            dd if=$dir/piece of=$dir/$oid bs=4096 seek=$block conv=notrunc \
                2>/dev/null || return 1
        done
    done
}

# The primary's pwlc says that shard 1 misses nothing.
function pwlc_is_valid() {
    local try info last range
    # the last write is only counted when it is rolled forward
    for try in $(seq 1 30); do
        info=$(timeout 60 ceph pg $PG query | jq -c .info)
        last=$(jq -r .last_update <<< "$info")
        range=$(jq -r '.partial_writes_last_complete[] | select(.id == 1) |
            "\(.from) \(.to)"' <<< "$info")
        if [ -n "$last" ] && [ "${range#* }" = "$last" ]; then
            echo "pwlc of shard 1 is $range"
            return 0
        fi
        sleep 1
    done
    echo "WRONG: pwlc of shard 1 is '$range', the last update is $last"
    return 1
}

# what the primary, shard 0, found out about shard 1 each time it activated the PG
function activations() {
    local dir=$1
    grep -h "activate peer osd\.${ACTING[1]}(1) \(is up to date, queueing\|sending log\)" \
        $dir/osd.${ACTING[0]}.log | sed 's/.*activate peer/activate peer/'
}

# shard_1_is <"current" or "behind"> <dir> <command>...
#
# After the command, which makes the PG peer again
function shard_1_is() {
    local expected=$1
    local dir=$2
    shift 2
    local before=$(activations $dir | wc -l)
    "$@" || return 1
    local i
    for ((i = 0; i < 90; i++)); do
        [ $(activations $dir | wc -l) -gt $before ] && break
        sleep 1
    done
    wait_for_clean || return 1
    activations $dir | tail -n +$((before + 1)) > $dir/new
    if [ ! -s $dir/new ]; then
        echo "SETUP FAILED: the PG did not peer again"
        return 1
    fi
    cat $dir/new
    if [ $expected = current ] && grep -v 'is up to date' $dir/new; then
        echo "WRONG: shard 1 was only skipped, but peering takes it for behind"
        return 1
    fi
    # shows that the check above can fail
    if [ $expected = behind ] && ! grep 'sending log' $dir/new; then
        echo "WRONG: shard 1 has missed writes, and peering does not see it"
        return 1
    fi
}

function mark_down() {
    local before=$(up_from $1)
    ceph osd down $1 || return 1
    wait_for_boot $1 $before || return 1
}

function check_objects() {
    local dir=$1
    local oid
    for oid in $OBJECTS; do
        rm -f $dir/out
        if ! timeout 60 rados -p $POOL get $oid $dir/out; then
            echo "WRONG $oid: cannot read it"
            return 1
        fi
        if ! cmp $dir/$oid $dir/out; then
            echo "WRONG $oid: not what was written"
            return 1
        fi
    done
}

# also with the data of shard 0 worked out from shard 1 and the parity
function check_shards() {
    local dir=$1
    check_objects $dir || return 1
    kill_daemons $dir KILL osd.${ACTING[0]} || return 1
    ceph osd down ${ACTING[0]} || return 1
    wait_for_osd down ${ACTING[0]} || return 1
    wait_for_peered || return 1
    check_objects $dir || return 1
    no_osd_crashed $dir || return 1
}

function TEST_skipped_shard_misses_nothing() {
    local dir=$1

    setup_cluster $dir || return 1
    skipping_writes $dir 5 || return 1
    pwlc_is_valid || return 1

    echo "the OSD of shard 1 keeps running"
    shard_1_is current $dir mark_down ${ACTING[1]} || return 1
    skipping_writes $dir 5 || return 1
    pwlc_is_valid || return 1

    echo "it loads its PG info from the store"
    shard_1_is current $dir restart_osds $dir ${ACTING[1]} || return 1
    skipping_writes $dir 5 || return 1
    pwlc_is_valid || return 1

    echo "the primary loads its pwlc from the store"
    shard_1_is current $dir restart_osds $dir $OSDS || return 1
    skipping_writes $dir 5 || return 1
    pwlc_is_valid || return 1

    check_shards $dir || return 1
}

# A shard that has really missed a write is not covered, and once it has
# recovered it is covered again.
function write_without_shard_1() {
    local dir=$1
    kill_daemons $dir KILL osd.${ACTING[1]} || return 1
    ceph osd down ${ACTING[1]} || return 1
    wait_for_osd down ${ACTING[1]} || return 1
    wait_for_peered || return 1
    head -c 65536 /dev/urandom > $dir/obj1
    timeout 120 rados -p $POOL put obj1 $dir/obj1 || return 1
    local before=$(up_from ${ACTING[1]})
    eval "${OSD_CMDLINE[${ACTING[1]}]}" '&'
    wait_for_boot ${ACTING[1]} $before || return 1
}

function TEST_shard_that_missed_a_write() {
    local dir=$1

    setup_cluster $dir || return 1
    skipping_writes $dir 5 || return 1
    pwlc_is_valid || return 1
    shard_1_is behind $dir write_without_shard_1 $dir || return 1

    skipping_writes $dir 5 || return 1
    pwlc_is_valid || return 1
    shard_1_is current $dir restart_osds $dir ${ACTING[1]} || return 1
    check_shards $dir || return 1
}

function commits() {
    grep -c 'transaction commited!' $1/osd.$2.log
}

# Send a write that only the primary applies, and kill all OSDs. No client gets
# a reply. When they are back, the primary has to undo it.
function interrupted_write() {
    local dir=$1

    # the stopped OSD misses its heartbeats
    ceph osd set nodown || return 1
    # let the roll-forward of earlier writes finish
    sleep 5
    local -A before
    local id
    for id in $OSDS; do
        before[$id]=$(up_from $id)
    done
    kill -STOP $(cat $dir/osd.${ACTING[2]}.pid) || return 1
    local commits=$(commits $dir ${ACTING[0]})
    head -c 4096 /dev/urandom > $dir/piece
    # no timeout command: it would outlive the kill below, and send again
    rados -p $POOL put obj2 $dir/piece --offset 4096 &
    local client=$!
    local i
    for ((i = 0; i < 100; i++)); do
        [ $(commits $dir ${ACTING[0]}) -gt $commits ] && break
        sleep 0.2
    done
    if [ $i = 100 ]; then
        echo "SETUP FAILED: the primary did not commit the write"
        return 1
    fi
    kill -KILL $(cat $dir/osd.${ACTING[2]}.pid)
    if ! kill -KILL $client; then
        echo "SETUP FAILED: the client got a reply"
        return 1
    fi
    for id in ${ACTING[0]} ${ACTING[1]}; do
        kill -KILL $(cat $dir/osd.$id.pid)
    done
    sleep 1
    for id in $OSDS; do
        eval "${OSD_CMDLINE[$id]}" '&'
    done
    for id in $OSDS; do
        wait_for_boot $id ${before[$id]} || return 1
    done
    ceph osd unset nodown || return 1
}

# pwlc must not cover the write that was undone: the version is used again.
function TEST_skipped_shard_after_rollback() {
    local dir=$1

    setup_cluster $dir || return 1
    skipping_writes $dir 5 || return 1
    pwlc_is_valid || return 1
    shard_1_is current $dir interrupted_write $dir || return 1
    pwlc_is_valid || return 1
    check_objects $dir || return 1

    skipping_writes $dir 5 || return 1
    pwlc_is_valid || return 1
    shard_1_is current $dir restart_osds $dir ${ACTING[1]} || return 1
    check_shards $dir || return 1
}

# Shard 1 moves to another OSD, while writes skip it.
function TEST_skipped_shard_after_backfill() {
    local dir=$1
    local OSDS="0 1 2 3"

    setup_cluster $dir || return 1
    skipping_writes $dir 5 || return 1
    pwlc_is_valid || return 1

    local old=${ACTING[1]}
    ceph osd out $old || return 1
    skipping_writes $dir 5 || return 1
    wait_until_moved $POOL $old || return 1
    ACTING=($(get_osds $POOL obj1))
    echo "now acting ${ACTING[*]}"
    if ! grep -q 'enter .*BackfillState::PrimaryScanning' $dir/osd.*.log; then
        echo "SETUP FAILED: there was no backfill"
        return 1
    fi
    skipping_writes $dir 5 || return 1
    pwlc_is_valid || return 1
    shard_1_is current $dir restart_osds $dir ${ACTING[1]} || return 1
    check_shards $dir || return 1
}

main ec-partial-writes "$@"
