#!/usr/bin/env bash
# An OSD must exit on SIGTERM also while requests wait for something that will
# not come any more:
#  - the reply of a replica or of another EC shard
#  - an object that is unfound
#  - the other shards, before unfound objects are given up
#  - a PG that no other OSD tells it to create
# See read-lease.sh for those that wait for the read lease or for an active PG,
# and ec-shutdown.sh for the recovery.
#
# The OSDs that do not answer are stopped with SIGSTOP. The flag nodown keeps
# them up: a new osdmap would end the waits.
#
# Afterwards the other OSDs go on, and each client must get its reply.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/stop-while-waiting.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7256" # git grep '\<7256\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=stoppool

# setup_cluster <dir> <replicated or erasure> [<option of the OSDs>...]
#
# One PG on three OSDs
function setup_cluster() {
    local dir=$1
    local type=$2
    shift 2

    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_size=3 || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_store_osd $dir $id --debug-osd=20 "$@" || return 1
        save_cmdline $dir $id || return 1
    done
    if [ $type = erasure ]; then
        ceph osd erasure-code-profile set ecprofile k=2 m=1 \
            stripe_unit=4096 crush-failure-domain=osd || return 1
        create_pool $POOL 1 1 erasure ecprofile || return 1
        ceph osd pool set $POOL allow_ec_overwrites true || return 1
    else
        create_pool $POOL 1 1 replicated || return 1
    fi
    ceph osd pool set $POOL min_size 2 || return 1
    ceph osd set noout || return 1
    wait_for_clean || return 1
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

# wait_for_log <dir> <osd> <pattern> <how often>
function wait_for_log() {
    local i
    for ((i = 0; i < 300; i++)); do
        [ $(grep -c -e "$3" $1/osd.$2.log) -ge $4 ] && return 0
        sleep 0.2
    done
    echo "SETUP FAILED: osd.$2 did not log '$3' $4 times"
    return 1
}

# all_wait <pid of a client>...
function all_wait() {
    # let the requests get as far as they can
    sleep 2
    local pid
    for pid in "$@"; do
        if ! kill -0 $pid; then
            echo "SETUP FAILED: a request did not have to wait"
            return 1
        fi
    done
}

# stops_cleanly <dir> <osd>
function stops_cleanly() {
    local dir=$1
    local id=$2
    if ! kill_daemon $dir/osd.$id.pid TERM "1 1 2 3 5 5 10 10"; then
        echo "WRONG osd.$id does not stop while requests wait"
        tail -20 $dir/osd.$id.log
        return 1
    fi
    has_stopped_cleanly $dir $id || return 1
}

# all_succeed <pid of a client>...
function all_succeed() {
    local pid
    local result=0
    for pid in "$@"; do
        if ! wait $pid; then
            echo "WRONG a request failed"
            result=1
        fi
    done
    return $result
}

# has_data <dir> <object> <file>
function has_data() {
    if ! timeout 120 rados -p $POOL get $2 $1/out; then
        echo "WRONG cannot read $2"
        return 1
    fi
    if ! cmp $3 $1/out; then
        echo "WRONG data of $2"
        return 1
    fi
}

# The primary waits for an OSD that hangs.
function stop_while_replies_miss() {
    local dir=$1
    local type=$2

    # The OSD that hangs does not renew the read lease, which must not run out
    # before the SIGTERM: the requests are to wait for the replies.
    if ! setup_cluster $dir $type \
            --osd_pool_default_read_lease_ratio=10; then
        echo "SETUP FAILED: this says nothing about the shutdown"
        return 1
    fi
    dd if=/dev/urandom of=$dir/data bs=1024 count=64 2>/dev/null
    dd if=/dev/urandom of=$dir/new bs=1024 count=64 2>/dev/null
    # within the second chunk of an EC stripe
    dd if=/dev/urandom of=$dir/piece bs=1000 count=1 2>/dev/null
    cp $dir/data $dir/patched
    dd if=$dir/piece of=$dir/patched bs=1000 seek=5 conv=notrunc 2>/dev/null
    local obj
    for obj in read write overwrite; do
        timeout 60 rados -p $POOL put $obj $dir/data || return 1
    done
    local -a acting=($(get_osds $POOL write))
    local primary=${acting[0]}
    # EC: it has the second chunk
    local frozen=${acting[1]}
    local begun='loaded and locked, calling do_process'
    local before=$(grep -c "$begun" $dir/osd.$primary.log)

    ceph osd set nodown || return 1
    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    local -a clients=()
    timeout 300 rados -p $POOL put write $dir/new &
    clients+=($!)
    timeout 300 rados -p $POOL put overwrite $dir/piece --offset 5000 &
    clients+=($!)
    if [ $type = erasure ]; then
        # of a replicated object, the primary has all data
        timeout 300 rados -p $POOL get read $dir/read.out &
        clients+=($!)
    fi
    wait_for_log $dir $primary "$begun" \
        $((before + ${#clients[@]})) || return 1
    all_wait ${clients[@]} || return 1

    local result=0
    stops_cleanly $dir $primary || result=1
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    [ $result = 0 ] || return 1

    # the others go on without it
    ceph osd unset nodown || return 1
    ceph osd down --definitely-dead $primary || return 1
    wait_for_osd down $primary || return 1
    all_succeed ${clients[@]} || return 1
    if [ $type = erasure ] && ! cmp $dir/data $dir/read.out; then
        echo "WRONG data of the read that waited"
        return 1
    fi

    start_osd $primary || return 1
    wait_for_clean || return 1
    has_data $dir read $dir/data || return 1
    has_data $dir write $dir/new || return 1
    has_data $dir overwrite $dir/patched || return 1
    if grep 'Stopping all shards' $dir/osd.*.log; then
        echo "WRONG an OSD crashed"
        return 1
    fi
}

function TEST_replies_replicated() {
    stop_while_replies_miss $1 replicated
}

function TEST_replies_erasure() {
    stop_while_replies_miss $1 erasure
}

function kill_osd() {
    local dir=$1
    local id=$2
    kill_daemons $dir KILL osd.$id || return 1
    ceph osd down $id || return 1
    wait_for_osd down $id || return 1
}

# wait_for_state <pgid> <state>
function wait_for_state() {
    local pgid=$1
    local i
    for ((i = 0; i < 60; i++)); do
        timeout 60 ceph pg $pgid query 2>/dev/null |
            jq -e --arg state $2 '.state | test($state)' >/dev/null && return 0
        sleep 1
    done
    echo "SETUP FAILED: $pgid did not become $2"
    return 1
}

# Write obj so that only the primary has a shard of it, as in
# ec-unfound-object.sh. Afterwards acting[1] is down.
#
# Sets pgid and acting of the caller
function make_unfound() {
    local dir=$1

    if ! setup_cluster $dir erasure; then
        echo "SETUP FAILED: this says nothing about the shutdown"
        return 1
    fi
    dd if=/dev/urandom of=$dir/data bs=1024 count=64 2>/dev/null
    pgid=$(get_pg $POOL obj)
    acting=($(get_osds $POOL obj))

    kill_osd $dir ${acting[2]} || return 1
    wait_for_state $pgid active || return 1
    timeout 120 rados -p $POOL put obj $dir/data || return 1
    kill_osd $dir ${acting[1]} || return 1
    ceph osd lost ${acting[1]} --yes-i-really-mean-it || return 1
    start_osd ${acting[2]} || return 1
    wait_for_state $pgid active || return 1
}

# A read waits for an object that only the primary has a shard of.
function TEST_unfound_object() {
    local dir=$1
    local pgid
    local -a acting
    make_unfound $dir || return 1
    local primary=${acting[0]}

    timeout 600 rados -p $POOL get obj $dir/obj.out &
    local client=$!
    wait_for_log $dir $primary 'unfound, hang it for now' 1 || return 1
    all_wait $client || return 1

    stops_cleanly $dir $primary || return 1

    # the second shard is back
    wait_for_osd down $primary || return 1
    start_osd $primary || return 1
    start_osd ${acting[1]} || return 1
    all_succeed $client || return 1
    if ! cmp $dir/data $dir/obj.out; then
        echo "WRONG data of the read that waited"
        return 1
    fi
    wait_for_clean || return 1
    has_data $dir obj $dir/data || return 1
}

# The command waits until all shards have it in their log that the object is
# deleted. It comes through the admin socket, which has to be closed as well.
function TEST_mark_unfound_lost() {
    local dir=$1
    local pgid
    local -a acting
    make_unfound $dir || return 1
    local primary=${acting[0]}
    local frozen=${acting[2]}
    wait_for_state $pgid recovery_unfound || return 1
    local sent='sending log missing_request'
    local before=$(grep -c "$sent" $dir/osd.$primary.log)

    ceph osd set nodown || return 1
    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    CEPH_ARGS='' timeout 300 ceph --admin-daemon \
        $(get_asok_path osd.$primary) pg $pgid mark_unfound_lost delete &
    local command=$!
    wait_for_log $dir $primary "$sent" $((before + 1)) || return 1
    all_wait $command || return 1

    local result=0
    stops_cleanly $dir $primary || result=1
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    [ $result = 0 ] || return 1
    # it does not matter what it says
    wait $command

    ceph osd unset nodown || return 1
    ceph osd down --definitely-dead $primary || return 1
    wait_for_osd down $primary || return 1
    start_osd $primary || return 1
    start_osd ${acting[1]} || return 1
    # the object is deleted, or it has two shards again
    wait_for_clean || return 1
}

# The only OSD that has the PG hangs, and the PG is moved to another one, which
# does not hear of it. A client that has the new map sends its request there.
function TEST_pg_not_created() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1; do
        run_store_osd $dir $id --debug-osd=20 || return 1
    done
    create_pool $POOL 1 1 replicated || return 1
    wait_for_clean || return 1
    dd if=/dev/urandom of=$dir/data bs=1024 count=64 2>/dev/null
    timeout 60 rados -p $POOL put obj $dir/data || return 1
    local pgid=$(get_pg $POOL obj)
    local old=$(get_primary $POOL obj)
    local new=$((1 - old))

    ceph osd set nodown || return 1
    kill -STOP $(cat $dir/osd.$old.pid) || return 1
    ceph osd out $old || return 1
    if [ "$(get_primary $POOL obj)" != $new ]; then
        echo "SETUP FAILED: the PG did not move"
        return 1
    fi
    timeout 300 rados -p $POOL get obj $dir/obj.out &
    local client=$!
    wait_for_log $dir $new \
        "client_request(.* $pgid .*entering create_or_wait_pg" 1 || return 1
    all_wait $client || return 1

    local result=0
    stops_cleanly $dir $new || result=1
    kill -CONT $(cat $dir/osd.$old.pid) || return 1
    [ $result = 0 ] || return 1

    ceph osd unset nodown || return 1
    ceph osd down --definitely-dead $new || return 1
    ceph osd in $old || return 1
    all_succeed $client || return 1
    if ! cmp $dir/data $dir/obj.out; then
        echo "WRONG data of the read that waited"
        return 1
    fi
}

main stop-while-waiting "$@"
