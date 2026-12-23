#!/usr/bin/env bash
# A crimson EC object held by fewer than k shards is unfound: the PG goes
# active+recovery_unfound and lists it in list_unfound, the primary must not
# try to recover it, and the object recovers once a second shard comes back.
# Needs ceph osd lost, or the PG goes down instead. All other objects have to
# be recovered before the PG gives up.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-unfound-object.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7216" # git grep '\<7216\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=ecpool
# a test can have its own values of these
OSDS="0 1 2"
OSD_ARGS=
M=1

# Crimson OSDs $OSDS and a k=2 m=$M pool with one PG.
function setup_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        run_store_osd $dir $id $OSD_ARGS --debug-osd=20 || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=$M \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure ecprofile || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    ceph osd set noout || return 1
    wait_for_clean || return 1
}

function osd_alive() {
    local dir=$1
    local id=$2
    kill -0 $(cat $dir/osd.$id.pid) 2>/dev/null
}

# every OSD in "$@" must still be running
function osds_alive() {
    local dir=$1
    shift
    local id
    for id in "$@"; do
        if ! osd_alive $dir $id; then
            echo "osd.$id is not running"
            tail -20 $dir/osd.$id.log
            return 1
        fi
    done
}

# ECCommon::RecoveryBackend::continue_recovery_op() used to assert that an
# object whose recovery starts has enough shards.
function no_osd_aborted() {
    local dir=$1
    local id
    for id in $OSDS; do
        if grep -q -e ceph_assert -e Aborting $dir/osd.$id.log; then
            echo "osd.$id hit an assert or aborted"
            grep -B3 -A10 -e ceph_assert -e Aborting $dir/osd.$id.log | head -40
            return 1
        fi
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
    # KILL: test the peering and recovery, not the shutdown
    kill_daemons $dir KILL osd.$id || return 1
    ceph osd down $id || return 1
    wait_for_osd down $id || return 1
}

function wait_for_pg_active() {
    local pgid=$1
    local i
    for ((i = 0; i < 60; i++)); do
        if timeout 60 ceph pg $pgid query 2>/dev/null | jq -e '.state | test("active")' >/dev/null; then
            return 0
        fi
        sleep 1
    done
    echo "$pgid did not become active"
    return 1
}

# Does list_unfound of the PG list $2? It also fails when the PG reports no
# unfound objects.
function lists_unfound() {
    local pgid=$1
    local oid=$2
    timeout 60 ceph pg $pgid list_unfound 2>/dev/null |
        jq -e --arg oid $oid \
           '([.. | objects | .num_unfound? | numbers] | first) as $n
            | $n > 0 and ([.. | objects | .oid? | strings] | index($oid) != null)' \
           >/dev/null
}

function check_obj() {
    local dir=$1
    timeout 60 rados -p $POOL get obj $dir/obj.out || return 1
    cmp $dir/obj.data $dir/obj.out || return 1
}

function TEST_unfound_until_a_second_shard_returns() {
    local dir=$1

    setup_cluster $dir || return 1
    local pgid=$(ceph osd map $POOL obj -f json | jq -r .pgid)
    # acting is in shard order: the primary is shard 0
    local acting=($(ceph osd map $POOL obj -f json | jq -r '.acting[]'))
    local p=${acting[0]} s1=${acting[1]} s2=${acting[2]}
    echo "pg $pgid: primary osd.$p, then osd.$s1 and osd.$s2"
    local id
    for id in $s1 $s2; do
        save_cmdline $dir $id || return 1
    done

    # obj is written to two shards, the primary and s1
    stop_osd $dir $s2 || return 1
    wait_for_pg_active $pgid || return 1
    dd if=/dev/urandom of=$dir/obj.data bs=1024 count=64 2>/dev/null
    timeout 120 rados -p $POOL put obj $dir/obj.data || return 1

    # now obj is on the primary only, and s2 is missing it
    stop_osd $dir $s1 || return 1
    # Peering walks back over the past intervals, which include [p, s1, NONE].
    # With s1 down, only one shard of that interval is up, so the PG would go
    # down (as on classic) and never list the object. LOST lets peering go on
    # without s1.
    ceph osd lost $s1 --yes-i-really-mean-it || return 1
    start_osd $s2 || return 1
    wait_for_pg_active $pgid || return 1

    # do not read obj here: it waits
    local i
    for ((i = 0; i < 120; i++)); do
        # first, so that main fails fast with the abort message
        no_osd_aborted $dir || return 1
        osds_alive $dir $p $s2 || return 1
        lists_unfound $pgid obj && break
        sleep 1
    done
    for ((i = 0; i < 120; i++)); do
        no_osd_aborted $dir || return 1
        osds_alive $dir $p $s2 || return 1
        timeout 60 ceph pg $pgid query 2>/dev/null |
            jq -e '.state | test("recovery_unfound")' >/dev/null && break
        sleep 1
    done
    timeout 60 ceph pg $pgid list_unfound
    ceph pg ls-by-pool $POOL
    no_osd_aborted $dir || return 1
    osds_alive $dir $p $s2 || return 1
    lists_unfound $pgid obj || return 1
    timeout 60 ceph pg $pgid query | jq -e '.state | test("recovery_unfound")' \
        >/dev/null || return 1

    # a second shard is back: obj is recoverable
    start_osd $s1 || return 1
    wait_for_clean || return 1
    check_obj $dir || return 1
    without_each_osd $dir "0 1 2" check_obj $dir || return 1
    no_osd_aborted $dir || return 1
    osds_alive $dir 0 1 2 || return 1
}

# wait_for_state <pgid> <part of the state> [<OSD in the acting set>]
function wait_for_state() {
    local pgid=$1
    local state=$2
    local id=$3
    local i
    for ((i = 0; i < 120; i++)); do
        timeout 60 ceph pg $pgid query 2>/dev/null |
            jq -e --arg state $state --arg id "$id" \
               '(.state | contains($state)) and
                ($id == "" or any(.acting[]; tostring == $id))' \
               >/dev/null && return 0
        sleep 1
    done
    timeout 60 ceph pg $pgid list_unfound
    ceph pg ls-by-pool $POOL
    echo "$pgid did not become $state"
    return 1
}

# One object is unfound, and others miss one shard only. These must be
# recovered: the loss of one more shard would make them unfound as well.
function TEST_unfound_object_does_not_stop_the_others() {
    local dir=$1

    local OSDS="0 1 2 3"
    local M=2
    setup_cluster $dir || return 1
    local pgid=$(ceph osd map $POOL lost -f json | jq -r .pgid)
    local acting=($(ceph osd map $POOL lost -f json | jq -r '.acting[]'))
    local p=${acting[0]} s1=${acting[1]} s2=${acting[2]} s3=${acting[3]}
    echo "pg $pgid: primary osd.$p, then osd.$s1, osd.$s2 and osd.$s3"
    local id
    for id in $OSDS; do
        save_cmdline $dir $id || return 1
    done
    dd if=/dev/urandom of=$dir/obj.data bs=1024 count=64 2>/dev/null

    # s3 misses all of these, and s2 the last one
    local others=$(seq -f obj%g 1 20)
    local oid
    stop_osd $dir $s3 || return 1
    wait_for_pg_active $pgid || return 1
    for oid in $others; do
        timeout 120 rados -p $POOL put $oid $dir/obj.data || return 1
    done
    stop_osd $dir $s2 || return 1
    wait_for_pg_active $pgid || return 1
    timeout 120 rados -p $POOL put lost $dir/obj.data || return 1

    # see above. Now lost is on the primary only.
    stop_osd $dir $s1 || return 1
    ceph osd lost $s1 --yes-i-really-mean-it || return 1
    start_osd $s2 || return 1
    start_osd $s3 || return 1
    wait_for_state $pgid recovery_unfound $s3 || return 1
    if ! timeout 60 ceph pg $pgid list_unfound |
            jq -e '.num_unfound == 1 and .num_missing == 1'; then
        timeout 60 ceph pg $pgid list_unfound | head -20
        echo "WRONG: other objects were not recovered"
        return 1
    fi

    # two shards are enough
    stop_osd $dir $s2 || return 1
    wait_for_pg_active $pgid || return 1
    for oid in $others; do
        if ! timeout 60 rados -p $POOL get $oid $dir/$oid.out ||
                ! cmp $dir/obj.data $dir/$oid.out; then
            echo "WRONG $oid: osd.$s3 does not have a good shard of it"
            return 1
        fi
    done

    start_osd $s2 || return 1
    start_osd $s1 || return 1
    wait_for_clean || return 1
    timeout 60 rados -p $POOL get lost $dir/lost.out || return 1
    cmp $dir/obj.data $dir/lost.out || return 1
    no_osd_aborted $dir || return 1
    osds_alive $dir $OSDS || return 1
}

# config_set <osd> <option> <value>
function config_set() {
    CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.$1) \
        config set $2 $3 || return 1
}

# fail_shard <object> <shard> <osd>: reads of it fail from now on
function fail_shard() {
    local out
    out=$(CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.$3) \
        injectdataerr $POOL $1 $2)
    if [ "$out" != ok ]; then
        echo "SETUP FAILED: injectdataerr for shard $2 of $1: '$out'"
        return 1
    fi
}

# A backfill cannot read one of the objects, and only finds out then. An OSD
# that has left the PG still has the shard that is needed. It is back before
# the backfill starts, or after it has stopped, as $2 says.
function unfound_in_backfill() {
    local dir=$1
    local when=$2

    local OSDS="0 1 2 3 4"
    # BlueStore gets a copy of the configuration when the OSD starts. With a
    # short PG log a new OSD needs a backfill, and not only log recovery.
    local OSD_ARGS="--$STORE-debug-inject-read-err=true"
    OSD_ARGS+=" --osd-min-pg-log-entries=1 --osd-max-pg-log-entries=2 --osd-pg-log-trim-min=1"
    setup_cluster $dir || return 1
    local pgid=$(ceph osd map $POOL obj -f json | jq -r .pgid)
    local id
    for id in $OSDS; do
        save_cmdline $dir $id || return 1
    done
    dd if=/dev/urandom of=$dir/obj.data bs=1024 count=64 2>/dev/null
    local oid
    for oid in obj kept1 kept2 kept3 kept4; do
        timeout 120 rados -p $POOL put $oid $dir/obj.data || return 1
    done

    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} s1=${acting[1]} left=${acting[2]}
    echo "acting ${acting[*]}: osd.$left leaves the PG with shard 2"
    stop_osd $dir $left || return 1
    ceph osd out $left || return 1
    # Until another OSD has taken its place the PG can still look clean, and
    # there is a hole in the acting set.
    local s2 i
    for ((i = 0; i < 120; i++)); do
        acting=($(get_osds $POOL obj))
        s2=${acting[2]}
        [ $s2 != $left ] && [ $s2 != 2147483647 ] && break
        sleep 1
    done
    wait_for_clean || return 1
    acting=($(get_osds $POOL obj))
    s2=${acting[2]}
    if [ ${acting[0]} != $p ] || [ ${acting[1]} != $s1 ] || [ $s2 = $left ]; then
        echo "SETUP FAILED: now acting ${acting[*]}"
        return 1
    fi

    echo "acting ${acting[*]}: osd.$s1 and osd.$s2 cannot read obj"
    fail_shard obj 1 $s1 || return 1
    fail_shard obj 2 $s2 || return 1
    for id in ${acting[@]}; do
        config_set $id osd_max_backfills 0 || return 1
    done
    ceph osd out $s2 || return 1
    wait_for_state $pgid backfill_wait || return 1
    if [ $when = before ]; then
        start_osd $left || return 1
        for ((i = 0; i < 60; i++)); do
            timeout 60 ceph pg $pgid query 2>/dev/null |
                jq -e --arg peer "$left(" \
                   'any(.peer_info[].peer; startswith($peer))' >/dev/null && break
            sleep 1
        done
        if [ $i = 60 ]; then
            echo "SETUP FAILED: the primary does not know of osd.$left"
            return 1
        fi
    fi
    for id in ${acting[@]}; do
        config_set $id osd_max_backfills 1 || return 1
    done
    if [ $when = after ]; then
        wait_for_state $pgid backfill_unfound || return 1
        start_osd $left || return 1
    fi

    if ! wait_for_clean; then
        no_osd_aborted $dir
        timeout 60 ceph pg $pgid list_unfound
        echo "WRONG: the backfill does not go on"
        return 1
    fi
    if ! grep -q 'is unfound, backfill cannot push .*:obj:' $dir/osd.$p.log; then
        echo "SETUP FAILED: obj was not unfound"
        return 1
    fi
    for oid in obj kept1 kept2 kept3 kept4; do
        timeout 120 rados -p $POOL get $oid $dir/$oid.out || return 1
        cmp $dir/obj.data $dir/$oid.out || return 1
    done
    no_osd_aborted $dir || return 1
    osds_alive $dir $OSDS || return 1
}

function TEST_unfound_in_backfill_with_a_shard_elsewhere() {
    unfound_in_backfill $1 before
}

function TEST_unfound_in_backfill_until_a_shard_returns() {
    unfound_in_backfill $1 after
}

# A client waits for an unfound object when the interval ends. In the new one
# nothing has to be recovered, so no recovery wakes up what waits there. The
# request must give back its slot all the same: with this limit there is one for
# all clients, which the request needs itself when it is started again.
function TEST_wait_for_unfound_object_ends_with_interval() {
    local dir=$1

    local OSD_ARGS="--crimson-osd-scheduler-concurrency=3"
    setup_cluster $dir || return 1
    local pgid=$(ceph osd map $POOL obj -f json | jq -r .pgid)
    local acting=($(ceph osd map $POOL obj -f json | jq -r '.acting[]'))
    local p=${acting[0]} s1=${acting[1]} s2=${acting[2]}
    echo "pg $pgid: primary osd.$p, then osd.$s1 and osd.$s2"
    local id
    for id in $s1 $s2; do
        save_cmdline $dir $id || return 1
    done
    dd if=/dev/urandom of=$dir/obj.data bs=1024 count=64 2>/dev/null

    # see TEST_unfound_until_a_second_shard_returns
    stop_osd $dir $s2 || return 1
    wait_for_pg_active $pgid || return 1
    timeout 120 rados -p $POOL put obj $dir/obj.data || return 1
    stop_osd $dir $s1 || return 1
    ceph osd lost $s1 --yes-i-really-mean-it || return 1
    start_osd $s2 || return 1
    wait_for_state $pgid recovery_unfound || return 1

    timeout 300 rados -p $POOL get obj $dir/waited &
    local client=$!
    if ! wait_for_log_lines $dir/osd.$p.log ':::obj:head unfound, hang it for now' 1 ||
            ! kill -0 $client; then
        echo "SETUP FAILED: the client does not wait for the object"
        return 1
    fi
    # Without s2, nobody misses the object once s1 is back. The PG was active
    # with s2, so it would wait for that OSD if it were not lost.
    stop_osd $dir $s2 || return 1
    ceph osd lost $s2 --yes-i-really-mean-it || return 1
    start_osd $s1 || return 1
    wait_for_pg_active $pgid || return 1
    local i
    for ((i = 0; i < 60; i++)); do
        kill -0 $client 2>/dev/null || break
        sleep 1
    done
    if [ $i = 60 ]; then
        echo "WRONG obj: the read does not end, although the object is there"
        kill $client
        return 1
    fi
    if ! wait $client || ! cmp $dir/obj.data $dir/waited; then
        echo "WRONG obj: the read that had to wait failed, or got the wrong data"
        return 1
    fi

    start_osd $s2 || return 1
    wait_for_clean || return 1
    without_each_osd $dir "0 1 2" check_obj $dir || return 1
    no_osd_aborted $dir || return 1
    osds_alive $dir 0 1 2 || return 1
}

main ec-unfound-object "$@"
