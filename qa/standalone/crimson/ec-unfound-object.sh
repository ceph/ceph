#!/usr/bin/env bash
# A crimson EC object held by fewer than k shards is unfound: the PG goes
# active+recovery_unfound and lists it in list_unfound, the primary must not
# try to recover it (it used to abort at ECCommon.cc:1817), and the object
# recovers once a second shard comes back. Needs ceph osd lost, or the PG
# goes down instead.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-unfound-object.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7216" # git grep '\<7216\>' : there must be only one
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

# Three crimson OSDs and a k=2 m=1 pool with one PG.
function setup_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        # BlueStore: CyanStore persists only at umount, so an OSD that is
        # KILLed restarts empty.
        run_crimson_osd $dir $id --osd-objectstore=bluestore \
            --crimson-reactor-backend=epoll --debug-osd=20 || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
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

# The primary aborts at ECCommon.cc:1817 when it tries to recover an object
# that has too few shards.
function no_osd_aborted() {
    local dir=$1
    local id
    for id in 0 1 2; do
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
    timeout 60 rados -p $POOL get obj $dir/obj.out || return 1
    cmp $dir/obj.data $dir/obj.out || return 1
    no_osd_aborted $dir || return 1
    osds_alive $dir 0 1 2 || return 1
}

main ec-unfound-object "$@"
