#!/usr/bin/env bash
# A crimson OSD must stop cleanly on SIGTERM:
#  - one that is primary for an EC PG which has taken writes, see
#    https://tracker.ceph.com/issues/84446
#  - one whose PG recovers objects
#  - one that keeps a slow request in its history
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-shutdown.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7190" # git grep '\<7190\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

function TEST_ec_primary_sigterm() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        # One reactor (crimson_cpu_num 1), so its LRU has the lines of every
        # EC PG the OSD is primary for.
        run_store_osd $dir $id || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
        crush-failure-domain=osd || return 1
    # enough PGs for every OSD to be the primary of some
    create_pool ecpool 8 8 erasure ecprofile || return 1
    wait_for_clean || return 1

    # EC writes leave cache lines in each primary's per-reactor
    # ECExtentCache::LRU
    timeout 120 rados -p ecpool bench 5 write -t 8 -b 12288 \
        --no-cleanup || return 1
    ceph pg ls-by-pool ecpool

    # a graceful stop destroys the PGs, and with them their ECExtentCache,
    # which discards its lines from the LRU
    kill_daemons $dir TERM osd || return 1
    local result=0
    for id in 0 1 2; do
        has_stopped_cleanly $dir $id || result=1
    done
    return $result
}

POOL=ecpool
OSDS="0 1 2"
OBJECTS="obj1 obj2 obj3 obj4"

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

# wait_until <seconds> <command>...
function wait_until() {
    local end=$((SECONDS + $1))
    shift
    until "$@"; do
        [ $SECONDS -ge $end ] && return 1
        sleep 0.1
    done
}

function up_from() {
    ceph osd dump -f json | jq ".osds[] | select(.osd == $1) | .up_from"
}

# Has the OSD booted since it was up from epoch $2? An empty epoch does not
# tell: the command has failed.
function has_booted() {
    local now=$(up_from $1)
    [ -n "$now" ] && [ -n "$2" ] && [ "$now" != "$2" ]
}

# start_osd <id> [<option>...]
function start_osd() {
    local id=$1
    shift
    local before=$(up_from $id)
    eval "${OSD_CMDLINE[$id]} $*" '&'
    if ! wait_until 90 has_booted $id "$before"; then
        echo "osd.$id did not boot"
        return 1
    fi
}

function mark_down() {
    ceph osd down $1 || return 1
    wait_for_osd down $1 || return 1
}

# set_max_backfills <osd> <number>: with 0, the PG does not start to recover
function set_max_backfills() {
    CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.$1) \
        config set osd_max_backfills $2 || return 1
}

function waits_for_recovery() {
    timeout 60 ceph pg $PG query 2>/dev/null |
        jq -e '.state | contains("recovery_wait")' > /dev/null
}

# has_logged <dir> <osd> <from which byte> <pattern> <how often>
function has_logged() {
    [ $(tail -c +$(($3 + 1)) $1/osd.$2.log | grep -c "$4") -ge $5 ]
}

function log_size() {
    stat -c %s $1/osd.$2.log
}

function check_objects() {
    local dir=$1
    local result=0
    local oid
    for oid in $OBJECTS; do
        if ! timeout 120 rados -p $POOL get $oid $dir/out; then
            echo "WRONG $oid: cannot read it"
            result=1
        elif ! cmp $dir/$oid.data $dir/out; then
            echo "WRONG $oid: not the right data"
            result=1
        fi
    done
    return $result
}

# sigterm_in_recovery <dir> <osd that misses objects> <osd that gets SIGTERM> \
#     <osd that stands still, or -> <what the log of the one to stop shows>
#
# If an OSD stands still, the recovery waits for it when the SIGTERM comes. The
# OSD cannot grant a reservation then, so clients have to start the recovery:
# they write to the objects. Otherwise the recovery is on its way.
function sigterm_in_recovery() {
    local dir=$1 behind=$2 stopped=$3 frozen=$4 pattern=$5
    local p=${ACTING[0]}
    echo "acting ${ACTING[*]}: osd.$behind misses objects," \
        "osd.$stopped gets SIGTERM, standing still: $frozen"

    kill_daemons $dir KILL osd.$behind || return 1
    mark_down $behind || return 1
    wait_for_peered || return 1
    local oid
    for oid in $OBJECTS; do
        dd if=/dev/urandom of=$dir/$oid.data bs=1M count=8 2>/dev/null
        timeout 120 rados -p $POOL put $oid $dir/$oid.data || return 1
    done
    [ $behind = $p ] || set_max_backfills $p 0 || return 1
    start_osd $behind --osd-max-backfills=0 || return 1
    if ! wait_until 120 waits_for_recovery; then
        echo "SETUP FAILED: the recovery was not held back"
        return 1
    fi

    local start=$(log_size $dir $stopped) start_p=$(log_size $dir $p)
    local -a clients=()
    if [ $frozen != - ]; then
        # it misses its heartbeats
        ceph osd set nodown || return 1
        kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
        dd if=/dev/urandom of=$dir/piece bs=1024 count=4 2>/dev/null
        for oid in $OBJECTS; do
            dd if=$dir/piece of=$dir/$oid.data bs=1024 seek=100 \
                conv=notrunc 2>/dev/null || return 1
            timeout 600 rados -p $POOL put $oid $dir/piece --offset 102400 &
            clients+=($!)
        done
    else
        set_max_backfills $behind 1 || return 1
        [ $behind = $p ] || set_max_backfills $p 1 || return 1
    fi
    if ! wait_until 60 has_logged $dir $stopped $start "$pattern" 3; then
        echo "SETUP FAILED: there was no recovery"
        return 1
    fi

    local result=0 status=0
    local osd_pid=$(cat $dir/osd.$stopped.pid)
    if ! kill_daemons $dir TERM osd.$stopped; then
        echo "WRONG: osd.$stopped did not stop"
        result=1
    else
        wait $osd_pid || status=$?
        if [ $status != 0 ]; then
            echo "WRONG: osd.$stopped ends with status $status"
            result=1
        fi
        has_stopped_cleanly $dir $stopped || result=1
    fi
    if [ $frozen != - ]; then
        kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
        ceph osd unset nodown || return 1
    fi
    [ $result = 0 ] || return 1
    # one for each object is its end
    if has_logged $dir $p $start_p 'PGRecovery::on_global_recover: ' 4; then
        echo "SETUP FAILED: the recovery was over before the SIGTERM"
        return 1
    fi

    mark_down $stopped || return 1
    start_osd $stopped || return 1
    local id
    for id in $OSDS; do
        set_max_backfills $id 1 || return 1
    done
    local pid
    for pid in ${clients[@]}; do
        if ! wait $pid; then
            echo "WRONG: a client could not write"
            return 1
        fi
    done
    wait_for_clean || return 1
    check_objects $dir || return 1
    if grep -l 'Stopping all shards' $dir/osd.*.log; then
        echo "WRONG: an OSD crashed"
        return 1
    fi
}

function TEST_sigterm_in_recovery() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        # Many small steps, so that the recovery takes some time. And do not
        # wait for the monitor before the PGs stop: the osdmap that it sends
        # would end the recovery first.
        run_store_osd $dir $id --debug-osd=20 --osd-recovery-max-chunk=16384 \
            --osd-recovery-max-single-start=2 --osd-mon-shutdown-timeout=0 || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure ecprofile || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1
    save_command_lines $dir
    ceph osd set noout || return 1

    local PG=$(get_pg $POOL obj1)
    local -a ACTING=($(get_osds $POOL obj1))
    local p=${ACTING[0]} data=${ACTING[1]} parity=${ACTING[2]}

    echo "the primary has sent reads"
    sigterm_in_recovery $dir $data $p $parity \
        "do_read_op: will send msg .* to osd\.$parity\$" || return 1
    echo "the primary has sent pushes"
    sigterm_in_recovery $dir $data $p $data \
        "pop shard=$data([0-9]*), oid=" || return 1
    echo "a replica applies pushes"
    sigterm_in_recovery $dir $data $data - \
        ' handle_push: ' || return 1
    echo "the primary recovers what it has missed itself"
    sigterm_in_recovery $dir $p $p - \
        "pop shard=$p([0-9]*), oid=" || return 1

    # so that the data of every shard is used
    local result=0
    for id in $OSDS; do
        echo "without osd.$id"
        kill_daemons $dir KILL osd.$id || return 1
        mark_down $id || return 1
        wait_for_peered || return 1
        check_objects $dir || result=1
        start_osd $id || return 1
        wait_for_clean || return 1
    done
    return $result
}

function TEST_sigterm_after_slow_request() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    run_mgr $dir x || return 1
    # each request takes 2 seconds, and is slow after one
    run_store_osd $dir 0 --osd_op_complaint_time=1 \
        --osd_debug_inject_dispatch_delay_probability=1 \
        --osd_debug_inject_dispatch_delay_duration=2 || return 1
    create_pool pool 1 1 replicated || return 1
    wait_for_clean || return 1
    echo data > $dir/data
    timeout 60 rados -p pool put obj $dir/data || return 1
    ceph tell osd.0 dump_historic_slow_ops > $dir/slow || return 1
    if ! grep '"size": [1-9]' $dir/slow; then
        echo "SETUP FAILED: the OSD had no slow request"
        return 1
    fi

    if ! kill_daemon $dir/osd.0.pid TERM "1 1 2 3 5 5 10 10"; then
        echo "WRONG osd.0 does not stop"
        return 1
    fi
    has_stopped_cleanly $dir 0 || return 1
}

main ec-shutdown "$@"
