#!/usr/bin/env bash
# Crimson OSDs that lose their monitor. A monitor that is stopped with SIGSTOP
# still takes messages, but does not handle them, like one on a host that
# hangs. When it is killed after that, these messages are lost.
# boot-mon-reset.sh and up-thru-mon-reset.sh do this with other messages.
#
# Each OSD starts with only one monitor in mon_host, so that the test knows
# with which one it has its session.
# Run from build/:
#   ../qa/run-standalone.sh crimson/mon-session.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

declare -A MONS=(
    [a]=v2:127.0.0.1:7371 # git grep '\<7371\>' : there must be only one
    [b]=v2:127.0.0.1:7372 # git grep '\<7372\>' : there must be only one
    [c]=v2:127.0.0.1:7373 # git grep '\<7373\>' : there must be only one
    # only for TEST_monitors_replaced
    [d]=v2:127.0.0.1:7381 # git grep '\<7381\>' : there must be only one
    [e]=v2:127.0.0.1:7382 # git grep '\<7382\>' : there must be only one
    [f]=v2:127.0.0.1:7383 # git grep '\<7383\>' : there must be only one
)

function run() {
    local dir=$1
    shift

    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=${MONS[a]},${MONS[b]},${MONS[c]} "

    run_on_stores $dir "$@" || return 1
}

POOL=test
MON_ARGS="--osd_pool_default_crimson=true"

# the OSD's command line, as run_crimson_osd built it
declare -A OSD_CMDLINE

# start_cluster <dir> <monitor of osd.0> <of osd.1> <of osd.2> [<option for osd.0>...]
#
# The pool has one PG, and osd.0 is its primary. Without other options, an OSD
# stays with a monitor that does not answer. OSD_ARGS has options for all OSDs.
OSD_ARGS=
function start_cluster() {
    local dir=$1
    local -a osd_mons=($2 $3 $4)
    shift 4
    local -a args=(--mon_client_ping_timeout=3600)
    local id mon

    for mon in a b c; do
        run_mon $dir $mon --public-addr=${MONS[$mon]} $MON_ARGS || return 1
    done
    wait_for_quorum 60 3 || return 1
    # the state of the PG comes from the manager: no test touches mon.b
    run_mgr $dir x --mon-host=${MONS[b]} || return 1
    for id in 0 1 2; do
        local -a osd_args=(${args[@]} $OSD_ARGS)
        [ $id = 0 ] && osd_args+=("$@")
        run_store_osd $dir $id --debug-osd=20 \
            --mon-host=${MONS[${osd_mons[$id]}]} "${osd_args[@]}" || return 1
        local -a cmd
        mapfile -d '' cmd < /proc/$(cat $dir/osd.$id.pid)/cmdline
        OSD_CMDLINE[$id]=$(printf '%q ' "${cmd[@]}")
    done
    ceph osd primary-affinity 1 0 || return 1
    ceph osd primary-affinity 2 0 || return 1
    create_pool $POOL 1 1 || return 1
    wait_for_clean || return 1
    timeout 60 rados -p $POOL put obj /etc/hosts || return 1

    for id in 0 1 2; do
        if ! has_session ${osd_mons[$id]} $id; then
            echo "SETUP FAILED: osd.$id has no session with mon.${osd_mons[$id]}"
            return 1
        fi
    done
    local primary
    primary=$(ceph pg ls-by-pool $POOL -f json | jq '.pg_stats[0].acting_primary')
    if [ "$primary" != 0 ]; then
        echo "SETUP FAILED: osd.$primary is the primary"
        return 1
    fi
}

function has_session() {
    CEPH_ARGS='' ceph --admin-daemon $(get_asok_path mon.$1) sessions | grep -q "\"osd\.$2\""
}

function hang_mon() {
    local dir=$1
    local mon=$2
    kill -STOP $(cat $dir/mon.$mon.pid)
}

function get_pg_state() {
    ceph pg ls-by-pool $POOL -f json | jq -r '.pg_stats[0].state'
}

# wait_for_pg_state <seconds> <pattern> [<what it means if this fails>]
function wait_for_pg_state() {
    local seconds=$1
    local pattern=$2
    local failure=${3:-WRONG}
    local state i
    for ((i = 0; i < seconds; i++)); do
        state=$(get_pg_state)
        grep -q "$pattern" <<< "$state" && return 0
        sleep 1
    done
    echo "$failure: the PG is $state after $seconds seconds, not $pattern"
    return 1
}

# The PG must need the monitor of osd.0, which hangs, to go on.
function check_pg_is_stuck() {
    wait_for_pg_state 60 peering "SETUP FAILED" || return 1
    sleep 15
    if ! get_pg_state | grep peering; then
        echo "SETUP FAILED: the PG does not wait for mon.a"
        return 1
    fi
}

# starts a new interval, for which osd.0 must ask for up_thru
function lose_osd_2() {
    local dir=$1
    kill_daemons $dir KILL osd.2 || return 1
    ceph osd down 2 || return 1
}

function no_osd_crashed() {
    local dir=$1
    if grep 'Stopping all shards' $dir/osd.*.log; then
        echo "WRONG: an OSD crashed"
        return 1
    fi
}

# The PG has an acting set that it does not need, and asks for another.
function TEST_pg_temp_lost() {
    local dir=$1
    start_cluster $dir a b b || return 1
    local pgid
    pgid=$(ceph pg ls-by-pool $POOL -f json | jq -r '.pg_stats[0].pgid')
    local -a up=($(ceph pg map $pgid -f json | jq '.up[]'))

    hang_mon $dir a || return 1
    wait_for_quorum 60 2 || return 1
    ceph osd pg-temp $pgid ${up[0]} ${up[2]} ${up[1]} || return 1
    check_pg_is_stuck || return 1

    kill_daemons $dir KILL mon.a || return 1
    wait_for_pg_state 90 '^active+clean$' || return 1
    local -a acting=($(ceph pg map $pgid -f json | jq '.acting[]'))
    if [ "${acting[*]}" != "${up[*]}" ]; then
        echo "WRONG: the PG is on ${acting[*]}, not ${up[*]}"
        return 1
    fi
    no_osd_crashed $dir || return 1
}

# Two OSDs must report osd.2. The report of osd.0 is lost.
function TEST_failure_report_lost() {
    local dir=$1
    local MON_ARGS="$MON_ARGS --mon_osd_min_down_reporters=2"
    MON_ARGS+=" --mon_osd_reporter_subtree_level=osd"
    start_cluster $dir a b b || return 1

    hang_mon $dir a || return 1
    wait_for_quorum 60 2 || return 1
    kill_daemons $dir KILL osd.2 || return 1
    local id i
    for id in 0 1; do
        for ((i = 0; i < 90; i++)); do
            grep -q 'osd\.2 failed for' $dir/osd.$id.log && break
            sleep 1
        done
        if [ $i = 90 ]; then
            echo "SETUP FAILED: osd.$id does not report osd.2"
            return 1
        fi
    done
    sleep 5
    if ! ceph osd dump | grep 'osd.2 up'; then
        echo "SETUP FAILED: osd.2 is down without the report of osd.0"
        return 1
    fi

    kill_daemons $dir KILL mon.a || return 1
    for ((i = 0; i < 60; i++)); do
        ceph osd dump | grep 'osd.2 down' && break
        sleep 1
    done
    if [ $i = 60 ]; then
        echo "WRONG: osd.2 is still up"
        return 1
    fi
    no_osd_crashed $dir || return 1
}

# had_answer <dir> <osd> <line>: whether osd.2 has answered a ping of this OSD,
# after that line of its log. Needs --debug-ms=20.
function had_answer() {
    tail -n +$(($3 + 1)) $1/osd.$2.log |
        grep '>> osd\.2 .*<== .*osd_ping(ping_reply' > /dev/null
}

# osd.2 fails, comes back, and fails again before it answers a ping. The others
# must report it a second time.
function TEST_peer_fails_again() {
    local dir=$1
    local MON_ARGS="$MON_ARGS --mon_osd_min_down_reporters=2"
    MON_ARGS+=" --mon_osd_reporter_subtree_level=osd"
    local OSD_ARGS="--debug-ms=20"
    start_cluster $dir b b b || return 1

    local id i
    for id in 0 1; do
        for ((i = 0; i < 60; i++)); do
            had_answer $dir $id 0 && break
            sleep 1
        done
        if [ $i = 60 ]; then
            echo "SETUP FAILED: osd.$id does not log an answer of osd.2"
            return 1
        fi
    done

    # The first ping to the new osd.2 can be up to six seconds away. If it has
    # answered both OSDs before it is stopped, they start afresh, and the test
    # would show nothing. (wait_for_osd changes $i.)
    local round
    for ((round = 0; round < 4; round++)); do
        kill_daemons $dir KILL osd.2 || return 1
        wait_for_osd down 2 || return 1
        local -a lines=($(wc -l < $dir/osd.0.log) $(wc -l < $dir/osd.1.log))

        eval "${OSD_CMDLINE[2]}" '&'
        wait_for_osd up 2 || return 1
        kill -STOP $(cat $dir/osd.2.pid) || return 1
        # for what is on its way
        sleep 2
        had_answer $dir 0 ${lines[0]} && had_answer $dir 1 ${lines[1]} || break
    done
    if [ $round = 4 ]; then
        echo "SETUP FAILED: osd.2 always answers before it is stopped"
        return 1
    fi

    if ! wait_for_osd down 2; then
        echo "WRONG: osd.2 is still up, nobody reports it again"
        return 1
    fi
    no_osd_crashed $dir || return 1
}

# Nobody kills mon.a here: osd.0 has to find out that it does not answer.
function TEST_monitor_hangs() {
    local dir=$1
    start_cluster $dir a b b \
        --mon_client_ping_interval=2 --mon_client_ping_timeout=8 || return 1

    hang_mon $dir a || return 1
    wait_for_quorum 60 2 || return 1
    lose_osd_2 $dir || return 1

    wait_for_pg_state 60 '^active+undersized' || return 1
    if ! has_session b 0 && ! has_session c 0; then
        echo "WRONG: osd.0 has no session with another monitor"
        return 1
    fi
    no_osd_crashed $dir || return 1
}

# Replace a, b and c by d, e and f. The OSDs have their session with mon.a,
# which goes last. It has the lowest rank, so its rank does not change, and it
# keeps its connections until then. An OSD that does not follow the monmap knows
# only monitors that are gone after that.
#
# Returns 2 if this shows nothing, because every OSD has had to open a new
# session, and got the monmap with it.
function replace_monitors() {
    local dir=$1
    local mon id
    # A monitor drops a client when an election lasts for twice this time, or
    # when a message of the client has waited for longer than this.
    local MON_ARGS="$MON_ARGS --mon_lease=20"
    start_cluster $dir a a a || return 1

    local quorum=3
    for mon in d e f; do
        # it joins the others by itself
        run_mon $dir $mon --public-addr=${MONS[$mon]} $MON_ARGS || return 1
        wait_for_quorum 120 $((++quorum)) || return 1
    done
    local -x CEPH_ARGS="$CEPH_ARGS --mon-host=${MONS[d]},${MONS[e]},${MONS[f]}"
    for mon in c b a; do
        if [ $mon = a ] && ! grep -L 'active conn reset' $dir/osd.[0-2].log |
                grep osd; then
            return 2
        fi
        # the monitor ends when it sees this
        ceph mon rm $mon || return 1
        wait_for_quorum 120 $((--quorum)) || return 1
    done

    for id in 0 1 2; do
        comes_up_again $id || return 1
        if ! has_session d $id && ! has_session e $id && ! has_session f $id; then
            echo "WRONG: osd.$id has no session with a new monitor"
            return 1
        fi
    done
    if ! wait_for_clean; then
        echo "WRONG: the PG is not clean"
        return 1
    fi
    if ! timeout 60 rados -p $POOL put obj2 /etc/hosts; then
        echo "WRONG: a client cannot write"
        return 1
    fi
    no_osd_crashed $dir || return 1
}

function TEST_monitors_replaced() {
    local dir=$1
    local result i
    for i in 1 2 3; do
        result=0
        replace_monitors $dir || result=$?
        [ $result != 2 ] && return $result
        echo "every OSD has had to open a new session, starting over"
        teardown $dir || return 1
        setup $dir || return 1
    done
    echo "SETUP FAILED: no OSD keeps its session for long enough"
    return 1
}

# read_without_mons <pool> <object> <pid of a monitor>...: a client that has no
# connection with an OSD yet when the monitors die
function read_without_mons() {
    timeout 120 python3 - "$@" <<'EOF'
import os
import rados
import signal
import sys
import time

pool, obj, *mons = sys.argv[1:]
cluster = rados.Rados(rados_id='admin', conffile='')
cluster.conf_parse_env('CEPH_ARGS')
cluster.conf_set('rados_osd_op_timeout', '30')
cluster.connect()
ioctx = cluster.open_ioctx(pool)
cluster.wait_for_latest_osdmap()
for pid in mons:
    os.kill(int(pid), signal.SIGKILL)
# until the OSDs have noticed
time.sleep(5)
data = ioctx.read(obj, 1 << 20)
with open('/etc/hosts', 'rb') as f:
    good = data == f.read(1 << 20)
print('read %d bytes, %s' % (len(data), 'good' if good else 'WRONG'), flush=True)
# a normal exit would wait for the monitors
os._exit(0 if good else 1)
EOF
}

# With all monitors gone, the OSDs must still take connections, and stop when
# they are told to.
function TEST_all_monitors_gone() {
    local dir=$1
    start_cluster $dir a b b || return 1

    if ! read_without_mons $POOL obj $(cat $dir/mon.{a,b,c}.pid); then
        echo "WRONG: a client cannot read without a monitor"
        return 1
    fi

    # the beacon waits for a monitor
    CEPH_ARGS='' timeout 120 ceph --admin-daemon $(get_asok_path osd.0) send_beacon &
    sleep 2
    if ! kill_daemon $dir/osd.0.pid TERM "1 2 3 4 10 10 10"; then
        echo "WRONG: osd.0 does not stop"
        return 1
    fi
    no_osd_crashed $dir || return 1
}

main mon-session "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && ../qa/run-standalone.sh crimson/mon-session.sh"
# End:
