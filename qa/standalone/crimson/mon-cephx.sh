#!/usr/bin/env bash
# Crimson OSDs and their monitors, with cephx. Apart from a variant of
# up-thru-mon-reset.sh, the other tests here run without authentication.
#
# An OSD gets two things from a monitor: tickets, with which it connects to
# other OSDs, and rotating keys, with which it checks the tickets of those who
# connect to it. It must keep both when the session with the monitor ends. And
# when the monitors refuse its own key, it must end if it is starting, and go
# on trying if it is not.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/mon-cephx.sh

# the store does not matter here
STORES=${STORES:-bluestore}

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

declare -A MONS=(
    [a]=v2:127.0.0.1:7377 # git grep '\<7377\>' : there must be only one
    [b]=v2:127.0.0.1:7378 # git grep '\<7378\>' : there must be only one
    [c]=v2:127.0.0.1:7379 # git grep '\<7379\>' : there must be only one
)

function run() {
    local dir=$1
    shift

    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=cephx --auth_service_required=cephx --auth_client_required=cephx "
    CEPH_ARGS+="--mon-host=${MONS[a]},${MONS[b]},${MONS[c]} "
    CEPH_ARGS+="--keyring=$dir/keyring "
    # The monitors make a new key for the OSDs every 60 seconds then, not every
    # hour. They use it for tickets 60 seconds later. An OSD fetches it, and
    # renews its own tickets, with more than 25 seconds to spare. While there is
    # no monitor nothing expires: an OSD only looks up the number of the key.
    CEPH_ARGS+="--auth_service_ticket_ttl=60 "

    run_on_stores $dir "$@" || return 1
}

POOL=test
MON_ARGS="--osd_pool_default_crimson=true"

# the command line of osd.0, as run_crimson_osd built it
OSD_CMD=()

# start_cluster <dir> <number of OSDs>
function start_cluster() {
    local dir=$1
    local osds=$2
    local mon id

    # for the monitors, the ceph CLI and the mgr. run_crimson_osd writes one
    # for each OSD.
    ceph-authtool --create-keyring $dir/keyring --gen-key -n mon. \
        --cap mon 'allow *' || return 1
    ceph-authtool $dir/keyring --gen-key -n client.admin \
        --cap mon 'allow *' --cap osd 'allow *' --cap mgr 'allow *' || return 1
    ceph-authtool $dir/keyring --gen-key -n mgr.x \
        --cap mon 'allow profile mgr' --cap osd 'allow *' || return 1

    for mon in a b c; do
        run_mon $dir $mon --public-addr=${MONS[$mon]} $MON_ARGS || return 1
    done
    wait_for_quorum 120 3 || return 1
    run_mgr $dir x || return 1
    # debug-monc and debug-ms 1: the tests look for sessions and connections
    # in the log
    for ((id = 0; id < osds; id++)); do
        run_store_osd $dir $id --keyring=$dir/$id/keyring \
            --mon_client_ping_interval=2 \
            --debug-monc=1 --debug-ms=1 || return 1
    done
    mapfile -d '' -t OSD_CMD < /proc/$(cat $dir/osd.0.pid)/cmdline
}

# the monitors again, after they were killed
function restart_mons() {
    local dir=$1
    local mon
    for mon in a b c; do
        activate_mon $dir $mon --public-addr=${MONS[$mon]} $MON_ARGS || return 1
    done
    wait_for_quorum 120 3 || return 1
}

# wait_for_session <osd>: with any monitor
function wait_for_session() {
    local id=$1
    local deadline=$((SECONDS + 120))
    local mon
    while [ $SECONDS -lt $deadline ]; do
        for mon in a b c; do
            CEPH_ARGS='' timeout 30 ceph --admin-daemon $(get_asok_path mon.$mon) sessions |
                grep -q "\"osd\.$id\"" && return 0
        done
        sleep 1
    done
    echo "WRONG: osd.$id has no session with a monitor after 120 seconds"
    return 1
}

# where the log of each OSD was at the last mark_logs
LOG_START=()

function mark_logs() {
    local dir=$1
    local log id
    for log in $dir/osd.[0-9].log; do
        id=${log%.log}
        LOG_START[${id##*.}]=$(($(wc -l < $log) + 1))
    done
}

# new_log <dir> <osd>: its log since mark_logs
function new_log() {
    tail -n +${LOG_START[$2]} $1/osd.$2.log
}

# wait_for_log <dir> <osd> <seconds> <pattern>
function wait_for_log() {
    local dir=$1
    local id=$2
    local deadline=$((SECONDS + $3))
    local pattern=$4
    while [ $SECONDS -lt $deadline ]; do
        new_log $dir $id | grep "$pattern" > /dev/null && return 0
        sleep 1
    done
    echo "osd.$id does not log '$pattern'"
    return 1
}

# Also in the output of start_osd: osd.0 reads its configuration in a process
# of its own, and only its output tells if that one crashed.
CRASH="Stopping all shards|Aborting on shard|Segmentation fault|Assertion .* failed"
CRASH+="|In function '|ERROR: AddressSanitizer|runtime error:"

function no_osd_crashed() {
    local dir=$1
    if grep -E "$CRASH" $dir/osd.*.log; then
        echo "WRONG: an OSD crashed"
        return 1
    fi
}

# The client has two connections to the cluster: "connected" has one to osd.0
# as well, and "idle" has none until it is told to read or write.
function start_client() {
    local dir=$1
    cat > $dir/client.py <<'EOF'
import os
import rados
import sys


def connect():
    cluster = rados.Rados(rados_id='admin', conffile='')
    cluster.conf_parse_env('CEPH_ARGS')
    cluster.conf_set('rados_osd_op_timeout', '180')
    cluster.connect()
    ioctx = cluster.open_ioctx(sys.argv[1])
    cluster.wait_for_latest_osdmap()
    return ioctx


def content(obj):
    return obj.encode() * 1000


def handle(command, *args):
    if command == 'connect':
        for who in args:
            clients[who] = connect()
        return
    who, obj = args
    if command == 'write':
        clients[who].write_full(obj, content(obj))
    elif clients[who].read(obj, 1 << 20) != content(obj):
        raise ValueError('WRONG data')


clients = {}
for line in sys.stdin:
    try:
        handle(*line.split())
        print('ok', flush=True)
    except Exception as e:
        print(repr(e), flush=True)
# a normal exit could wait for the monitors
os._exit(0)
EOF
    coproc CLIENT { timeout 1800 python3 $dir/client.py $POOL; }
    if ! client connect connected idle || ! client write connected obj1; then
        echo "SETUP FAILED: no client"
        return 1
    fi
}

# client <command> <argument>...
function client() {
    echo "$@" >&${CLIENT[1]} || return 1
    client_result
}

function client_result() {
    local result
    if ! read -t 210 -r result <&${CLIENT[0]}; then
        echo "no answer from the client"
        return 1
    fi
    echo "client: $result"
    [ "$result" = ok ]
}

# at the end of its input, the client ends
function stop_client() {
    eval "exec ${CLIENT[1]}>&-"
}

# the numbers of the rotating keys for the OSDs: the last, the current and the
# next one. The rest of the dump is secret.
function osd_key_ids() {
    timeout 60 ceph auth dump-keys -f json |
        jq '.data.rotating_secrets[] | select(.entity.type_str == "osd") |
            .secrets.keys[].id'
}

# fail_sockets <osd> <0 or 1>: whether everything this OSD sends or receives
# breaks the connection
function fail_sockets() {
    CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.$1) \
        config set ms_inject_socket_failures $2
}

function TEST_monitors_away() {
    local dir=$1
    local id
    start_cluster $dir 3 || return 1
    ceph osd primary-affinity 1 0 || return 1
    ceph osd primary-affinity 2 0 || return 1
    create_pool $POOL 1 1 || return 1
    wait_for_clean || return 1
    local primary
    primary=$(ceph pg ls-by-pool $POOL -f json | jq '.pg_stats[0].acting_primary')
    if [ "$primary" != 0 ]; then
        echo "SETUP FAILED: osd.$primary is the primary"
        return 1
    fi
    start_client $dir || return 1
    local -a keys=($(osd_key_ids))
    if [ ${#keys[@]} != 3 ]; then
        echo "SETUP FAILED: ${#keys[@]} keys for the OSDs, not 3"
        return 1
    fi
    local newest_key=${keys[2]}

    mark_logs $dir
    kill_daemons $dir KILL mon || return 1
    for id in 0 1 2; do
        if ! wait_for_log $dir $id 60 'active conn reset'; then
            echo "SETUP FAILED: osd.$id has not lost its monitor"
            return 1
        fi
    done

    if ! client write connected obj2 || ! client read connected obj1; then
        echo "WRONG: a client that is connected cannot go on without a monitor"
        return 1
    fi
    if ! client write idle obj3 || ! client read idle obj2; then
        echo "WRONG: a client cannot connect to an OSD without a monitor"
        return 1
    fi

    # Break the connections of the replicas while osd.0 sends them a write.
    # It can only end on new ones.
    mark_logs $dir
    fail_sockets 1 1 || return 1
    fail_sockets 2 1 || return 1
    echo write connected obj4 >&${CLIENT[1]} || return 1
    local broken=true
    # 80 seconds for both: the write of the client fails after 180
    local deadline=$((SECONDS + 80))
    for id in 1 2; do
        wait_for_log $dir 0 $((deadline - SECONDS)) "(cluster.*>> osd\.$id .*fault" ||
            broken=false
    done
    fail_sockets 1 0 || return 1
    fail_sockets 2 0 || return 1
    if ! $broken; then
        echo "SETUP FAILED: osd.0 is still connected with a replica"
        return 1
    fi
    if ! client_result || ! client read idle obj4; then
        echo "WRONG: the OSDs cannot connect to each other without a monitor"
        return 1
    fi
    for id in 1 2; do
        # either of the two can be the one that connects
        if ! new_log $dir 0 | grep "(cluster.*>> osd\.$id .*connected: gs=" &&
                ! new_log $dir $id | grep "(cluster.*>> osd\.0 .*connected: gs="; then
            echo "SETUP FAILED: no new connection between osd.0 and osd.$id"
            return 1
        fi
    done

    restart_mons $dir || return 1
    for id in 0 1 2; do
        wait_for_session $id || return 1
    done
    # until the tickets need a key that did not exist when the monitors went
    # away: at most two minutes after that
    deadline=$((SECONDS + 240))
    while keys=($(osd_key_ids)); [ "${keys[1]:-0}" -le $newest_key ]; do
        if [ $SECONDS -ge $deadline ]; then
            echo "SETUP FAILED: the monitors do not replace their keys"
            return 1
        fi
        sleep 1
    done
    # each command is a new client, with new tickets
    if ! timeout 120 rados -p $POOL put obj5 /etc/hosts; then
        echo "WRONG: a new client cannot write"
        return 1
    fi
    for id in 0 1 2; do
        if ! timeout 120 ceph tell osd.$id version; then
            echo "WRONG: osd.$id has no new keys"
            return 1
        fi
    done
    if ! client write idle obj6 || ! client read connected obj6; then
        echo "WRONG: the clients from before cannot go on"
        return 1
    fi
    stop_client
    no_osd_crashed $dir || return 1
}

# The monitors throw away the keys for the OSDs and make new ones, which new
# clients use at once. The OSDs learn that from the monmap.
function TEST_keys_wiped() {
    local dir=$1
    local id
    start_cluster $dir 3 || return 1
    create_pool $POOL 1 1 || return 1
    wait_for_clean || return 1
    start_client $dir || return 1

    mark_logs $dir
    timeout 60 ceph auth wipe-rotating-service-keys || return 1
    for id in 0 1 2; do
        if ! wait_for_log $dir $id 30 'auth epoch has changed'; then
            echo "WRONG: osd.$id does not notice that its keys were wiped"
            return 1
        fi
    done
    # each command is a new client
    if ! timeout 120 rados -p $POOL put obj2 /etc/hosts; then
        echo "WRONG: a new client cannot write"
        return 1
    fi
    for id in 0 1 2; do
        if ! timeout 120 ceph tell osd.$id version; then
            echo "WRONG: osd.$id has no new keys"
            return 1
        fi
        comes_up_again $id || return 1
    done
    if ! client write idle obj3 || ! client read connected obj3; then
        echo "WRONG: the clients from before cannot go on"
        return 1
    fi
    stop_client
    no_osd_crashed $dir || return 1
}

function stop_osd() {
    local dir=$1
    kill_daemons $dir TERM osd.0 || return 1
    ceph osd down 0 || return 1
    wait_for_osd down 0 || return 1
}

# start_osd <seconds> <log> [<option>...]: osd.0 again. OSD_PID is the process
# to wait for. The time limit also ends an OSD that hangs before it writes its
# pid file: teardown does not find that one.
function start_osd() {
    timeout -s KILL $1 "${OSD_CMD[@]}" "${@:3}" > $2 2>&1 &
    OSD_PID=$!
}

function wait_until_up() {
    local deadline=$((SECONDS + 180))
    while [ $SECONDS -lt $deadline ]; do
        timeout 60 ceph osd dump | grep '^osd\.0 up' && return 0
        if ! kill -0 $OSD_PID; then
            echo "WRONG: osd.0 has ended"
            return 1
        fi
        sleep 1
    done
    echo "WRONG: osd.0 is not up after 180 seconds"
    return 1
}

# wait_for_refusal <dir> <log>: the OSD of start_osd must end and say why
function wait_for_refusal() {
    local dir=$1
    local log=$2
    local status=0
    wait $OSD_PID || status=$?
    no_osd_crashed $dir || return 1
    if ! grep 'server allowed_methods' $log; then
        echo "SETUP FAILED: no monitor has refused the key"
        return 1
    fi
    if [ $status = 137 ]; then
        echo "WRONG: the OSD does not end"
        return 1
    fi
    if [ $status = 0 ] || ! grep 'unable to connect to cluster' $log; then
        echo "WRONG: the OSD ends with status $status and does not say why"
        return 1
    fi
}

# An OSD that starts with a key that is not its own must not wait for ever.
function TEST_wrong_key() {
    local dir=$1
    local keyring=$dir/0/keyring
    local log
    start_cluster $dir 1 || return 1
    stop_osd $dir || return 1
    cp $keyring $dir/right-keyring || return 1
    ceph-authtool --create-keyring $keyring --gen-key -n osd.0 || return 1

    log=$dir/osd.0.wrong-key.log
    start_osd 120 $log
    wait_for_refusal $dir $log || return 1

    # The same when the monitors take longer to answer than the first hunt
    # lasts: then a later hunt, which runs in the background, is refused.
    log=$dir/osd.0.slow-monitors.log
    kill -STOP $(cat $dir/mon.{a,b,c}.pid) || return 1
    start_osd 180 $log
    local i
    for ((i = 0; i < 60; i++)); do
        grep 'continuing the hunt' $log && break
        sleep 1
    done
    kill -CONT $(cat $dir/mon.{a,b,c}.pid) || return 1
    if [ $i = 60 ]; then
        echo "SETUP FAILED: osd.0 does not start a second hunt"
        return 1
    fi
    wait_for_refusal $dir $log || return 1

    cp $dir/right-keyring $keyring || return 1
    start_osd 900 $dir/osd.0.right-key.log
    wait_until_up || return 1
    no_osd_crashed $dir || return 1
}

# A running OSD whose key is removed must go on trying, and find a monitor when
# the key is back.
function TEST_key_removed() {
    local dir=$1
    start_cluster $dir 1 || return 1
    ceph auth rm osd.0 || return 1

    mark_logs $dir
    kill_daemons $dir KILL mon || return 1
    restart_mons $dir || return 1
    if ! wait_for_log $dir 0 120 'server allowed_methods'; then
        echo "SETUP FAILED: no monitor has refused the key"
        return 1
    fi

    # It must connect once to each monitor in each hunt. The messenger must not
    # try a connection again that was refused.
    mark_logs $dir
    if ! wait_for_log $dir 0 60 'connecting to mon\.'; then
        echo "WRONG: osd.0 does not go on trying"
        return 1
    fi
    sleep 10
    local connects refusals
    connects=$(new_log $dir 0 | grep -c 'connecting to mon\.')
    refusals=$(new_log $dir 0 | grep -c 'server allowed_methods')
    # up to three may be from the hunt before
    if [ $refusals -gt $((connects + 3)) ]; then
        echo "WRONG: osd.0 was refused $refusals times on $connects connections"
        return 1
    fi

    no_osd_crashed $dir || return 1
    if ! kill -0 $(cat $dir/osd.0.pid); then
        echo "WRONG: osd.0 has ended"
        return 1
    fi

    mark_logs $dir
    # as run_crimson_osd does it
    ceph -i $dir/0/keyring auth add osd.0 osd 'allow *' \
        mon 'allow profile osd' mgr 'allow profile osd' || return 1
    # The monitors may also list a session that the OSD does not know of.
    if ! wait_for_log $dir 0 120 'found mon\.'; then
        echo "WRONG: osd.0 has no session with a monitor"
        return 1
    fi
    comes_up_again 0 || return 1
    no_osd_crashed $dir || return 1
}

# With auth_exit_on_failure, a running OSD must end when all monitors refuse it.
function TEST_exit_when_refused() {
    local dir=$1
    start_cluster $dir 1 || return 1
    # not "pid": kill_daemons changes that
    local osd_pid=$(cat $dir/osd.0.pid)
    CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.0) \
        config set auth_exit_on_failure 42 || return 1
    ceph auth rm osd.0 || return 1

    mark_logs $dir
    kill_daemons $dir KILL mon || return 1
    restart_mons $dir || return 1
    if ! wait_for_log $dir 0 120 'server allowed_methods'; then
        echo "SETUP FAILED: no monitor has refused the key"
        return 1
    fi
    # each of the three has to refuse it in the same hunt
    local i status=0
    for ((i = 0; i < 60; i++)); do
        kill -0 $osd_pid || break
        sleep 1
    done
    if [ $i = 60 ]; then
        echo "WRONG: osd.0 goes on"
        return 1
    fi
    wait $osd_pid || status=$?
    if [ $status != 42 ]; then
        echo "WRONG: osd.0 ends with status $status, not 42"
        return 1
    fi
    no_osd_crashed $dir || return 1
}

# An OSD that starts while there is no monitor must not wait for ever for its
# configuration, and must end when it is told to.
function TEST_start_without_monitors() {
    local dir=$1
    local log status
    start_cluster $dir 1 || return 1
    stop_osd $dir || return 1
    kill_daemons $dir KILL mon || return 1

    log=$dir/osd.0.no-config.log
    start_osd 120 $log --client_mount_timeout=10
    status=0
    wait $OSD_PID || status=$?
    no_osd_crashed $dir || return 1
    if [ $status = 137 ]; then
        echo "WRONG: osd.0 waits for its configuration for ever"
        return 1
    fi
    if [ $status = 0 ] || ! grep 'unable to connect to cluster: no config' $log; then
        echo "WRONG: osd.0 ends with status $status and does not say why"
        return 1
    fi

    # With no configuration to wait for, it gets as far as its own session. The
    # number of CPUs was in the configuration.
    log=$dir/osd.0.no-session.log
    mark_logs $dir
    start_osd 240 $log --no-mon-config --crimson_cpu_num=1
    if ! wait_for_log $dir 0 120 'continuing the hunt'; then
        echo "SETUP FAILED: osd.0 does not wait for a monitor"
        return 1
    fi
    kill -TERM $(cat $dir/osd.0.pid) || return 1
    status=0
    wait $OSD_PID || status=$?
    no_osd_crashed $dir || return 1
    if [ $status != 0 ]; then
        echo "WRONG: osd.0 ends with status $status after SIGTERM"
        return 1
    fi

    restart_mons $dir || return 1
    start_osd 900 $dir/osd.0.with-monitors.log
    wait_until_up || return 1
    no_osd_crashed $dir || return 1
}

main mon-cephx "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && ../qa/run-standalone.sh crimson/mon-cephx.sh"
# End:
