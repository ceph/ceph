#!/usr/bin/env bash
# Messages that a crimson OSD gets too early or too late: they need an osdmap
# that the OSD does not have yet, or they are from before a split or merge.
#
# A client that does nothing keeps the osdmap that it has, if it does not ask for
# a new one every few seconds. An OSD that loses all its connections gets what the
# other OSDs had for it once they can reach it again.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/late-messages.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/split-merge-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7395" # git grep '\<7395\>' : there must be only one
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

# waiting_client <dir> <number> <seconds>: a client that connects, and writes the
# objects late1..late<number> only after the file $dir/go is there. It sends them
# all at once, with the osdmap from before, unless that is older than <seconds>.
function waiting_client() {
    local dir=$1
    local objects=$2
    local tick=$3
    timeout 900 python3 - $POOL $objects $dir $tick <<'END'
import os
import sys
import time
import rados

pool, objects, path = sys.argv[1], int(sys.argv[2]), sys.argv[3]
cluster = rados.Rados(conffile='')
cluster.conf_parse_env('CEPH_ARGS')
# At each second tick it asks for a new osdmap. Without an OSD for its requests
# it does so at each tick, and only then.
cluster.conf_set('objecter_tick_interval', sys.argv[4])
cluster.connect()
ioctx = cluster.open_ioctx(pool)
open(path + '/ready', 'w').close()
while not os.path.exists(path + '/go'):
    time.sleep(0.1)
writes = [ioctx.aio_write_full('late%d' % i, b'late%d' % i)
          for i in range(1, objects + 1)]
for write in writes:
    write.wait_for_complete()
failed = [w.get_return_value() for w in writes if w.get_return_value() < 0]
if failed:
    sys.exit('%d writes failed: %s' % (len(failed), failed[:5]))
END
}

function wait_for_file() {
    local i
    for ((i = 0; i < 120; i++)); do
        [ -e $1 ] && return 0
        sleep 0.5
    done
    echo "SETUP FAILED: no $1"
    return 1
}

# check_late_objects <dir> <number>
function check_late_objects() {
    local dir=$1
    local i
    for i in $(seq 1 $2); do
        timeout 60 rados -p $POOL get late$i $dir/actual || return 1
        if [ "$(cat $dir/actual)" != late$i ]; then
            echo "WRONG late$i: not the right data"
            return 1
        fi
    done
}

# count <file> <pattern>
function count() {
    grep -c -- "$2" $1
}

# wait_for_count <file> <pattern> <number>
function wait_for_count() {
    local i
    for ((i = 0; i < 300; i++)); do
        [ $(count $1 "$2") -ge $3 ] && return 0
        sleep 0.2
    done
    echo "SETUP FAILED: not $3 times '$2' in $1"
    return 1
}

# fail_sockets <osd> <0 or 1>: whether everything this OSD sends or receives
# breaks the connection
function fail_sockets() {
    CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.$1) \
        config set ms_inject_socket_failures $2
}

# newest_map <osd>
function newest_map() {
    CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.$1) status |
        jq -r .newest_map
}

# A client has a newer osdmap than the OSD, and the monitor does not answer. The
# OSD is told to stop while the request waits for the map.
function TEST_stop_while_request_waits_for_map() {
    local dir=$1
    local OSDS="0 1"

    # The OSDs tell each other about a new map with the heartbeats, so let there
    # be few. No longer interval is allowed.
    local -a args=(--debug-osd=20 --osd-heartbeat-interval=60
                   --crimson-reactor-backend=epoll)
    run_mon $dir a --osd_pool_default_size=1 --osd_pool_default_min_size=1 \
        --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        run_crimson_osd $dir $id "${args[@]}" || return 1
    done
    create_pool $POOL 1 1 || return 1
    wait_for_clean || return 1
    save_command_lines $dir

    # The monitor sends each new map to both OSDs. The one that has the PG loses
    # its connections until the monitor stands still.
    local osd=$(get_primary $POOL late1)
    local i epoch client flag=set
    for ((i = 0; i < 10; i++)); do
        fail_sockets $osd 1 || return 1
        ceph osd $flag noscrub || return 1
        [ $flag = set ] && flag=unset || flag=set
        epoch=$(ceph osd dump -f json | jq '.epoch')
        rm -f $dir/ready
        waiting_client $dir 1 5 &
        client=$!
        wait_for_file $dir/ready || return 1
        kill -STOP $(cat $dir/mon.a.pid) || return 1
        fail_sockets $osd 0 || return 1
        [ "$(newest_map $osd)" -lt "$epoch" ] && break
        # it got the map all the same
        kill -CONT $(cat $dir/mon.a.pid) || return 1
        kill $client
    done
    if [ $i = 10 ]; then
        echo "SETUP FAILED: osd.$osd has got each map at once"
        return 1
    fi

    local log=$dir/osd.$osd.log
    local waits='evt epoch is [0-9]*, i have [0-9]*, will wait'
    local before=$(count $log "$waits")
    touch $dir/go
    local result=0
    wait_for_count $log "$waits" $((before + 1)) || result=1
    local pid=$(cat $dir/osd.$osd.pid)
    if [ $result = 0 ]; then
        kill -TERM $pid || result=1
        for ((i = 0; i < 60; i++)); do
            kill -0 $pid 2>/dev/null || break
            sleep 1
        done
        if [ $i = 60 ]; then
            echo "WRONG: osd.$osd does not stop while a request waits for a map"
            # teardown would wait for minutes
            kill -KILL $pid
            result=1
        fi
    fi
    kill -CONT $(cat $dir/mon.a.pid) || return 1
    [ $result = 0 ] || return 1

    start_osds $osd || return 1
    if ! wait $client; then
        echo "WRONG: the write that had to wait failed"
        return 1
    fi
    check_late_objects $dir 1 || return 1
    check_no_crash $dir || return 1
}

# A client does not know that the PGs have merged. Its requests are for PGs that
# do not exist any more. The OSD has two cores: it must not assign these PGs to
# one, as the split that brings them back needs them on the core of their
# parent.
function TEST_requests_for_merged_pgs() {
    local dir=$1
    local REACTORS=2
    local OSD_ARGS="--debug-osd=20"
    local late=64

    start_cluster $dir replicated 16 2 || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    waiting_client $dir $late 600 &
    local client=$!
    wait_for_file $dir/ready || return 1

    ceph osd pool set $POOL crimson_allow_pg_merge true || return 1
    set_pg_num 2 || return 1
    wait_for_clean || return 1

    touch $dir/go
    local result=0
    if ! wait $client; then
        echo "WRONG: a client that had the old osdmap failed"
        result=1
    fi
    local id discarded=0
    for id in $OSDS; do
        discarded=$((discarded +
            $(count $dir/osd.$id.log 'is no longer here, discarding')))
    done
    if [ $discarded = 0 ]; then
        echo "SETUP FAILED: no request was for a PG that has merged"
        return 1
    fi

    set_pg_num 16 || result=1
    [ $result = 0 ] && { wait_for_clean || result=1; }
    if ! check_no_crash $dir; then
        echo "WRONG: an OSD crashed at the split after late requests"
        return 1
    fi
    [ $result = 0 ] || return 1
    check_objects $dir old || return 1
    check_late_objects $dir $late || return 1
}

# split_now <number>: to this number of PGs, without the mgr, which waits until
# the PGs are active
function split_now() {
    python3 - $POOL $1 <<'END'
import json
import sys
import rados

cluster = rados.Rados(conffile='')
cluster.conf_parse_env('CEPH_ARGS')
cluster.connect()
ret, _, status = cluster.mon_command(json.dumps({
    'prefix': 'osd pool set',
    'pool': sys.argv[1],
    'var': 'pg_num_actual',
    'val': sys.argv[2]}), b'')
if ret:
    sys.exit('%d: %s' % (ret, status))
END
}

# An OSD is about to get the PGs of the pool, but loses its connections. The
# other OSDs want to tell it about these PGs, then split them, and want to tell
# it about the PGs that they have now. It gets all of these messages after the
# new osdmaps. It must not create a PG as it was before the split, and split it:
# it may have the children already, and on another core.
function TEST_new_pg_message_from_before_split() {
    local dir=$1
    local REACTORS=2
    local OSD_ARGS="--debug-osd=20"

    start_cluster $dir replicated 4 1 || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    # it gets no PGs yet
    OSD_ARGS+=" --osd-crush-initial-weight=0" create_osd $dir 3 || return 1
    OSDS="0 1 2 3"
    # osd.3 will be the primary, and the others send it what they have
    local id
    for id in 0 1 2; do
        ceph osd primary-affinity $id 0 || return 1
    done
    # osd.3 takes its place. As long as osd.0 runs, the PGs keep it.
    kill_daemons $dir TERM osd.0 || return 1
    ceph osd down 0 || return 1
    ceph osd out 0 || return 1
    wait_for_peered_pgs || return 1

    local -A before
    for id in 1 2; do
        before[$id]=$(count $dir/osd.$id.log 'enter Started/Stray')
    done
    # Until the split is done, osd.3 gets nothing, not even heartbeats.
    ceph osd set nodown || return 1
    fail_sockets 3 1 || return 1
    local result=0
    ceph osd crush reweight osd.3 1 || result=1
    for id in 1 2; do
        wait_for_count $dir/osd.$id.log 'enter Started/Stray' \
            $((${before[$id]} + 4)) || result=1
    done
    sleep 2
    # pg_num is what the mgr would go back to
    ceph osd pool set $POOL pg_num 8 || result=1
    split_now 8 || result=1
    for id in 1 2; do
        wait_for_count $dir/osd.$id.log \
            'PGAdvanceMap::split_pg: .*: split committed' 4 || result=1
    done
    sleep 2

    # First it gets the new maps, from the monitor, and then all the messages.
    local epoch=$(ceph osd dump -f json | jq '.epoch')
    for id in 1 2; do
        kill -STOP $(cat $dir/osd.$id.pid) || return 1
    done
    fail_sockets 3 0 || result=1
    local i
    for ((i = 0; i < 120; i++)); do
        [ "$(newest_map 3)" -ge "$epoch" ] && break
        sleep 0.5
    done
    if [ $i = 120 ]; then
        echo "SETUP FAILED: osd.3 does not get the osdmap $epoch"
        result=1
    fi
    for id in 1 2; do
        kill -CONT $(cat $dir/osd.$id.pid) || return 1
    done
    [ $result = 0 ] || return 1

    wait_for_clean || result=1
    if ! check_no_crash $dir; then
        echo "WRONG: an OSD crashed after a message from before the split"
        return 1
    fi
    if [ $result != 0 ]; then
        echo "WRONG: the PGs do not get clean after the split"
        return 1
    fi
    if ! grep -q 'not creating the pg, it has moved, split or merged since' \
            $dir/osd.3.log; then
        echo "SETUP FAILED: osd.3 got no message from before the split"
        return 1
    fi
    check_objects $dir old || return 1
}

# waits until all PGs of the pool are active
function wait_for_peered_pgs() {
    local i
    for ((i = 0; i < 120; i++)); do
        ceph pg ls-by-pool $POOL -f json |
            jq -e '.pg_stats | length > 0 and
                all(.state | startswith("active")) and
                all(.acting | length == 2)' > /dev/null && return 0
        sleep 1
    done
    ceph pg ls-by-pool $POOL
    echo "SETUP FAILED: the PGs are not active without osd.0"
    return 1
}

main late-messages "$@"
