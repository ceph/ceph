#!/usr/bin/env bash
# A lossless connection between crimson OSDs moves to another reactor when
# its peer reconnects on a socket that reactor accepted. The OSD must keep
# running the connection's messages on the reactor that holds the
# connection's pipelines (https://tracker.ceph.com/issues/74203).
#
# Without the fix, the first EC sub-write or peering message after such a
# move enters a pipeline stage of the old reactor: a build with assertions
# aborts in PipelineHandle::enter_maybe_sync(); without them (NDEBUG) the
# check is compiled out and the reactors share the stage unsynchronized.
# Either way the test fails without the fix: it requires the log line the
# fix adds for each move.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/conn-shard-change.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7209" # git grep '\<7209\>' : there must be only one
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
OSDS="0 1 2"
REACTORS=3

function osd_alive() {
    local dir=$1
    local id=$2
    kill -0 $(cat $dir/osd.$id.pid) 2>/dev/null
}

function set_socket_failures() {
    local dir=$1
    local rate=$2
    local id
    for id in $OSDS; do
        CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.$id) \
            config set ms_inject_socket_failures $rate || return 1
    done
}

function TEST_ec_writes_while_cluster_connections_move() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        # BlueStore: CyanStore cannot apply some EC sub-write transactions
        run_crimson_osd $dir $id --osd-objectstore=bluestore \
            --crimson-reactor-backend=epoll \
            --crimson-cpu-num=$REACTORS || return 1
    done
    for id in $OSDS; do
        # each OSD must run several reactors, or no connection can move
        # (get_early_config() starts crimson_cpu_num reactors)
        local reactors=$(CEPH_ARGS='' ceph --admin-daemon \
            $(get_asok_path osd.$id) config get crimson_cpu_num |
            jq -r .crimson_cpu_num)
        if [ "$reactors" != $REACTORS ]; then
            echo "osd.$id runs '$reactors' reactors, not $REACTORS"
            return 1
        fi
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
        crush-failure-domain=osd || return 1
    create_pool $POOL 8 8 erasure ecprofile || return 1
    wait_for_clean || return 1

    # Break the OSDs' sockets often, so that their cluster connections
    # reconnect, each time on the reactor that accepts the new socket,
    # while EC sub-writes keep flowing over them.
    set_socket_failures $dir 200 || return 1
    timeout 600 rados -p $POOL bench 90 write -t 16 -b 16384 --no-cleanup
    local bench=$?
    for id in $OSDS; do
        if ! osd_alive $dir $id; then
            echo "osd.$id died while its connections reconnected"
            tail -20 $dir/osd.$id.log
            return 1
        fi
    done
    set_socket_failures $dir 0 || return 1
    if [ $bench != 0 ]; then
        echo "rados bench write failed: $bench"
        return 1
    fi

    echo "connections reused by a reconnect:" \
        $(cat $dir/osd.*.log | grep -c 'replaced (reconnected)')
    # The test only means something if a connection with OSD state moved
    # to another reactor: OSD::ms_handle_shard_change() logs each such move.
    local moves=$(cat $dir/osd.*.log | grep -c 'moves from core')
    echo "connections with OSD state that moved to another reactor: $moves"
    if [ "$moves" = 0 ]; then
        echo "no connection with OSD state moved: nothing was tested"
        return 1
    fi

    wait_for_clean || return 1
    timeout 300 rados -p $POOL bench 30 seq -t 16 || return 1
    for id in $OSDS; do
        osd_alive $dir $id || return 1
    done
}

main conn-shard-change "$@"
