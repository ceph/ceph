#!/usr/bin/env bash
# Crimson OSDs whose mon sessions keep dropping. A hunt closes its
# connections to a monitor and opens new ones to the same address while the
# old ones may still have auth frames in flight, which must not reach the new
# ones: https://tracker.ceph.com/issues/84453
# Run from build/:
#   ../qa/run-standalone.sh crimson/mon-reconnect.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7208" # git grep '\<7208\>' : there must be only one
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

function TEST_mon_session_resets() {
    local dir=$1

    # debug-ms 1: at the default debug-ms 20 the mon would log every
    # keepalive of the OSDs
    run_mon $dir a --osd_pool_default_crimson=true --debug-ms=1 || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        # mon-client-hunt-interval: the mon client starts a new hunt before
        # the monitor could answer, so hunts overlap. Each one gets more time,
        # up to 0.1s, until one succeeds.
        # mon-client-ping-interval: more messages that can fail
        # debug-monc 1: log the session resets
        run_crimson_osd $dir $id --mon-client-hunt-interval=0.01 \
            --mon-client-ping-interval=0.02 --debug-monc=1 || return 1
    done
    # Sleep 1 ms after a socket read, before the protocol handles what it
    # read: an auth frame that arrives just before a new hunt closes its
    # connection is then handled after the new hunt opened its own.
    for id in 0 1 2; do
        CEPH_ARGS='' ceph daemon $(get_asok_path osd.$id) config set ms_inject_internal_delays 0.001 || return 1
    done

    # mon.a drops a session now and then, so the OSDs hunt again and again.
    # Keep it up until each OSD has lost its session $min_resets times, for
    # at most $timeout seconds, and stop early when an OSD crashes.
    ceph config set mon.a ms_inject_socket_failures 50 || return 1
    local min_resets=30
    local timeout=300
    local deadline=$((SECONDS + timeout))
    while [ $SECONDS -lt $deadline ]; do
        local enough=true
        for id in 0 1 2; do
            if grep -q 'Stopping all shards' $dir/osd.$id.log; then
                break 2
            fi
            if [ $(grep -c 'active conn reset' $dir/osd.$id.log) -lt $min_resets ]; then
                enough=false
            fi
        done
        $enough && break
        sleep 5
    done
    ceph config rm mon.a ms_inject_socket_failures || return 1
    for id in 0 1 2; do
        CEPH_ARGS='' ceph daemon $(get_asok_path osd.$id) config set ms_inject_internal_delays 0 || return 1
    done

    for id in 0 1 2; do
        # a fatal signal, a failed assert included, logs "Aborting Got
        # SIG... on shard N - Stopping all shards"
        if grep 'Stopping all shards' $dir/osd.$id.log; then
            echo "osd.$id crashed"
            return 1
        fi
        if ! kill -0 $(cat $dir/osd.$id.pid); then
            echo "osd.$id is gone"
            return 1
        fi
    done
    # The test is only worth something if every OSD lost its session, and
    # every OSD must have one again: each must get a new osdmap.
    for id in 0 1 2; do
        if ! grep -q 'active conn reset' $dir/osd.$id.log; then
            echo "osd.$id never lost its mon session"
            return 1
        fi
    done
    ceph osd set noout || return 1
    local epoch=$(ceph osd dump --format=json | jq -r .epoch)
    for id in 0 1 2; do
        local newest=0
        local i
        for ((i = 0; i < 60; i++)); do
            newest=$(CEPH_ARGS='' ceph daemon $(get_asok_path osd.$id) status | jq -r .newest_map)
            [ "$newest" -ge "$epoch" ] && break
            sleep 1
        done
        if [ "$newest" -lt "$epoch" ]; then
            echo "osd.$id is at osdmap $newest, not $epoch: no mon session"
            return 1
        fi
    done
    grep -c 'active conn reset' $dir/osd.*.log
}

main mon-reconnect "$@"
