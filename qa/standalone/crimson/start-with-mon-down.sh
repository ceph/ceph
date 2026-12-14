#!/usr/bin/env bash
# A crimson OSD started while one of three monitors is down must come up:
# when a hunt picks only monitors that are down, the mon client has to give
# up on it and hunt again, as the classic MonClient does.
# https://tracker.ceph.com/issues/84438
#
# With mon_client_hunt_parallel 1 each hunt picks one monitor, so with mon.c
# down a third of the hunts pick it (one in six on a mon client that also
# picks the v1-only "-legacy" monmap entries of a mon_host without a v1:/v2:
# prefix). The OSD hunts at least three times as it starts
# (populate_config_from_mon() in the early-config child and in OSD::main,
# then the OSD's own mon client), and it is restarted ten times.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/start-with-mon-down.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON_A="127.0.0.1:7211" # git grep '\<7211\>' : there must be only one
    export CEPH_MON_B="127.0.0.1:7212" # git grep '\<7212\>' : there must be only one
    export CEPH_MON_C="127.0.0.1:7213" # git grep '\<7213\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON_A,$CEPH_MON_B,$CEPH_MON_C "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function TEST_start_with_mon_down() {
    local dir=$1
    local rounds=10

    run_mon $dir a --public-addr=$CEPH_MON_A || return 1
    run_mon $dir b --public-addr=$CEPH_MON_B || return 1
    run_mon $dir c --public-addr=$CEPH_MON_C || return 1
    wait_for_quorum 60 3 || return 1
    run_mgr $dir x || return 1
    # mon-client-ping-interval 2: a hunt stuck on mon.c is replaced after 2s
    # debug-monc 1: log the hunts
    run_crimson_osd $dir 0 --osd-objectstore=cyanstore \
        --crimson-memory=512M --crimson-reactor-backend=epoll \
        --mon-client-hunt-parallel=1 --mon-client-ping-interval=2 \
        --debug-monc=1 || return 1

    kill_daemons $dir TERM mon.c || return 1
    wait_for_quorum 60 2 || return 1

    local round
    for ((round = 1; round <= rounds; round++)); do
        echo "round $round: restarting osd.0"
        # the same command line, which run_crimson_osd built
        local pid=$(cat $dir/osd.0.pid)
        local -a cmd
        mapfile -d '' cmd < /proc/$pid/cmdline
        kill_daemons $dir TERM osd.0 || return 1
        ceph osd down 0 || return 1
        wait_for_osd down 0 || return 1
        "${cmd[@]}" &
        local osd_pid=$!
        local up=false
        local i
        for ((i = 0; i < 120; i++)); do
            if ceph osd dump | grep -q '^osd.0 up'; then
                up=true
                break
            fi
            sleep 1
        done
        if ! $up; then
            echo "osd.0 did not come up in round $round"
            # only the main process logs here: the early-config child logs
            # to stderr
            grep -c 'temp_mon_client.*waiting 15 seconds' $dir/osd.0.log
            # a process stuck before it wrote its pidfile (or its
            # early-config child) is not found by teardown
            pkill -9 -P $osd_pid
            kill -9 $osd_pid
            return 1
        fi
    done

    if grep 'Stopping all shards' $dir/osd.0.log; then
        echo "osd.0 crashed"
        return 1
    fi
    # how often a hunt was replaced, for the record
    grep -c 'continuing the hunt' $dir/osd.0.log || true
}

main start-with-mon-down "$@"
