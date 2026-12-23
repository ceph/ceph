#!/usr/bin/env bash
# A crimson OSD must come up even when its mon session resets while it boots:
# the MOSDBoot, or the version request that start_boot() waits for, can be
# lost with the session, and the OSD has to send it again on the next one, as
# the classic OSD does from ms_handle_connect().
# https://tracker.ceph.com/issues/84451
#
# The mon injects socket failures, as the classic mons did in the teuthology
# job of the tracker, so the OSD's mon session resets over and over. The OSD
# is marked down several times: each time it boots again (OSD::restart()) and
# must be up and active within two minutes.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/boot-mon-reset.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7207" # git grep '\<7207\>' : there must be only one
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

function osd_state() {
    local id=$1
    CEPH_ARGS='' timeout 10 ceph --admin-daemon $(get_asok_path osd.$id) \
        status 2>/dev/null | jq -r .state
}

function set_mon_injection() {
    local rate=$1
    CEPH_ARGS='' ceph --admin-daemon $(get_asok_path mon.a) \
        config set ms_inject_socket_failures $rate
}

# Wait up to $2 seconds until the mon has osd.$1 up and the OSD itself is
# active: an OSD that gets the up and the next down in one map stays booting.
function wait_up_and_active() {
    local id=$1
    local deadline=$((SECONDS + $2))
    while [ $SECONDS -lt $deadline ]; do
        if timeout 20 ceph osd dump 2>/dev/null | grep -q "^osd.$id up" &&
           [ "$(osd_state $id)" = active ]; then
            return 0
        fi
        sleep 1
    done
    return 1
}

function TEST_boot_through_mon_resets() {
    local dir=$1
    local rounds=20

    # debug-ms 1: the mon logs every message at the default debug-ms 20
    run_mon $dir a --debug-ms=1 || return 1
    run_mgr $dir x || return 1
    # mon-client-hunt-interval: a failed handshake is retried after 1.5s, not
    # 4.5s. mon-client-ping-interval: more messages that can fail.
    # osd-max-markdown-count: the OSD is marked down once per round
    # debug-osd and debug-monc 1: log the boots, the session resets and what
    # is sent again
    run_crimson_osd $dir 0 --osd-objectstore=cyanstore \
        --crimson-memory=512M --crimson-reactor-backend=epoll \
        --mon-client-hunt-interval=1 --mon-client-ping-interval=1 \
        --osd-max-markdown-count=1000 \
        --debug-osd=1 --debug-monc=1 || return 1
    local pid=$(cat $dir/osd.0.pid)

    # One socket read or write of the mon in 50 fails, which closes that
    # connection: the mon drops what the OSD sent on it and it had not
    # handled yet, such as a MOSDBoot. The ceph CLI and the mgr reconnect and
    # send their requests again. Injecting on the crimson OSD instead stalls
    # its mon client in reconnects, and the OSD gets no map at all.
    set_mon_injection 50 || return 1

    local round
    for ((round = 1; round <= rounds; round++)); do
        echo "round $round: marking osd.0 down"
        local start=$SECONDS
        if ! timeout 60 ceph osd down 0; then
            echo "could not mark osd.0 down in round $round"
            ceph osd dump
            return 1
        fi
        if ! wait_up_and_active 0 120; then
            echo "osd.0 did not come up again in round $round"
            CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.0) status
            set_mon_injection 0
            ceph osd dump
            return 1
        fi
        echo "round $round: osd.0 up and active after $((SECONDS - start))s"
        kill -0 $pid || return 1
    done

    set_mon_injection 0 || return 1

    if grep 'Stopping all shards' $dir/osd.0.log; then
        echo "osd.0 crashed"
        return 1
    fi
    # the test is only worth something if sessions reset during the boots,
    # and the OSD sent the boot or its version request again
    local resets=$(grep -c 'active conn reset' $dir/osd.0.log)
    local boots=$(grep -c 'new mon session while booting' $dir/osd.0.log)
    local versions=$(grep -c 'version request [0-9]* again' $dir/osd.0.log)
    echo "mon session resets: $resets, boots sent again: $boots," \
         "version requests sent again: $versions"
    [ $resets -gt 0 ] || return 1
    [ $((boots + versions)) -gt 0 ] || return 1
}

main boot-mon-reset "$@"
