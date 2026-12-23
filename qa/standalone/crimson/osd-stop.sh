#!/usr/bin/env bash
# "ceph osd stop" must end the process of a crimson OSD, as SIGTERM does, and
# the OSD must come back when it is started again.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/osd-stop.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7384" # git grep '\<7384\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function TEST_osd_stop() {
    local dir=$1
    local i

    run_mon $dir a --osd_pool_default_size=2 --osd_pool_default_min_size=1 \
        --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    run_crimson_osd $dir 0 --crimson-reactor-backend=epoll || return 1
    run_crimson_osd $dir 1 --crimson-reactor-backend=epoll || return 1
    create_pool test 1 1 || return 1
    wait_for_clean || return 1
    timeout 60 rados -p test put obj1 /etc/hosts || return 1

    local pid=$(cat $dir/osd.0.pid)
    local -a cmd
    mapfile -d '' -t cmd < /proc/$pid/cmdline
    ceph osd stop 0 || return 1
    for ((i = 0; i < 60; i++)); do
        kill -0 $pid || break
        sleep 1
    done
    if [ $i = 60 ]; then
        echo "WRONG: osd.0 still runs"
        # teardown would wait for minutes: SIGTERM does not end it either
        kill -KILL $pid
        return 1
    fi
    local status=0
    wait $pid || status=$?
    if [ $status != 0 ]; then
        echo "WRONG: osd.0 ends with status $status"
        return 1
    fi
    if grep 'Stopping all shards\|error while stopping osd' $dir/osd.0.log; then
        echo "WRONG: osd.0 did not stop cleanly"
        return 1
    fi

    timeout 120 rados -p test put obj2 /etc/hosts || return 1
    "${cmd[@]}" &
    wait_for_osd up 0 || return 1
    wait_for_clean || return 1
    # osd.0 has both objects again
    ceph osd stop 1 || return 1
    wait_for_osd down 1 || return 1
    for i in obj1 obj2; do
        timeout 120 rados -p test get $i $dir/$i || return 1
        cmp $dir/$i /etc/hosts || return 1
    done
}

main osd-stop "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && ../qa/run-standalone.sh crimson/osd-stop.sh"
# End:
