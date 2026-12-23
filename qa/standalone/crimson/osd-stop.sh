#!/usr/bin/env bash
# "ceph osd stop" must end the process of a crimson OSD, as SIGTERM does, and
# the OSD must come back when it is started again.
# TEST_stop_under_load_* do that with SIGTERM, many times, and with clients.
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

# Read and write objects of the EC pool until the test is over. "reads" is there
# already, and the client compares what it gets with what was written.
function reads_and_writes() {
    local dir=$1
    while [ -d $dir ] && [ ! -e $dir/done ]; do
        if ! timeout 600 rados -p ecpool bench 10 rand -t 16 \
                --run-name reads > $dir/reads.out 2>&1; then
            [ -d $dir ] && mv $dir/reads.out $dir/reads.failed
            break
        fi
    done &
    while [ -d $dir ] && [ ! -e $dir/done ]; do
        if ! timeout 600 rados -p ecpool bench 10 write -t 8 -b 1048576 \
                --max-objects 64 --no-cleanup --run-name writes \
                > $dir/writes.out 2>&1; then
            [ -d $dir ] && mv $dir/writes.out $dir/writes.failed
            break
        fi
    done
    wait
}

# stop_and_start <dir> <id>: with SIGTERM
function stop_and_start() {
    local dir=$1
    local id=$2
    local log=$dir/osd.$id.log
    local pid=$(cat $dir/osd.$id.pid)
    local first=$(($(wc -l < $log) + 1))
    local -a cmd
    mapfile -d '' -t cmd < /proc/$pid/cmdline
    kill -TERM $pid || return 1
    local i
    for ((i = 0; i < 1200; i++)); do
        kill -0 $pid 2>/dev/null || break
        sleep 0.1
    done
    if [ $i = 1200 ]; then
        echo "WRONG: osd.$id still runs"
        kill -KILL $pid
        return 1
    fi
    local status=0
    wait $pid || status=$?
    if [ $status != 0 ]; then
        tail -n 50 $log
        echo "WRONG: osd.$id ends with status $status"
        return 1
    fi
    if tail -n +$first $log | grep 'Stopping all shards\|error while stopping osd'; then
        echo "WRONG: osd.$id did not stop cleanly"
        return 1
    fi
    "${cmd[@]}" &
    wait_for_osd up $id || return 1
}

# The OSDs are stopped one after the other while they serve clients, recover,
# and create PGs. Whatever still uses the store or a PG has to end before these
# go. If something does not, that is only seen by chance, or in a build with a
# sanitizer: the OSD then ends with an error. STOP_ROUNDS sets how often.
function stop_under_load_test() {
    local dir=$1
    local store=$2
    local rounds=${STOP_ROUNDS:-21}

    # what is left at the exit is not what this test is about
    export ASAN_OPTIONS=${ASAN_OPTIONS:-detect_leaks=0}
    local -a store_args=(--osd-objectstore=$store)
    if [ $store = seastore ]; then
        store_args+=(--seastore-device-size=16G)
    fi
    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_pg_autoscale_mode=off || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_crimson_osd $dir $id "${store_args[@]}" \
            --crimson-reactor-backend=epoll || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
        crush-failure-domain=osd || return 1
    create_pool ecpool 8 8 erasure ecprofile || return 1
    ceph osd pool set ecpool allow_ec_overwrites true || return 1
    ceph osd pool set ecpool min_size 2 || return 1
    ceph osd set noout || return 1
    wait_for_clean || return 1
    timeout 300 rados -p ecpool bench 60 write -t 8 -b 1048576 \
        --max-objects 64 --no-cleanup --run-name reads > /dev/null || return 1

    reads_and_writes $dir &
    local clients=$!
    local round
    local result=0
    for ((round = 1; round <= rounds; round++)); do
        id=$((round % 3))
        echo "round $round: stopping osd.$id"
        # Its PGs are created while the OSD stops, with some luck.
        ceph osd pool create new$round 8 8 replicated &
        local creator=$!
        sleep $((RANDOM % 2)).$((RANDOM % 10))
        if ! stop_and_start $dir $id; then
            result=1
            break
        fi
        if ! wait $creator; then
            echo "SETUP FAILED: cannot create a pool"
            result=1
            break
        fi
        # not until all is clean, so that some rounds stop a recovery
        sleep $((RANDOM % 5))
    done
    touch $dir/done
    [ $result = 0 ] || return 1

    wait $clients
    local kind
    for kind in reads writes; do
        if [ -e $dir/$kind.failed ]; then
            tail -n 20 $dir/$kind.failed
            echo "WRONG: the $kind of the clients failed"
            result=1
        fi
    done
    wait_for_clean || return 1
    return $result
}

function TEST_stop_under_load_bluestore() {
    stop_under_load_test $1 bluestore
}

function TEST_stop_under_load_seastore() {
    stop_under_load_test $1 seastore
}

main osd-stop "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && ../qa/run-standalone.sh crimson/osd-stop.sh"
# End:
