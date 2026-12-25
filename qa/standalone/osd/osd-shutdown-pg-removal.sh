#!/usr/bin/env bash
#
# Stop an OSD with osd_fast_shutdown=false while it removes PGs. The last
# removal transaction of a PG may commit after the PG has left its slot:
# the OSD must wait for that, or BlueStore::umount() finds collections that
# are still referenced and aborts.

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7193" # git grep '\<7193\>' : there must be only one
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

# the PGs are removed within a few dozen ms, in which the stop has to fall:
# try several delays between the removal of the pool and the stop
function TEST_stop_while_removing_pgs() {
    local dir=$1
    local num_osds=3
    local osd round
    local osd_args="--osd_fast_shutdown=false --osd_delete_sleep=0 \
        --osd_mclock_skip_benchmark=true --debug_osd=1 --debug_bluestore=1"

    run_mon $dir a --osd_pool_default_size=1 --mon_allow_pool_size_one=true \
        --mon_allow_pool_delete=true --mon_max_pg_per_osd=1000 || return 1
    run_mgr $dir x || return 1
    for ((osd=0; osd < $num_osds; osd++)); do
        run_osd $dir $osd $osd_args || return 1
    done

    for ((round=0; round < 8; round++)); do
        create_pool test$round 128 128 --autoscale-mode=off || return 1
        wait_for_clean || return 1
        timeout 60 rados -p test$round bench 1 write -b 4096 --no-cleanup \
            > /dev/null || return 1
        ceph osd pool delete test$round test$round \
            --yes-i-really-really-mean-it || return 1
        sleep 0.$((round % 4))
        kill_daemons $dir TERM osd || return 1
        for ((osd=0; osd < $num_osds; osd++)); do
            if grep -E 'FAILED ceph_assert|Caught signal' $dir/osd.$osd.log; then
                echo "osd.$osd crashed in round $round" >&2
                return 1
            fi
            # the log is appended to: one line for each clean stop
            test $(grep -c "Slow Shutdown duration" $dir/osd.$osd.log) = \
                $((round + 1)) || return 1
            activate_osd $dir $osd $osd_args || return 1
        done
        for ((osd=0; osd < $num_osds; osd++)); do
            wait_for_osd up $osd || return 1
        done
    done
}

main osd-shutdown-pg-removal "$@"
