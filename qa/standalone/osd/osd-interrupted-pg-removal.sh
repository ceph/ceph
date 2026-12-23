#!/usr/bin/env bash
# ceph-objectstore-tool is killed while it removes a PG. First the tool, then
# the OSD must remove the rest, and the OSD gets the PG from the others.

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7366" # git grep '\<7366\>' : there must be only one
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

function TEST_interrupted_removal() {
    local dir=$1

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_osd $dir $id || return 1
    done
    create_pool test 1 1 || return 1
    wait_for_clean || return 1
    timeout 600 rados -p test bench 600 write -b 4096 -t 64 \
        --max-objects 4000 --run-name many --no-cleanup > $dir/bench.out ||
        return 1

    local osd=$(get_primary test obj)
    local pgid=$(get_pg test obj)
    ceph osd set noout || return 1
    kill_daemons $dir TERM osd.$osd || return 1
    wait_for_osd down $osd || return 1
    interrupt_pg_removal $dir $osd $pgid || return 1
    # Not a success: when the rest is gone, there is no PG to remove.
    ceph-objectstore-tool --data-path $dir/$osd --pgid $pgid --op remove --force
    if ceph-objectstore-tool --data-path $dir/$osd --op list-pgs |
            grep -Fx $pgid; then
        echo "the tool did not remove the rest of $pgid"
        return 1
    fi
    activate_osd $dir $osd || return 1
    wait_for_clean || return 1

    kill_daemons $dir TERM osd.$osd || return 1
    wait_for_osd down $osd || return 1
    interrupt_pg_removal $dir $osd $pgid || return 1
    activate_osd $dir $osd || return 1
    grep "removing, legacy or flagged for removal pg" $dir/osd.$osd.log ||
        return 1
    wait_for_clean || return 1

    # with the others down, everything comes from this OSD
    ceph osd pool set test min_size 1 || return 1
    for id in 0 1 2; do
        [ $id = $osd ] && continue
        kill_daemons $dir TERM osd.$id || return 1
        wait_for_osd down $id || return 1
    done
    timeout 600 rados -p test bench 600 seq -t 64 --run-name many \
        > $dir/bench.out || return 1
}

main osd-interrupted-pg-removal "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && ../qa/run-standalone.sh osd/osd-interrupted-pg-removal.sh"
# End:
