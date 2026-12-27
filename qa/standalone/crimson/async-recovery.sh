#!/usr/bin/env bash
#
# Standalone tests for client writes during async recovery on Crimson OSDs.
#
# Run with:
#   cd build && ../qa/run-standalone.sh crimson/async-recovery.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

POOL=foo
# the background client of the running test, if any
CLIENT=

# a client left over from a failed test would join the next test's cluster
function _kill_client() {
    if [ -n "$CLIENT" ]; then
        kill -9 $CLIENT 2>/dev/null
        wait $CLIENT 2>/dev/null
        CLIENT=
    fi
}

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7200" # git grep '\<7200\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    CEPH_ARGS+="--crimson_cpu_num=4 "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || { _kill_client; teardown $dir; return 1; }
        _kill_client
        teardown $dir || return 1
    done
}

# $1: "write" - create $2 objects; "delete" - delete them, all at the same
# time, reading each one right behind its deletion
function _client() {
    python3 - $POOL $1 $2 <<'EOF'
import rados, sys
pool, what, num = sys.argv[1], sys.argv[2], int(sys.argv[3])
with rados.Rados(conffile='') as cluster:
    with cluster.open_ioctx(pool) as ioctx:
        ops = []
        for i in range(num):
            name = f'obj{i}'
            if what == 'write':
                ops.append(ioctx.aio_write_full(name, b'x' * 4096))
            else:
                ops.append(ioctx.aio_remove(name))
                ops.append(ioctx.aio_read(name, 10, 0, lambda c, data: None))
        for op in ops:
            op.wait_for_complete()
EOF
}

# the number of PGs in a state that includes $1
function _pgs_in_state() {
    ceph pg dump pgs --format=json 2>/dev/null | \
        jq "[.pg_stats[] | select(.state | contains(\"$1\"))] | length"
}

# Delete objects while they are missing on an async recovery target, and
# access each right after its deletion. The target gets a log-only replicated
# write for the deletion. The second access finds a deleted object that is
# still missing on a peer, and has it recovered at once: a recovery delete, of
# the same version, is sent right behind the replicated write. The target must
# not handle it before that write.
function TEST_delete_during_async_recovery() {
    local dir=$1
    local pgs=8
    local objects=1000
    local osd_args="--osd-objectstore=seastore"
    osd_args+=" --osd_async_recovery_min_cost=1"

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for id in 0 1 2 ; do
        run_crimson_osd $dir $id $osd_args || return 1
    done
    create_pool $POOL $pgs $pgs || return 1
    ceph osd pool set $POOL size 3 --yes-i-really-mean-it || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1

    # any OSD but obj0's Primary
    local target=$(get_not_primary $POOL obj0)
    kill_daemons $dir TERM osd.$target || return 1
    ceph osd down $target || return 1
    _client write $objects || return 1

    # hold the background recovery, for the objects to remain missing
    ceph config set osd osd_max_backfills 0 || return 1
    activate_osd $dir $target $osd_args || return 1
    local i
    for ((i = 0; i < 60; i++)); do
        [ "$(_pgs_in_state recovery_wait)" = $pgs ] && break
        sleep 1
    done
    [ "$(_pgs_in_state recovery_wait)" = $pgs ] || return 1

    # Pause the target, for the messages to pile up: both the write and the
    # recovery delete of an object are then there when it resumes. (Several
    # cores and PGs - as a PG is not always on the core receiving its messages)
    local target_pid=$(cat $dir/osd.$target.pid)
    kill -STOP $target_pid || return 1
    _client delete $objects &
    CLIENT=$!
    sleep 4
    kill -CONT $target_pid || return 1
    for ((i = 0; i < 60; i++)); do
        # fail now, if it crashed: the client may wait for it
        kill -0 $target_pid || return 1
        kill -0 $CLIENT 2>/dev/null || break
        sleep 1
    done
    wait $CLIENT || return 1
    CLIENT=

    ceph config set osd osd_max_backfills 1 || return 1
    wait_for_clean || return 1
    # no OSD was restarted, or died
    for id in 0 1 2 ; do
        kill -0 $(cat $dir/osd.$id.pid) || return 1
    done
    # and no replica kept an object that was deleted
    [ "$(rados -p $POOL ls | wc -l)" = 0 ] || return 1
    local pgid
    for pgid in $(ceph pg dump pgs --format=json 2>/dev/null | jq -r '.pg_stats[].pgid'); do
        pg_deep_scrub $pgid || return 1
    done
    [ "$(_pgs_in_state inconsistent)" = 0 ] || return 1
}

main async-recovery "$@"
