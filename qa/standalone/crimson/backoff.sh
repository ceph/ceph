#!/usr/bin/env bash
#
# Standalone tests for client backoffs (MOSDBackoff) on Crimson OSDs.
#
# Three OSDs, a pool of size 3 and min_size 2. With noup set, osd.1 and
# osd.2 are marked down (their daemons keep running): every PG is then
# peered but not active on osd.0, which backs off the clients' ops rather
# than holding them. Unsetting noup lets the PGs activate, lifting the
# backoffs.
#
# The backoffs are observed through osd.0's per-shard metrics:
#   osd_shard_backoffs_sent, osd_shard_backoffs_lifted,
#   osd_shard_backoffs_forgotten, osd_shard_backoff_ops_dropped
#
# Run with:
#   cd build && ../qa/run-standalone.sh crimson/backoff.sh
# or a single case:
#   cd build && ../qa/run-standalone.sh "crimson/backoff.sh TEST_pg_backoff_lifted_on_activation"

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

POOL=foo
# the background client of the running test, if any
WRITER=

# a client left over from a failed test would join the next test's cluster
function _kill_writer() {
    if [ -n "$WRITER" ]; then
        kill -9 $WRITER 2>/dev/null
        wait $WRITER 2>/dev/null
        WRITER=
    fi
}

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7157" # git grep '\<7157\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    CEPH_ARGS+="--crimson_cpu_num=2 "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        echo "-------------- Prepare Test $func -------------------"
        setup $dir || return 1
        echo "-------------- Run Test $func -----------------------"
        $func $dir || { _kill_writer; teardown $dir; return 1; }
        _kill_writer
        echo "-------------- Teardown Test $func ------------------"
        teardown $dir || return 1
        echo "-------------- Complete Test $func ------------------"
    done
}

function _cluster_up() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    for id in 0 1 2 ; do
        run_crimson_osd $dir $id --osd-objectstore=cyanstore || return 1
    done
    create_pool $POOL 8 8 || return 1
    ceph osd pool set $POOL size 3 --yes-i-really-mean-it || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1
}

# the sum, over osd.$1's shards, of the metric $2
function _metric() {
    local osd=$1
    local name=$2
    ceph tell osd.$osd dump_metrics $name 2>/dev/null | python3 -c '
import json, sys
name = sys.argv[1]
total = 0
def walk(x):
    global total
    if isinstance(x, dict):
        for k, v in x.items():
            if k == name and isinstance(v, dict) and "value" in v:
                total += v["value"]
            elif k == name and isinstance(v, (int, float)):
                total += v
            else:
                walk(v)
    elif isinstance(x, list):
        for i in x:
            walk(i)
walk(json.load(sys.stdin))
print(int(total))' $name
}

# wait (up to $4 seconds) for osd.$1's metric $2 to reach $3
function _wait_metric() {
    local osd=$1
    local name=$2
    local min=$3
    local timeout=${4:-60}
    local value
    for ((i = 0; i < timeout; i++)); do
        value=$(_metric $osd $name)
        if [ -n "$value" ] && [ "$value" -ge "$min" ]; then
            return 0
        fi
        sleep 1
    done
    echo "osd.$osd $name is ${value:-unknown}, expected at least $min"
    return 1
}

# every PG peered but not active, on osd.0
function _deactivate_pgs() {
    ceph osd set noup || return 1
    ceph osd down 1 2 || return 1
}

function _reactivate_pgs() {
    ceph osd unset noup || return 1
}

# A write to a PG that is peered but not active is backed off (and dropped)
# rather than held by the OSD; once the PG activates, the backoff is lifted,
# the client sends the write again, and it completes.
function TEST_pg_backoff_lifted_on_activation() {
    local dir=$1

    _cluster_up $dir || return 1
    rados -p $POOL put before /etc/hosts || return 1
    test "$(_metric 0 osd_shard_backoffs_sent)" = 0 || return 1

    _deactivate_pgs || return 1
    timeout 300 rados -p $POOL put during /etc/hosts &
    WRITER=$!

    _wait_metric 0 osd_shard_backoffs_sent 1 || return 1
    _wait_metric 0 osd_shard_backoff_ops_dropped 1 || return 1
    test "$(_metric 0 osd_shard_backoffs_lifted)" = 0 || return 1
    # the write is held by the client
    kill -0 $WRITER || return 1

    _reactivate_pgs || return 1
    wait $WRITER || return 1
    WRITER=
    _wait_metric 0 osd_shard_backoffs_lifted 1 || return 1
    test "$(_metric 0 osd_shard_backoffs_forgotten)" = 0 || return 1

    rados -p $POOL get during $dir/during || return 1
    cmp $dir/during /etc/hosts || return 1
    wait_for_clean || return 1
}

# A client that goes away while backed off: its connection's reset makes
# the PG forget the backoff (no UNBLOCK); the PG's activation lifts none.
function TEST_backoff_forgotten_on_client_reset() {
    local dir=$1

    _cluster_up $dir || return 1
    _deactivate_pgs || return 1
    rados -p $POOL put during /etc/hosts &
    WRITER=$!

    _wait_metric 0 osd_shard_backoffs_sent 1 || return 1
    _kill_writer
    _wait_metric 0 osd_shard_backoffs_forgotten 1 || return 1

    _reactivate_pgs || return 1
    wait_for_clean || return 1
    test "$(_metric 0 osd_shard_backoffs_lifted)" = 0 || return 1
}

main backoff "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh crimson/backoff.sh"
# End:
