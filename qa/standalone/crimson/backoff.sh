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

# $2 (optional): the object store. Any further arguments are passed to the OSDs
function _cluster_up() {
    local dir=$1
    local store=${2:-cyanstore}
    shift $(( $# < 2 ? $# : 2 ))

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    for id in 0 1 2 ; do
        run_crimson_osd $dir $id --osd-objectstore=$store "$@" || return 1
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

# the sum of the metric $1 over the three OSDs
function _metric_all() {
    local total=0
    local id
    for id in 0 1 2 ; do
        total=$((total + $(_metric $id $1)))
    done
    echo $total
}

# For each of the $3 objects of pool $1: a write of the contents of $2, and -
# not waiting for it to complete - reads that are ordered with the writes.
# The reads must complete after the write, and must see the data written.
function _write_and_ordered_reads() {
    timeout 180 python3 - "$@" <<'EOF'
import sys
import threading
import rados

READS = 8
pool, path, count = sys.argv[1], sys.argv[2], int(sys.argv[3])
with open(path, 'rb') as f:
    data = f.read()

lock = threading.Lock()
completed = {}

def on_complete(oid, what):
    def cb(completion):
        with lock:
            completed.setdefault(oid, []).append(what)
    return cb

failed = 0
with rados.Rados(conffile='') as cluster, cluster.open_ioctx(pool) as ioctx:
    ops = []
    for i in range(count):
        oid = 'obj%d' % i
        with rados.ReadOpCtx() as read_op:
            # fails if the object has other data
            read_op.cmpext(data)
            comps = [ioctx.aio_write_full(oid, data, on_complete(oid, 'write'))]
            for _ in range(READS):
                comps.append(ioctx.operate_aio_read_op(
                    read_op, oid, on_complete(oid, 'read'),
                    flag=rados.LIBRADOS_OPERATION_ORDER_READS_WRITES))
        ops.append((oid, comps))
    for oid, comps in ops:
        for c in comps:
            c.wait_for_complete_and_cb()
        rets = [c.get_return_value() for c in comps]
        if any(rets) or completed[oid] != ['write'] + ['read'] * READS:
            print('%s: the write and the reads returned %s, completion order: %s' %
                  (oid, rets, completed[oid]))
            failed += 1
print('%d of %d objects failed' % (failed, count))
sys.exit(1 if failed else 0)
EOF
}

# With osd_backoff_on_degraded, a write to a degraded object is backed off,
# and is sent again once the object is recovered. A read that is ordered with
# the writes (RWORDERED) must not be executed before a preceding write that
# was backed off, even if the object is readable on the Primary.
#
# The order is only at risk if a read is already past the OSD's check for
# existing backoffs when the write is backed off. That is a matter of timing,
# hence the number of objects.
function TEST_ordered_read_of_degraded_object() {
    local dir=$1
    local objects=64
    # osd_max_backfills=0: no background recovery, i.e. an object remains
    # degraded until it is written to
    local osd_args="--osd_backoff_on_degraded=true --osd_max_backfills=0"

    # seastore: activate_osd() restarts an OSD as a crimson one only then
    _cluster_up $dir seastore $osd_args || return 1

    dd if=/dev/urandom of=$dir/old bs=4K count=1 || return 1
    dd if=/dev/urandom of=$dir/new bs=4K count=1 || return 1

    # osd.2 misses the creation of the objects
    kill_daemons $dir TERM osd.2 || return 1
    ceph osd down 2 || return 1
    wait_for_osd down 2 || return 1
    for ((i = 0; i < objects; i++)); do
        rados -p $POOL put obj$i $dir/old || return 1
    done
    activate_osd $dir 2 $osd_args || return 1
    wait_for_osd up 2 || return 1
    # all 8 PGs are degraded, and wait for a recovery reservation
    local waiting=0
    for ((i = 0; i < 90; i++)); do
        waiting=$(ceph pg dump pgs 2>/dev/null | grep -c "active+recovery_wait")
        test "$waiting" = 8 && break
        sleep 1
    done
    test "$waiting" = 8 || { ceph pg dump pgs; return 1; }

    test "$(_metric_all osd_shard_backoffs_sent)" = 0 || return 1
    _write_and_ordered_reads $POOL $dir/new $objects || return 1
    local sent=$(_metric_all osd_shard_backoffs_sent)
    echo "backoffs sent: $sent"
    test "$sent" -ge "$objects" || return 1
    test "$(_metric_all osd_shard_backoffs_lifted)" = "$sent" || return 1

    for id in 0 1 2 ; do
        ceph tell osd.$id config set osd_max_backfills 1 || return 1
    done
    wait_for_clean || return 1
}

main backoff "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh crimson/backoff.sh"
# End:
