#!/usr/bin/env bash
# A client sends a request again when it loses its connection. If the request
# is a write that the primary has in its log already, the answer must still
# wait until every shard has the write: until then peering can undo it, and
# the client would have been told that it is safe.
#
# The write is held up by stopping one shard with SIGSTOP. The client loses
# its connection because it is told to drop connections that were idle for two
# seconds, and nothing comes in while it waits for the write.
#
# TEST_error_between_writes is about the order of the log: an operation that
# fails comes between two writes, and the first of them has to read before it
# can be sent.
#
# TEST_late_messages and TEST_late_writes are about the messages between the
# OSDs: what arrives after the PG has got into a new interval must be ignored.
# TEST_errors_behind_writes is about the order of these messages.
#
# TEST_failed_copy_runs_again is about a request that fails the first time, and
# succeeds when the primary runs it again after a new interval.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-resent-write.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7241" # git grep '\<7241\>' : there must be only one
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

POOL=ecpool
OSDS="0 1 2"

# Three crimson OSDs on object store $2, and a k=2 m=1 pool with one PG, so
# that all objects have the same primary
function setup_cluster() {
    local dir=$1
    local store=$2

    local -a store_args=(--osd-objectstore=$store)
    if [ $store = seastore ]; then
        store_args+=(--seastore-device-size=8G)
    fi
    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        # A stopped shard does not renew the read lease. It must not run out
        # during a test: all requests would wait then.
        run_crimson_osd $dir $id "${store_args[@]}" \
            --crimson-reactor-backend=epoll --debug-osd=20 \
            --osd_pool_default_read_lease_ratio=10 || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure ecprofile || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1

    # A stopped OSD misses its heartbeats. No OSD may go down unless the test
    # says so. This stays set until the end.
    ceph osd set noout || return 1
    ceph osd set nodown || return 1
    save_command_lines $dir
}

# the OSD's command line, as run_crimson_osd built it
declare -A OSD_CMDLINE

function save_command_lines() {
    local dir=$1
    local id
    for id in $OSDS; do
        local -a cmd
        mapfile -d '' cmd < /proc/$(cat $dir/osd.$id.pid)/cmdline
        OSD_CMDLINE[$id]=$(printf '%q ' "${cmd[@]}")
    done
}

function up_from() {
    ceph osd dump -f json | jq ".osds[] | select(.osd == $1) | .up_from"
}

# Has the OSD booted since it was up from epoch $2? An empty epoch does not
# tell: the command has failed.
function has_booted() {
    local now=$(up_from $1)
    [ -n "$now" ] && [ -n "$2" ] && [ "$now" != "$2" ]
}

# Wait for each to boot: with nodown set, the map can call it up all along.
function start_osds() {
    local -A before
    local id
    for id in "$@"; do
        before[$id]=$(up_from $id)
        eval "${OSD_CMDLINE[$id]}" '&'
    done
    for id in "$@"; do
        local i
        for ((i = 0; i < 90; i++)); do
            has_booted $id ${before[$id]} && break
            sleep 1
        done
        if [ $i = 90 ]; then
            echo "osd.$id did not boot"
            return 1
        fi
    done
}

function no_osd_crashed() {
    local dir=$1
    if grep -l 'Stopping all shards\|ceph_assert\|Assertion .* failed' $dir/osd.*.log; then
        echo "WRONG an OSD crashed"
        return 1
    fi
}

# start_client <dir> <object> <argument of rados>...
#
# $dir/<object>.rc gets the exit code when the client is done. Use an object
# for one client only.
function start_client() {
    local dir=$1
    local name=$2
    shift 2
    (
        timeout 240 rados --ms-connection-idle-timeout=2 -p $POOL "$@" \
            2> $dir/$name.err
        echo $? > $dir/$name.rc.new
        mv $dir/$name.rc.new $dir/$name.rc
    ) &
}

function client_done() {
    [ -e $1/$2.rc ]
}

# wait_for_client <dir> <object> <exit code it must have>
function wait_for_client() {
    local dir=$1
    local name=$2
    local expected=$3
    local i
    for ((i = 0; i < 600; i++)); do
        client_done $dir $name && break
        sleep 0.2
    done
    if [ $i = 600 ]; then
        echo "WRONG $name: the client got no reply in 120 seconds"
        return 1
    fi
    cat $dir/$name.err
    local rc=$(cat $dir/$name.rc)
    if [ $rc != $expected ]; then
        echo "WRONG $name: the client ended with $rc, not $expected"
        return 1
    fi
}

# how many sub-writes osd.$2 has committed
function commits() {
    grep -c 'transaction commited!' $1/osd.$2.log
}

# how often osd.$2 got the request for object $3
function received() {
    grep 'waited for active, entering get_obc stage' $1/osd.$2.log | \
        grep -c ":::$3:head"
}

# how often osd.$2 looked for the request for object $3 in its log
function looked_up() {
    grep 'checking already_complete' $1/osd.$2.log | grep -c ":::$3:head"
}

# wait_for_resends <dir> <primary> <object>
#
# Wait until the primary has looked up a resent request in its log, and then
# until the client is done, which it must not be, or has sent its request two
# more times.
function wait_for_resends() {
    local dir=$1
    local primary=$2
    local name=$3
    local i
    for ((i = 0; i < 450; i++)); do
        if [ $(looked_up $dir $primary $name) -ge 2 ]; then
            client_done $dir $name && break
            [ $(received $dir $primary $name) -ge 4 ] && break
        fi
        sleep 0.2
    done
    echo "$name: received $(received $dir $primary $name) times," \
        "looked up $(looked_up $dir $primary $name) times"
    if [ $i = 450 ]; then
        echo "SETUP FAILED: the client did not send its request again in 90 seconds"
        return 1
    fi
}

# not_done_yet <dir> <object>: no reply while one shard is stopped
function not_done_yet() {
    local dir=$1
    local name=$2
    if client_done $dir $name; then
        cat $dir/$name.err
        echo "WRONG $name: the client got a reply, but one shard does not have the write"
        return 1
    fi
}

# check_data <dir> <object> <file>
function check_data() {
    local dir=$1
    local name=$2
    local expected=$3
    if ! timeout 60 rados -p $POOL get $name $dir/$name.out; then
        echo "WRONG $name: cannot read it"
        return 1
    elif ! cmp $expected $dir/$name.out; then
        echo "WRONG $name: wrong data"
        return 1
    fi
}

function check_data_on_every_shard() {
    on_every_shard $1 check_data "$@"
}

# on_every_shard <dir> <command>...
#
# Run the command with all OSDs up, and with each OSD down in turn, so that
# every shard's data is used
function on_every_shard() {
    local dir=$1
    shift
    local result=0
    "$@" || result=1
    local id
    for id in $OSDS; do
        echo "without osd.$id"
        kill_daemons $dir KILL osd.$id || return 1
        ceph osd down --definitely-dead $id || return 1
        wait_for_osd down $id || return 1
        wait_for_peered || return 1
        "$@" || result=1
        start_osds $id || return 1
        wait_for_clean || return 1
    done
    return $result
}

function make_file() {
    dd if=/dev/urandom of=$1 bs=1024 count=64 2>/dev/null
}

# The stopped shard goes on: only then may the client get its reply.
function resent_write_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about resent writes"
        return 1
    fi
    make_file $dir/old
    make_file $dir/new
    timeout 120 rados -p $POOL put obj $dir/old || return 1
    local -a acting=($(get_osds $POOL obj))
    local primary=${acting[0]}
    local frozen=${acting[1]}

    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    # not obj: every request for this object must be one of the client below
    local name=resent
    start_client $dir $name put $name $dir/new
    wait_for_resends $dir $primary $name || return 1
    local result=0
    not_done_yet $dir $name || result=1
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    wait_for_client $dir $name 0 || result=1
    # an early reply is wrong enough: do not spend minutes on the data
    [ $result = 0 ] || return 1

    wait_for_clean || return 1
    check_data_on_every_shard $dir $name $dir/new || result=1
    check_data $dir obj $dir/old || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_resent_write_bluestore() {
    resent_write_test $1 bluestore
}

function TEST_resent_write_seastore() {
    resent_write_test $1 seastore
}

# The stopped shard dies and never gets the write. Then peering undoes it on
# the others, so a client that already had its reply has lost data. A client
# without a reply sends the write once more, and has it done again.
function lost_write_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about resent writes"
        return 1
    fi
    make_file $dir/new
    local name=lost
    local -a acting=($(get_osds $POOL $name))
    local primary=${acting[0]}
    local data=${acting[1]}
    # the parity: the PG takes the log of the shard that has the least
    local frozen=${acting[2]}
    # not $name: every request for that must be one of the client below
    timeout 120 rados -p $POOL put other $dir/new || return 1
    wait_for_clean || return 1

    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    local before=$(commits $dir $data)
    start_client $dir $name put $name $dir/new
    wait_for_resends $dir $primary $name || return 1
    if [ $(commits $dir $data) -le $before ]; then
        echo "SETUP FAILED: the second data shard did not commit the write"
        return 1
    fi
    if client_done $dir $name; then
        echo "the client was told that the write is safe"
    fi

    # The stopped OSD first: it must not get to read the write.
    local id
    for id in $frozen $primary $data; do
        kill -KILL $(cat $dir/osd.$id.pid)
    done
    start_osds $OSDS || return 1
    local result=0
    wait_for_client $dir $name 0 || result=1
    wait_for_clean || return 1
    if ! check_data $dir $name $dir/new; then
        echo "WRONG $name: the write was acknowledged, and it is lost"
        result=1
    fi
    no_osd_crashed $dir || result=1
    [ $result = 0 ] || return 1
    check_data_on_every_shard $dir $name $dir/new || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_lost_write_bluestore() {
    lost_write_test $1 bluestore
}

function TEST_lost_write_seastore() {
    lost_write_test $1 seastore
}

# A client that writes an object only if it has the right data. There is no
# object, which counts as zeros, so byte 5 is the first that differs. The
# result tells the client where it was. python-rados has no way to ask for the
# result of one op.
function compare_client() {
    cat > $1 <<'EOF_CLIENT'
import ctypes
import sys

pool, obj = (arg.encode() for arg in sys.argv[1:])
librados = ctypes.CDLL('librados.so.2')
librados.rados_create_write_op.restype = ctypes.c_void_p


def check(what, ret):
    if ret < 0:
        sys.exit(f'WRONG {what} failed with {ret}')


cluster = ctypes.c_void_p()
ioctx = ctypes.c_void_p()
check('create', librados.rados_create(ctypes.byref(cluster), None))
check('parse', librados.rados_conf_parse_env(cluster, None))
check('set', librados.rados_conf_set(
    cluster, b'ms_connection_idle_timeout', b'2'))
check('connect', librados.rados_connect(cluster))
check('ioctx', librados.rados_ioctx_create(cluster, pool,
                                           ctypes.byref(ioctx)))
op = ctypes.c_void_p(librados.rados_create_write_op())
data = bytes(5) + b'data'
compared = ctypes.c_int(-1)
librados.rados_write_op_cmpext(op, data, ctypes.c_size_t(len(data)),
                               ctypes.c_uint64(0), ctypes.byref(compared))
librados.rados_write_op_write_full(op, data, ctypes.c_size_t(len(data)))
result = librados.rados_write_op_operate(op, ioctx, obj, None, 0)
print(f'result {result}, the comparison returned {compared.value}')
MAX_ERRNO = 4095
if result != -MAX_ERRNO - 5 or compared.value != result:
    sys.exit(f'WRONG both should be {-MAX_ERRNO - 5}')
EOF_CLIENT
}

# The reply to the resent request must tell where the comparison failed.
function resent_compare_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about resent writes"
        return 1
    fi
    local name=compared
    compare_client $dir/compare.py
    local -a acting=($(get_osds $POOL $name))
    local primary=${acting[0]}
    local frozen=${acting[1]}

    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    (
        timeout 240 python3 $dir/compare.py $POOL $name > $dir/$name.err 2>&1
        echo $? > $dir/$name.rc.new
        mv $dir/$name.rc.new $dir/$name.rc
    ) &
    wait_for_resends $dir $primary $name || return 1
    local result=0
    not_done_yet $dir $name || result=1
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    wait_for_client $dir $name 0 || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_resent_compare_bluestore() {
    resent_compare_test $1 bluestore
}

function TEST_resent_compare_seastore() {
    resent_compare_test $1 seastore
}

# A client that sends three writes at once: the first half of an object, zeros
# for the second half, which change nothing as the object ends there, and the
# second half.
function no_change_client() {
    cat > $1 <<'EOF_CLIENT'
import sys
import rados

pool, obj = sys.argv[1:]
cluster = rados.Rados(conffile='')
cluster.conf_parse_env()
cluster.conf_set('ms_connection_idle_timeout', '2')
cluster.connect()
ioctx = cluster.open_ioctx(pool)
with rados.WriteOpCtx() as zero:
    zero.zero(4096, 4096)
    writes = [ioctx.aio_write_full(obj, b'a' * 4096),
              ioctx.operate_aio_write_op(zero, obj),
              ioctx.aio_write(obj, b'b' * 4096, 4096)]
    for write in writes:
        write.wait_for_complete()
    results = [write.get_return_value() for write in writes]
print(f'results {results}')
if results != [0, 0, 0]:
    sys.exit('WRONG a write failed')
EOF_CLIENT
}

function has_looked_up() {
    [ $(looked_up $1 $2 $3) -ge $4 ]
}

# resent_no_change <dir>
#
# All three writes wait for the OSD that is stopped, and so the client sends
# them all again. The zeros must not be written then: the second half of the
# object is there by now.
function resent_no_change() {
    local dir=$1
    local name=nochange
    local -a acting=($(get_osds $POOL $name))
    local primary=${acting[0]}
    # EC: it has the parity, so no write has to read from it
    local frozen=${acting[2]}
    local before=$(looked_up $dir $primary $name)

    rm -f $dir/$name.rc
    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    (
        timeout 240 python3 $dir/no_change.py $POOL $name > $dir/$name.err 2>&1
        echo $? > $dir/$name.rc.new
        mv $dir/$name.rc.new $dir/$name.rc
    ) &
    if ! wait_until 90 has_looked_up $dir $primary $name $((before + 6)); then
        echo "SETUP FAILED: the client did not send its requests again"
        return 1
    fi
    local result=0
    not_done_yet $dir $name || result=1
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    wait_for_client $dir $name 0 || result=1
    check_data $dir $name $dir/expected || result=1
    return $result
}

function resent_no_change_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store ||
       ! create_pool replpool 1 1 replicated ||
       ! ceph osd pool set replpool size 3 ||
       ! wait_for_clean; then
        echo "SETUP FAILED: this says nothing about resent writes"
        return 1
    fi
    no_change_client $dir/no_change.py
    head -c 4096 /dev/zero | tr '\0' a > $dir/expected
    head -c 4096 /dev/zero | tr '\0' b >> $dir/expected
    local result=0
    resent_no_change $dir || result=1
    # for the functions that this calls, too
    local POOL=replpool
    resent_no_change $dir || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_resent_no_change_bluestore() {
    resent_no_change_test $1 bluestore
}

function TEST_resent_no_change_seastore() {
    resent_no_change_test $1 seastore
}

# An operation that fails is logged without a write. The shards must have that
# log entry as well before the client gets the error.
function resent_error_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about resent writes"
        return 1
    fi
    make_file $dir/data
    local -a acting=($(get_osds $POOL missing))
    local primary=${acting[0]}
    local frozen=${acting[1]}

    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    start_client $dir missing rm missing
    wait_for_resends $dir $primary missing || return 1
    local result=0
    not_done_yet $dir missing || result=1
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    wait_for_client $dir missing 1 || result=1
    if ! grep -q '(2) No such file or directory' $dir/missing.err; then
        echo "WRONG missing: the error is not ENOENT"
        result=1
    fi

    # the PG takes writes to the object after that
    if ! timeout 60 rados -p $POOL put missing $dir/data; then
        echo "WRONG missing: cannot write it"
        return 1
    fi
    check_data $dir missing $dir/data || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_resent_error_bluestore() {
    resent_error_test $1 bluestore
}

function TEST_resent_error_seastore() {
    resent_error_test $1 seastore
}

# wait_until <seconds> <command>...
function wait_until() {
    local end=$((SECONDS + $1))
    shift
    until "$@"; do
        [ $SECONDS -ge $end ] && return 1
        sleep 0.2
    done
}

function has_committed() {
    [ $(commits $1 $2) -ge $3 ]
}

# how many operations that failed osd.$2 has logged
function logged_errors() {
    grep -c 'PG::submit_error_log: ' $1/osd.$2.log
}

function has_logged_errors() {
    [ $(logged_errors $1 $2) -ge $3 ]
}

# how many log entries without a write osd.$2 has sent to the other shards
function log_updates_sent() {
    grep -c 'PG::send_log_missing: inserting rep_tid' $1/osd.$2.log
}

# has osd.$2 asked another shard for data of object $3?
function has_sent_read() {
    grep 'do_read_op: will send msg' $1/osd.$2.log | grep -q ":::$3:head"
}

# has the EC backend of osd.$2 got a write to object $3?
function has_submitted() {
    grep -q "ECBackend::submit_transaction: tid=.*:::$3:head starting" \
        $1/osd.$2.log
}

function interval() {
    timeout 60 ceph --format json pg $1 query |
        jq '.info.history.same_interval_since'
}

function is_after_interval() {
    local now=$(interval $1)
    [ -n "$now" ] && [ -n "$2" ] && [ "$now" -gt "$2" ]
}

function check_error_between_writes() {
    local dir=$1
    local result=0
    check_data $dir reads_first $dir/reads_first.new || result=1
    check_data $dir behind $dir/behind.data || result=1
    return $result
}

# 1. Write a part of a stripe. The primary needs the data of shard 1 for the
#    new parity, and that shard stands still.
# 2. Remove an object that does not exist. This is only logged, but every shard
#    must log it after the write of step 1.
# 3. Write another object. This does not wait until the error is logged, but
#    it must not be sent before it either.
#
# When shard 1 goes on, all of them are sent, one right after the other.
function error_between_writes_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about the order of the log"
        return 1
    fi
    make_file $dir/old
    make_file $dir/behind.data
    dd if=/dev/urandom of=$dir/piece bs=4096 count=1 2>/dev/null
    cp $dir/old $dir/reads_first.new
    dd if=$dir/piece of=$dir/reads_first.new bs=4096 seek=2 conv=notrunc \
        2>/dev/null || return 1
    timeout 120 rados -p $POOL put reads_first $dir/old || return 1

    # The primary has the data in its cache. A new interval empties that.
    local pg=$(get_pg $POOL reads_first)
    local before=$(interval $pg)
    ceph pg repeer $pg || return 1
    if ! wait_until 60 is_after_interval $pg "$before"; then
        echo "SETUP FAILED: no new interval"
        return 1
    fi
    wait_for_clean || return 1

    local -a acting=($(get_osds $POOL reads_first))
    local primary=${acting[0]}
    local frozen=${acting[1]}
    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    local errors=$(logged_errors $dir $primary)
    local updates=$(log_updates_sent $dir $primary)

    # 4 KiB of shard 0
    start_client $dir reads_first put reads_first $dir/piece --offset 8192
    if ! wait_until 60 has_sent_read $dir $primary reads_first; then
        echo "SETUP FAILED: the first write does not read from another shard"
        return 1
    fi
    start_client $dir missing rm missing
    if ! wait_until 60 has_logged_errors $dir $primary $((errors + 1)); then
        echo "SETUP FAILED: the PG did not get to the error"
        return 1
    fi
    start_client $dir behind put behind $dir/behind.data
    if ! wait_until 60 has_submitted $dir $primary behind; then
        echo "WRONG behind: the write waits until the error before it is logged"
        return 1
    fi

    local result=0
    if [ $(log_updates_sent $dir $primary) != $updates ]; then
        echo "WRONG missing: the error is logged before the earlier write"
        result=1
    fi
    local name
    for name in reads_first missing behind; do
        not_done_yet $dir $name || result=1
    done
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    wait_for_client $dir reads_first 0 || result=1
    wait_for_client $dir missing 1 || result=1
    if ! grep -q '(2) No such file or directory' $dir/missing.err; then
        echo "WRONG missing: the error is not ENOENT"
        result=1
    fi
    wait_for_client $dir behind 0 || result=1
    if [ $(log_updates_sent $dir $primary) = $updates ]; then
        # then the check above cannot have seen it either
        echo "SETUP FAILED: the OSD log does not tell when the error is sent"
        result=1
    fi
    no_osd_crashed $dir || result=1
    [ $result = 0 ] || return 1

    wait_for_clean || return 1
    on_every_shard $dir check_error_between_writes $dir || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_error_between_writes_bluestore() {
    error_between_writes_test $1 bluestore
}

function TEST_error_between_writes_seastore() {
    error_between_writes_test $1 seastore
}

LATE=$(seq -f late%g 1 32)

# start_late_writes <dir> <primary> <osd to stop> <the other osd>
#
# Stop an OSD with SIGSTOP. Then the primary sends it the log entry of an
# operation that fails, and 32 writes. They are so large that most of it is
# still on its way when the OSD goes on.
#
# Sets failing and clients of the caller
function start_late_writes() {
    local dir=$1
    local primary=$2
    local frozen=$3
    local other=$4

    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    local errors=$(logged_errors $dir $primary)
    timeout 400 rados -p $POOL rm missing 2> $dir/missing.err &
    failing=$!
    if ! wait_until 60 has_logged_errors $dir $primary $((errors + 1)); then
        echo "SETUP FAILED: the error was not logged"
        return 1
    fi
    local before=$(commits $dir $other)
    local name
    clients=()
    for name in $LATE; do
        dd if=/dev/urandom of=$dir/$name.data bs=1M count=4 2>/dev/null
        timeout 400 rados -p $POOL put $name $dir/$name.data &
        clients+=($!)
    done
    if ! wait_until 120 has_committed $dir $other $((before + 32)); then
        echo "SETUP FAILED: osd.$other did not commit the writes"
        return 1
    fi
}

# every client has to get the right answer in the end
function late_clients_end() {
    local dir=$1
    local result=0
    local pid
    for pid in ${clients[@]}; do
        if ! wait $pid; then
            echo "WRONG: a write failed"
            result=1
        fi
    done
    if wait $failing ||
       ! grep -q '(2) No such file or directory' $dir/missing.err; then
        cat $dir/missing.err
        echo "WRONG missing: the error is not ENOENT"
        result=1
    fi
    return $result
}

function check_late_objects() {
    local dir=$1
    local result=0
    local name
    for name in $LATE; do
        check_data $dir $name $dir/$name.data || result=1
    done
    return $result
}

# How many EC messages osd.$2 dropped because they came too late. There are two
# checks, the interruption and wait_and_check_stale(). An interruption can also
# hit a message that was in the PG already when the interval changed, and that
# is another case: the message has to come after the change, which logs the old
# and the new primary. The lines of several messages can be mixed.
function came_too_late() {
    awk '/acting_primary -?[0-9]+ -> / { intervals++; next }
         !match($0, /ecrep_request\(id=[0-9]+/) { next }
         { id = substr($0, RSTART, RLENGTH) }
         /: ECRepRequest::with_pg$/ { came[id] = intervals + 0 }
         /: ECRepRequest::exception handling$/ {
             if (id in came && came[id] == intervals + 0) n++
         }
         /: dropping a message of epoch / { n++ }
         END { print n + 0 }' $1/osd.$2.log
}

# One of three OSDs stands still, and another one goes down. So there is a new
# interval, but the PG cannot peer yet. When the first one goes on, it
#
# - answers the log update: the primary has forgotten about that
# - tells the primary how far its log goes, as soon as it has the new osdmap.
#   What it gets after that from the earlier interval must not be added.
#
# This depends on what the OSD gets first, so try it more than once.
function late_messages_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about late messages"
        return 1
    fi
    local -a acting=($(get_osds $POOL obj))
    local primary=${acting[0]} frozen=${acting[1]} other=${acting[2]}
    local failing
    local -a clients
    local round writes=0 replies=0
    # The OSD that goes on gets the log update and the new osdmap at the same
    # time. SeaStore has always committed the map first, so there is no answer.
    local min_replies=1
    [ $store = seastore ] && min_replies=0
    for round in 1 2 3 4 5 6 7 8; do
        start_late_writes $dir $primary $frozen $other || return 1
        kill -KILL $(cat $dir/osd.$other.pid)
        ceph osd down $other || return 1
        wait_for_osd down $other || return 1
        # for the primary to get the map
        sleep 3
        kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
        if ! late_clients_end $dir; then
            no_osd_crashed $dir
            return 1
        fi
        start_osds $other || return 1
        wait_for_clean || return 1
        no_osd_crashed $dir || return 1
        check_late_objects $dir || return 1

        writes=$(came_too_late $dir $frozen)
        replies=$(grep -c 'dropping a reply of an earlier interval' \
            $dir/osd.$primary.log)
        echo "round $round: $writes sub-writes and $replies replies to a log" \
            "update came too late"
        [ $writes -ge 3 ] && [ $replies -ge $min_replies ] && break
    done
    if [ $writes -lt 3 ] || [ $replies -lt $min_replies ]; then
        echo "SETUP FAILED: too few messages came too late"
        return 1
    fi
    on_every_shard $dir check_late_objects $dir || return 1
    no_osd_crashed $dir || return 1
}

function TEST_late_messages_bluestore() {
    late_messages_test $1 bluestore
}

function TEST_late_messages_seastore() {
    late_messages_test $1 seastore
}

# The OSD that stands still is marked down, and the others write to the same
# objects without it. When it goes on, it first gets the old writes, and then
# finds out that it is down. It must end up with what the others have.
function late_writes_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about late messages"
        return 1
    fi
    local -a acting=($(get_osds $POOL obj))
    local primary=${acting[0]} frozen=${acting[1]} other=${acting[2]}
    local failing
    local -a clients
    start_late_writes $dir $primary $frozen $other || return 1
    local before=$(up_from $frozen)
    # this works with nodown, too
    ceph osd down $frozen || return 1
    wait_for_osd down $frozen || return 1
    late_clients_end $dir || return 1
    local name
    for name in $LATE; do
        # every second object gets shorter, the others only change
        if [ $((${name#late} % 2)) = 0 ]; then
            make_file $dir/$name.data
            timeout 120 rados -p $POOL put $name $dir/$name.data || return 1
        else
            make_file $dir/piece
            timeout 120 rados -p $POOL put $name $dir/piece \
                --offset 1048576 || return 1
            dd if=$dir/piece of=$dir/$name.data bs=1024 seek=1024 \
                conv=notrunc 2>/dev/null || return 1
        fi
    done
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    if ! wait_until 90 has_booted $frozen "$before"; then
        no_osd_crashed $dir
        echo "WRONG osd.$frozen did not boot again"
        return 1
    fi
    wait_for_clean || return 1
    on_every_shard $dir check_late_objects $dir || return 1
    no_osd_crashed $dir || return 1
}

function TEST_late_writes_bluestore() {
    late_writes_test $1 bluestore
}

function TEST_late_writes_seastore() {
    late_writes_test $1 seastore
}

PAIRS=100

# A client that sends many writes, and after each of them the delete of an object
# that does not exist, without waiting for any of them. Its arguments are the
# pool, how many of these pairs, and a number that no other client has.
function pairs_client() {
    cat > $1 <<'EOF_CLIENT'
import errno
import sys
import rados

pool, pairs, run = sys.argv[1], int(sys.argv[2]), sys.argv[3]
cluster = rados.Rados(conffile='')
cluster.conf_parse_env()
cluster.connect()
ioctx = cluster.open_ioctx(pool)
data = {f'pair{run}.{i}': f'{run:>3}.{i:>4}'.encode() * 8192
        for i in range(pairs)}
ops = []
for name, content in data.items():
    ops.append((name, 0, ioctx.aio_write_full(name, content)))
    ops.append((f'not.{name}', -errno.ENOENT, ioctx.aio_remove(f'not.{name}')))
wrong = 0
for name, expected, op in ops:
    op.wait_for_complete()
    result = op.get_return_value()
    if result != expected:
        print(f'WRONG {name}: the result is {result}, not {expected}')
        wrong += 1
for name, content in data.items():
    if ioctx.read(name, len(content) + 1) != content:
        print(f'WRONG {name}: wrong data')
        wrong += 1
sys.exit(wrong != 0)
EOF_CLIENT
}

function has_sent_log_updates() {
    [ $(log_updates_sent $1 $2) -ge $3 ]
}

# An operation that fails is only logged, and the primary tells the other shards
# with a message of its own. A shard that stood still has many writes and such
# messages to handle at once, and must add them to its log in the order they
# come in.
#
# What gets ahead of what depends on where the reactor stops to do something
# else. So let it do that all the time, and try it more than once.
function errors_behind_writes_test() {
    local dir=$1
    local store=$2

    local CRIMSON_EXTRA_OPTS="${CRIMSON_EXTRA_OPTS:-} --crimson-reactor-task-quota-ms=0.01 --crimson-reactor-io-latency-goal-ms=0.75"
    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about the order of the log"
        return 1
    fi
    pairs_client $dir/pairs.py
    local -a acting=($(get_osds $POOL obj))
    local primary=${acting[0]}
    local frozen=${acting[1]}
    local round name updates i
    for round in 1 2 3 4 5; do
        name=round$round
        updates=$(log_updates_sent $dir $primary)
        kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
        (
            timeout 240 python3 $dir/pairs.py $POOL $PAIRS $round > $dir/$name.err 2>&1
            echo $? > $dir/$name.rc.new
            mv $dir/$name.rc.new $dir/$name.rc
        ) &
        wait_until 90 has_sent_log_updates $dir $primary $((updates + PAIRS))
        local sent=$?
        # also after an error, or it cannot be terminated
        kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
        if [ $sent != 0 ]; then
            echo "SETUP FAILED: the primary did not send $PAIRS log updates"
            return 1
        fi
        # the clients wait for an OSD that has crashed, as nodown is set
        for ((i = 0; i < 120; i++)); do
            no_osd_crashed $dir || return 1
            client_done $dir $name && break
            sleep 1
        done
        wait_for_client $dir $name 0 || return 1
    done
    wait_for_clean || return 1
    no_osd_crashed $dir || return 1
}

function TEST_errors_behind_writes_bluestore() {
    errors_behind_writes_test $1 bluestore
}

function TEST_errors_behind_writes_seastore() {
    errors_behind_writes_test $1 seastore
}

# how often osd.$2 has begun to read the source of a copy
function copies_started() {
    grep -c 'copy_from.* uv[0-9]* max_len [0-9]*' $1/osd.$2.log
}

# An object is copied that does not exist. The primary has logged the error,
# but no other shard has, so the client does not know it yet. Then both shards
# go down, and one of them comes back. Peering drops the error from the log,
# and the primary runs the same request again. By now the source is there, so
# the copy is done, and the client must not get the error of the first time.
#
# The client may not know that the shards were down: it would send the request
# again, and ignore the reply to the first one.
function failed_copy_runs_again_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about a request that runs again"
        return 1
    fi
    make_file $dir/copied.data
    timeout 120 rados -p $POOL put first $dir/copied.data || return 1
    local -a acting=($(get_osds $POOL copied))
    local primary=${acting[0]} back=${acting[1]} later=${acting[2]}

    # the source has its only copy on the primary of the target
    ceph config set mon mon_allow_pool_size_one true || return 1
    create_pool srcpool 8 8 replicated || return 1
    ceph osd pool set srcpool size 1 --yes-i-really-mean-it || return 1
    wait_for_clean || return 1
    local i source=
    for ((i = 1; i <= 100; i++)); do
        if [ "$(get_osds srcpool source$i)" = $primary ]; then
            source=source$i
            break
        fi
    done
    if [ -z "$source" ]; then
        echo "SETUP FAILED: osd.$primary has no PG of srcpool"
        return 1
    fi

    local id
    for id in $back $later; do
        kill -STOP $(cat $dir/osd.$id.pid) || return 1
    done
    local errors=$(logged_errors $dir $primary)
    local copies=$(copies_started $dir $primary)
    (
        timeout 400 rados --objecter-tick-interval=600 --objecter-timeout=600 \
            -p srcpool --target-pool $POOL cp $source copied 2> $dir/copied.err
        echo $? > $dir/copied.rc.new
        mv $dir/copied.rc.new $dir/copied.rc
    ) &
    if ! wait_until 60 has_logged_errors $dir $primary $((errors + 1)); then
        echo "SETUP FAILED: the error was not logged"
        return 1
    fi
    timeout 120 rados -p srcpool put $source $dir/copied.data || return 1
    local result=0
    not_done_yet $dir copied || return 1

    # Both go down in the same map: there may be no interval with one of them, or
    # the PG waits for that one as it may have taken writes.
    ceph osd set nodown || return 1
    for id in $back $later; do
        kill_daemons $dir KILL osd.$id || return 1
    done
    ceph osd down --definitely-dead $back $later || return 1
    for id in $back $later; do
        wait_for_osd down $id || return 1
    done
    ceph osd unset nodown || return 1
    start_osds $back || return 1
    wait_for_client $dir copied 0 || result=1
    if [ $(($(copies_started $dir $primary) - copies)) -lt 2 ]; then
        echo "SETUP FAILED: the request has not run a second time"
        return 1
    fi
    check_data $dir copied $dir/copied.data || result=1
    start_osds $later || return 1
    # its PGs have a single copy, so they cannot peer without that OSD
    delete_pool srcpool || return 1
    wait_for_clean || return 1
    no_osd_crashed $dir || result=1
    [ $result = 0 ] || return 1
    on_every_shard $dir check_data $dir copied $dir/copied.data || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_failed_copy_runs_again_bluestore() {
    failed_copy_runs_again_test $1 bluestore
}

function TEST_failed_copy_runs_again_seastore() {
    failed_copy_runs_again_test $1 seastore
}

main ec-resent-write "$@"
