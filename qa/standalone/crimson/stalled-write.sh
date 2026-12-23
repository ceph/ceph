#!/usr/bin/env bash
# A write waits until every shard has it, which takes long if a shard is slow.
# Meanwhile the requests for other objects of the PG must be served, whatever
# comes in for the object of the write: more writes, reads, and all of them
# once more when the client loses its connection.
#
# One shard is stopped with SIGSTOP. The client loses its connection because it
# is told to drop connections that were idle for two seconds, and nothing comes
# in while it waits.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/stalled-write.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7253" # git grep '\<7253\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=stalledpool

# setup_cluster <dir> <replicated or erasure> [<option of the OSDs>...]: one PG
# on three OSDs
function setup_cluster() {
    local dir=$1
    local type=$2
    shift 2

    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_size=3 || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        # The stopped shard does not renew the read lease. The test must be
        # over before it runs out, or all requests wait.
        run_store_osd $dir $id --osd_pool_default_read_lease_ratio=10 \
            --debug-osd=20 "$@" || return 1
    done
    if [ $type = erasure ]; then
        ceph osd erasure-code-profile set ecprofile k=2 m=1 \
            crush-failure-domain=osd || return 1
        create_pool $POOL 1 1 erasure ecprofile || return 1
        ceph osd pool set $POOL allow_ec_overwrites true || return 1
    else
        create_pool $POOL 1 1 replicated || return 1
    fi
    wait_for_clean || return 1

    # the stopped OSD misses its heartbeats
    ceph osd set noout || return 1
    ceph osd set nodown || return 1
}

# Two writes and a read of one object, all at once. The replies must come in
# this order, and the read must return what the second write wrote.
function write_client() {
    cat > $1 <<'EOF'
import sys
import rados

pool, obj = sys.argv[1], sys.argv[2]
cluster = rados.Rados(conffile='')
cluster.conf_parse_env()
cluster.conf_set('ms_connection_idle_timeout', '2')
cluster.connect()
ioctx = cluster.open_ioctx(pool)

done = []
read = []
first, second = b'1' * 8192, b'2' * 8192


def read_done(_, data):
    read.append(data)
    done.append('read')


ops = [
    ioctx.aio_write_full(obj, first,
                         oncomplete=lambda _: done.append('first')),
    ioctx.aio_write_full(obj, second,
                         oncomplete=lambda _: done.append('second')),
    ioctx.aio_read(obj, len(first), 0, read_done),
]
for op in ops:
    op.wait_for_complete_and_cb()
results = [op.get_return_value() for op in ops]
print(f'results {results} order {done}')

failed = False
if results != [0, 0, len(second)]:
    print('WRONG a request failed')
    failed = True
elif read != [second]:
    print('WRONG the read did not return the second write')
    failed = True
if done != ['first', 'second', 'read']:
    print('WRONG order of the replies')
    failed = True
sys.exit(failed)
EOF
}

# how many requests for object $3 the PG has got on osd.$2
function arrived() {
    grep 'with_pg_process: .* start$' $1/osd.$2.log | grep -c ":::$3:head"
}

function stalled_write_test() {
    local dir=$1
    local type=$2

    if ! setup_cluster $dir $type; then
        echo "SETUP FAILED: this says nothing about stalled writes"
        return 1
    fi
    write_client $dir/client.py
    dd if=/dev/urandom of=$dir/data bs=1024 count=64 2>/dev/null
    timeout 60 rados -p $POOL put other $dir/data || return 1

    local -a acting=($(get_osds $POOL other))
    local primary=${acting[0]}
    # reads do not need it: a replica, or the parity
    local frozen=${acting[2]}
    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    timeout 240 python3 $dir/client.py $POOL busy > $dir/client.out 2>&1 &
    local client=$!

    # each of the three requests twice
    local i
    for ((i = 0; i < 300; i++)); do
        [ $(arrived $dir $primary busy) -ge 6 ] && break
        sleep 0.2
    done
    if [ $i = 300 ]; then
        echo "SETUP FAILED: the client did not send its requests again in 60 seconds"
        return 1
    fi
    # let them get as far as they can
    sleep 1

    local result=0
    if ! timeout 20 rados -p $POOL get other $dir/other; then
        echo "WRONG a read of another object waits for the stalled write"
        result=1
    elif ! cmp $dir/data $dir/other; then
        echo "WRONG data of the other object"
        result=1
    fi
    if ! kill -0 $client; then
        cat $dir/client.out
        echo "WRONG the client got its replies, but one shard does not have the writes"
        result=1
    fi

    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    wait $client || result=1
    cat $dir/client.out
    if grep 'Stopping all shards' $dir/osd.*.log; then
        echo "WRONG an OSD crashed"
        result=1
    fi
    return $result
}

function TEST_stalled_write_replicated() {
    stalled_write_test $1 replicated
}

function TEST_stalled_write_erasure() {
    stalled_write_test $1 erasure
}

# Two threads that write one object. The first must learn the version of its
# own write, not that of the second, which was sent before the first is done.
function version_client() {
    cat > $1 <<'EOF_CLIENT'
import sys
import threading
import time
import rados

pool, obj = sys.argv[1], sys.argv[2]
cluster = rados.Rados(conffile='')
cluster.conf_parse_env()
cluster.connect()
versions = {}


def write(name):
    ioctx = cluster.open_ioctx(pool)
    ioctx.write_full(obj, name.encode())
    versions[name] = ioctx.get_last_version()


threads = []
for name in ('first', 'second'):
    threads.append(threading.Thread(target=write, args=(name,)))
    threads[-1].start()
    time.sleep(1)
for thread in threads:
    thread.join()
ioctx = cluster.open_ioctx(pool)
data = ioctx.read(obj)
version = ioctx.get_last_version()
print(f'versions {versions}, then {data} with {version}')

failed = False
if len(versions) != 2 or data != b'second':
    print('WRONG a write failed')
    failed = True
elif versions['second'] != version:
    print('WRONG version of the second write')
    failed = True
elif versions['first'] >= version:
    print('WRONG version of the first write')
    failed = True
sys.exit(failed)
EOF_CLIENT
}

function TEST_version_of_stalled_write() {
    local dir=$1

    if ! setup_cluster $dir replicated; then
        echo "SETUP FAILED: this says nothing about versions"
        return 1
    fi
    version_client $dir/client.py
    echo old > $dir/data
    timeout 60 rados -p $POOL put twice $dir/data || return 1
    local -a acting=($(get_osds $POOL twice))
    local primary=${acting[0]}
    local frozen=${acting[2]}
    local before=$(arrived $dir $primary twice)
    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    timeout 120 python3 $dir/client.py $POOL twice > $dir/client.out 2>&1 &
    local client=$!
    local i
    for ((i = 0; i < 150; i++)); do
        [ $(arrived $dir $primary twice) -ge $((before + 2)) ] && break
        sleep 0.2
    done
    if [ $i = 150 ]; then
        echo "SETUP FAILED: the client did not send two writes in 30 seconds"
        return 1
    fi
    # let the second one get as far as it can
    sleep 2
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    local result=0
    wait $client || result=1
    cat $dir/client.out
    return $result
}

# <pool> <object> <file>: two writes of one object. The second is sent when the
# file appears. The replies must come in this order.
function two_writes_client() {
    cat > $1 <<'EOF_CLIENT'
import os
import sys
import time
import rados

pool, obj, go = sys.argv[1:]
cluster = rados.Rados(conffile='')
cluster.conf_parse_env()
cluster.conf_set('ms_connection_idle_timeout', '2')
cluster.connect()
ioctx = cluster.open_ioctx(pool)

done = []
first, second = b'1' * 8192, b'2' * 8192
ops = [ioctx.aio_write_full(obj, first,
                            oncomplete=lambda _: done.append('first'))]
while not os.path.exists(go):
    time.sleep(0.1)
ops.append(ioctx.aio_write_full(obj, second,
                                oncomplete=lambda _: done.append('second')))
for op in ops:
    op.wait_for_complete_and_cb()
results = [op.get_return_value() for op in ops]
data = ioctx.read(obj, len(second))
print(f'results {results} order {done}')

failed = False
if results != [0, 0]:
    print('WRONG a write failed')
    failed = True
if data != second:
    print('WRONG the object does not have the data of the second write')
    failed = True
if done != ['first', 'second']:
    print('WRONG order of the replies')
    failed = True
sys.exit(failed)
EOF_CLIENT
}

# how many requests for object $3 osd.$2 has begun to execute
function executed() {
    grep 'loaded and locked, calling do_process' $1/osd.$2.log | \
        grep -c ":::$3:head"
}

# A client sends a write again while the first try waits for a shard. A write
# that comes after it does not have to wait until that shard has the first one:
# it can go to all shards right away.
function TEST_write_after_resent_write() {
    local dir=$1

    if ! setup_cluster $dir replicated; then
        echo "SETUP FAILED: this says nothing about resent writes"
        return 1
    fi
    two_writes_client $dir/client.py
    local -a acting=($(get_osds $POOL resent))
    local primary=${acting[0]}
    local frozen=${acting[2]}
    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    timeout 240 python3 $dir/client.py $POOL resent $dir/go \
        > $dir/client.out 2>&1 &
    local client=$!
    local i
    for ((i = 0; i < 300; i++)); do
        [ $(arrived $dir $primary resent) -ge 2 ] && break
        sleep 0.2
    done
    if [ $i = 300 ]; then
        cat $dir/client.out
        echo "SETUP FAILED: the client did not send its write again in 60 seconds"
        return 1
    fi
    # let that one get as far as it can
    sleep 1
    local result=0
    if [ $(executed $dir $primary resent) != 1 ]; then
        echo "SETUP FAILED: the first write was not executed once"
        result=1
    fi

    touch $dir/go
    for ((i = 0; i < 100; i++)); do
        [ $(executed $dir $primary resent) -ge 2 ] && break
        sleep 0.2
    done
    if [ $i = 100 ]; then
        echo "WRONG the second write waits until all shards have the first one"
        result=1
    fi
    if ! kill -0 $client; then
        echo "WRONG the client got its replies, but one shard does not have the writes"
        result=1
    fi

    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    wait $client || result=1
    cat $dir/client.out
    if grep 'Stopping all shards' $dir/osd.*.log; then
        echo "WRONG an OSD crashed"
        result=1
    fi
    return $result
}

# A write that returns something. The client loses its connection, so it gets
# the reply to a resent request. python-rados has no way to ask for this.
function returnvec_client() {
    cat > $1 <<'EOF_CLIENT'
import ctypes
import sys

pool, obj = (arg.encode() for arg in sys.argv[1:])
librados = ctypes.CDLL('librados.so.2')
librados.rados_create_write_op.restype = ctypes.c_void_p
RETURNVEC = 1024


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
returned = ctypes.c_int(-1)
librados.rados_write_op_exec(op, b'hello', b'write_return_data', b'',
                             ctypes.c_size_t(0), ctypes.byref(returned))
result = librados.rados_write_op_operate(op, ioctx, obj, None, RETURNVEC)
print(f'result {result}, the op returned {returned.value}')
if result != 42 or returned.value != 42:
    sys.exit('WRONG both should be 42')
EOF_CLIENT
}

function TEST_resent_write_returns() {
    local dir=$1

    if ! setup_cluster $dir replicated; then
        echo "SETUP FAILED: this says nothing about resent writes"
        return 1
    fi
    returnvec_client $dir/client.py
    local -a acting=($(get_osds $POOL returns))
    local primary=${acting[0]}
    local frozen=${acting[2]}
    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    timeout 120 python3 $dir/client.py $POOL returns > $dir/client.out 2>&1 &
    local client=$!
    local i
    for ((i = 0; i < 300; i++)); do
        [ $(arrived $dir $primary returns) -ge 2 ] && break
        sleep 0.2
    done
    if [ $i = 300 ]; then
        cat $dir/client.out
        echo "SETUP FAILED: the client did not send its request again in 60 seconds"
        return 1
    fi
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    local result=0
    wait $client || result=1
    cat $dir/client.out
    return $result
}

# <pool> <object> create: a snapshot, and a clone of the object for it. Prints
# the id of the snapshot. <pool> <object> remove <id>: removes the snapshot.
function snapshot_client() {
    cat > $1 <<'EOF_CLIENT'
import sys
import rados

pool, obj, action = sys.argv[1:4]
cluster = rados.Rados(conffile='')
cluster.conf_parse_env()
cluster.connect()
ioctx = cluster.open_ioctx(pool)
if action == 'create':
    snap = ioctx.create_self_managed_snap()
    ioctx.set_self_managed_snap_write([snap])
    ioctx.set_xattr(obj, 'changed', b'1')
    print(snap)
else:
    ioctx.remove_self_managed_snap(int(sys.argv[4]))
EOF_CLIENT
}

# how many sparse reads of object $3 osd.$2 has begun
function sparse_reads() {
    grep -c "sparse_read: [^ ]*:::$3:head " $1/osd.$2.log
}

# A read that has been executed but has no reply yet is executed again when a
# new interval begins. It must return the same, also for an object with holes: a
# sparse read returns less than the length of the range.
#
# The trim of a snapshot holds up the reply: it only reads the head, so the read
# does not wait for it before it is executed, but the replies for one object
# stay in order. The trim waits for the stopped shard. rbd reads an image with
# sparse reads. This image has one object.
function TEST_sparse_read_in_new_interval() {
    local dir=$1

    # 30: the lines about sparse reads are for tracing
    if ! setup_cluster $dir replicated --debug-osd=30; then
        echo "SETUP FAILED: this says nothing about sparse reads"
        return 1
    fi
    local offset
    truncate -s 4M $dir/image
    for offset in 1 3; do
        dd if=/dev/urandom of=$dir/image bs=64K count=1 \
            seek=$((offset * 16)) conv=notrunc 2>/dev/null || return 1
    done
    CEPH_ARGS="$CEPH_ARGS --rbd-validate-pool=false" timeout 120 \
        rbd import --image-feature layering $dir/image $POOL/image || return 1
    local prefix=$(timeout 60 rbd info $POOL/image --format json | \
        jq -r .block_name_prefix)
    local object=$prefix.0000000000000000

    snapshot_client $dir/client.py
    local snap
    snap=$(timeout 60 python3 $dir/client.py $POOL $object create) || return 1
    wait_for_clean || return 1
    ceph osd set nosnaptrim || return 1
    timeout 60 python3 $dir/client.py $POOL $object remove $snap || return 1

    local -a acting=($(get_osds $POOL $object))
    local primary=${acting[0]}
    local frozen=${acting[2]}
    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    ceph osd unset nosnaptrim || return 1
    wait_for_log_lines $dir/osd.$primary.log \
        ":::$object:.* waiting repop completion future" 1 || return 1

    timeout 240 rbd export $POOL/image $dir/exported > $dir/client.out 2>&1 &
    local client=$!
    # the result has only the data, not the holes
    wait_for_log_lines $dir/osd.$primary.log \
        "sparse_read got [1-9][0-9]* bytes from object .*:::$object:head" 1 || \
        return 1
    # let it get as far as it can
    sleep 1
    if ! kill -0 $client; then
        cat $dir/client.out
        echo "SETUP FAILED: the read did not wait for the trim"
        return 1
    fi
    local before=$(sparse_reads $dir $primary $object)

    kill -KILL $(cat $dir/osd.$frozen.pid) || return 1
    ceph osd down --definitely-dead $frozen || return 1
    local result=0
    if ! wait $client; then
        cat $dir/client.out
        echo "WRONG the read failed"
        result=1
    elif [ $(sparse_reads $dir $primary $object) -le $before ]; then
        echo "SETUP FAILED: the read was not executed again"
        result=1
    elif ! cmp $dir/image $dir/exported; then
        grep "sparse_read: .*:::$object:head" $dir/osd.$primary.log
        echo "WRONG data from the read that was executed again"
        result=1
    fi
    if grep 'Stopping all shards' $dir/osd.*.log; then
        echo "WRONG an OSD crashed"
        result=1
    fi
    return $result
}

main stalled-write "$@"
