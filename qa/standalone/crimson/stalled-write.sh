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

# setup_cluster <dir> <replicated or erasure>: one PG on three OSDs
function setup_cluster() {
    local dir=$1
    local type=$2

    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_size=3 || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        # The stopped shard does not renew the read lease. The test must be
        # over before it runs out, or all requests wait.
        run_store_osd $dir $id --osd_pool_default_read_lease_ratio=10 \
            --debug-osd=20 || return 1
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

main stalled-write "$@"
