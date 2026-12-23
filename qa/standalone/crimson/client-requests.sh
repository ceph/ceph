#!/usr/bin/env bash
# Requests that an OSD must refuse, and what it must answer to them.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/client-requests.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7255" # git grep '\<7255\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=requestpool

# setup_cluster <dir> [<option of the OSDs>...]: a replicated pool on two OSDs
function setup_cluster() {
    local dir=$1
    shift

    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_size=2 --osd_pool_default_min_size=1 || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1; do
        run_store_osd $dir $id "$@" || return 1
    done
    create_pool $POOL 1 1 replicated || return 1
    wait_for_clean || return 1

    # what all clients below begin with
    cat > $dir/common.py <<'EOF'
import errno
import sys
import rados

cluster = rados.Rados(conffile='')
cluster.conf_parse_env()
cluster.connect()
ioctx = cluster.open_ioctx(sys.argv[1])


def must_fail(what, expected, func, *args):
    try:
        func(*args)
    except rados.Error as e:
        if e.errno == expected:
            return
        sys.exit(f'WRONG {what} failed with {e!r}, not {expected}')
    sys.exit(f'WRONG {what} did not fail')


def must_be(what, got, expected):
    if got != expected:
        sys.exit(f'WRONG {what}: {got!r}, not {expected!r}')


EOF
}

# run_client <dir>: common.py, and what comes in on stdin
function run_client() {
    local dir=$1
    cat $dir/common.py - > $dir/client.py
    local result=0
    timeout 120 python3 $dir/client.py $POOL
    case $? in
        0) ;;
        124) echo "WRONG a request got no reply"; result=1;;
        *) result=1;;
    esac
    if grep 'Stopping all shards' $dir/osd.*.log; then
        echo "WRONG an OSD crashed"
        result=1
    fi
    return $result
}

# A read that must keep its order with the writes, but may go to any replica.
# A new librados sends that to the primary as an ordinary ordered read, so this
# needs an older client.
function TEST_ordered_balanced_read() {
    local dir=$1
    if ! setup_cluster $dir; then
        echo "SETUP FAILED: this says nothing about requests"
        return 1
    fi
    run_client $dir <<'EOF'
def read(flags):
    with rados.ReadOpCtx() as op:
        # the result goes to the iterator, so it has to stay
        keys, _ = ioctx.get_omap_keys(op, '', 10)
        ioctx.operate_read_op(op, 'obj', flags)
        must_be('the omap keys', list(keys), [])


ioctx.write_full('obj', b'data')
read(rados.LIBRADOS_OPERATION_BALANCE_READS)
read(rados.LIBRADOS_OPERATION_ORDER_READS_WRITES)
read(rados.LIBRADOS_OPERATION_BALANCE_READS |
     rados.LIBRADOS_OPERATION_ORDER_READS_WRITES)
EOF
    [ $? = 0 ] || return 1

    ceph osd getmap -o $dir/osdmap || return 1
    local result=0
    local id
    for id in 0 1; do
        timeout 120 ceph_test_crimson_old_client $dir/osdmap $POOL obj $id
        case $? in
            0) ;;
            2) echo "SETUP FAILED: no request was sent"; return 1;;
            *)
                echo "WRONG osd.$id: an ordered balanced read did not fail with EINVAL"
                result=1
                ;;
        esac
    done
    if grep 'Stopping all shards' $dir/osd.*.log; then
        echo "WRONG an OSD crashed"
        result=1
    fi
    return $result
}

# A client can send a write for a snapshot: librados does not know that the
# method of an object class writes.
function TEST_write_to_snapshot() {
    local dir=$1
    if ! setup_cluster $dir; then
        echo "SETUP FAILED: this says nothing about requests"
        return 1
    fi
    run_client $dir <<'EOF'
SNAPDIR = 2 ** 64 - 1

ioctx.write_full('obj', b'old')
ioctx.create_snap('snap1')
ioctx.write_full('obj', b'new')
snap = ioctx.lookup_snap('snap1').snap_id
for where in (snap, SNAPDIR):
    ioctx.set_read(where)
    must_fail(f'a write to snap {where}', errno.EINVAL,
              ioctx.execute, 'obj', 'hello', 'write_return_data', b'')
must_fail('a read of the snapdir', errno.EINVAL, ioctx.read, 'obj')
ioctx.set_read(snap)
must_be('the snapshot', ioctx.read('obj'), b'old')
must_fail('the attribute of the snapshot', errno.ENODATA,
          ioctx.get_xattr, 'obj', 'foo')
ioctx.set_read(rados.LIBRADOS_SNAP_HEAD)
must_be('the object', ioctx.read('obj'), b'new')
# where the same is allowed
ioctx.execute('obj', 'hello', 'write_return_data', b'')
must_be('the attribute', ioctx.get_xattr('obj', 'foo'), b'bar')
EOF
}

function TEST_too_big_write() {
    local dir=$1
    if ! setup_cluster $dir --osd_max_write_size=4; then
        echo "SETUP FAILED: this says nothing about requests"
        return 1
    fi
    run_client $dir <<'EOF'
MiB = 1024 * 1024

ioctx.write_full('obj', bytes(4 * MiB))
must_fail('a write of more than 4 MiB', errno.EMSGSIZE,
          ioctx.write_full, 'obj', b'x' * (4 * MiB + 1))
must_be('the size', ioctx.stat('obj')[0], 4 * MiB)
must_be('the data', ioctx.read('obj', 16), bytes(16))
EOF
}

# The output of a method that fails is for the client as well. It has to be in
# the log for the case that the reply gets lost, unless it is too long. If the
# method is allowed to fail, the result of the request is 0, also in the log.
function TEST_logged_results() {
    local dir=$1
    # the class lua is not in the default lists
    if ! setup_cluster $dir --osd_class_load_list='*' \
            --osd_class_default_list='*'; then
        echo "SETUP FAILED: this says nothing about requests"
        return 1
    fi
    run_client $dir <<'EOF' || return 1
import json

script = """
function short(input, output)
  output:append('data')
  return -39
end
function long(input, output)
  output:append(string.rep('data', 1000))
  return -39
end
objclass.register(short)
objclass.register(long)
"""
RETURNVEC = 1024  # LIBRADOS_OPERATION_RETURNVEC


def call(handler):
    return json.dumps(
        {'script': script, 'handler': handler, 'input': ''}).encode()


ioctx.write_full('obj', b'data')
for handler in ('short', 'long'):
    must_fail(f'the method {handler}', errno.ENOTEMPTY, ioctx.execute,
              'obj', 'lua', 'eval_json', call(handler))
with rados.WriteOpCtx() as op:
    op.write_full(b'new data')
    op.execute('lua', 'eval_json', call('short'))
    op.set_flags(rados.LIBRADOS_OP_FLAG_FAILOK)
    ioctx.operate_write_op(op, 'obj', flags=RETURNVEC)
must_be('the object', ioctx.read('obj'), b'new data')
EOF
    local pgid=$(get_pg $POOL obj)
    local logged=$(timeout 60 ceph pg $pgid log |
        jq -c '[.. | objects | select(has("op_returns")) |
                [.return_code, (.op_returns | map([.rval, .bl_length]))]]')
    local expected='[[-39,[[-39,4]]],[-39,[[-39,0]]],[0,[[0,0],[-39,4]]]]'
    if [ "$logged" != "$expected" ]; then
        echo "WRONG results in the log: $logged, not $expected"
        return 1
    fi
}

# An object that was removed after a snapshot was taken: every read must say
# that it does not exist.
function TEST_removed_object_with_clone() {
    local dir=$1
    if ! setup_cluster $dir; then
        echo "SETUP FAILED: this says nothing about requests"
        return 1
    fi
    run_client $dir <<'EOF'
def say_hello():
    ioctx.execute('obj', 'hello', 'say_hello', b'')


ioctx.write_full('obj', b'data')
say_hello()
ioctx.create_snap('snap1')
ioctx.remove_object('obj')
must_fail('a read', errno.ENOENT, ioctx.read, 'obj')
must_fail('a class method', errno.ENOENT, say_hello)
ioctx.set_read(ioctx.lookup_snap('snap1').snap_id)
must_be('the snapshot', ioctx.read('obj'), b'data')
EOF
    local result=$?
    local command
    for command in getomapheader listwatchers listomapkeys listxattr stat; do
        if timeout 60 rados -p $POOL $command obj 2> $dir/err; then
            echo "WRONG $command: the object is gone"
            result=1
        elif ! grep -q '(2) No such file or directory' $dir/err; then
            echo "WRONG $command: another error"
            cat $dir/err
            result=1
        fi
    done
    # this is about the clones
    timeout 60 rados -p $POOL listsnaps obj || result=1
    if grep '^ERROR .*OpsExecuter::do_list_snaps: ' $dir/osd.*.log; then
        echo "WRONG listsnaps: the OSD logs it as an error"
        result=1
    fi
    return $result
}

# while_down <dir> <osd> <command>...: run the command while the OSD is down
function while_down() {
    local dir=$1
    local id=$2
    shift 2
    local -a cmd
    mapfile -d '' -t cmd < /proc/$(cat $dir/osd.$id.pid)/cmdline
    kill_daemons $dir KILL osd.$id || return 1
    ceph osd down $id || return 1
    wait_for_osd down $id || return 1
    "$@" || return 1
    "${cmd[@]}" &
    wait_for_osd up $id || return 1
    wait_for_clean || return 1
}

# in_cluster_log <dir> <pattern>: the OSD sends what it logs once a second
function in_cluster_log() {
    local dir=$1
    local i
    for ((i = 0; i < 30; i++)); do
        timeout 60 ceph log last 1000 error cluster > $dir/cluster_log
        grep -q "$2" $dir/cluster_log && return 0
        sleep 1
    done
    echo "WRONG cluster log: it does not have '$2'"
    cat $dir/cluster_log
    return 1
}

# The data of an object does not match its digest: whatever reads all of it has
# to fail. A read behind a write of the same request gets the old data, so it
# has to find that as well.
function TEST_damaged_data() {
    local dir=$1
    if ! setup_cluster $dir; then
        echo "SETUP FAILED: this says nothing about requests"
        return 1
    fi
    # hello.replay reads the whole object, if it is not larger than 1100 bytes
    run_client $dir <<'EOF' || return 1
ioctx.write_full('good', b'g' * 1024)
ioctx.write_full('bad', b'b' * 1024)
EOF
    local id=$(get_primary $POOL bad)
    printf 'x%.0s' {1..1024} > $dir/wrong
    # the store takes it as good, and the digest in the object info stays
    while_down $dir $id \
        store_op $dir $id --force bad set-bytes $dir/wrong || return 1
    if [ "$(get_primary $POOL bad)" != $id ]; then
        echo "SETUP FAILED: the damaged copy is not that of the primary"
        return 1
    fi

    run_client $dir <<'EOF' || return 1
import ctypes

NEW = b'n' * 1024


def write_and_read(name):
    with rados.WriteOpCtx() as op:
        op.write_full(NEW)
        op.execute('hello', 'replay', b'')
        ioctx.operate_write_op(op, name)


def compare(name, data):
    with rados.ReadOpCtx() as op:
        op.cmpext(data)
        ioctx.operate_read_op(op, name)


# python-rados has no function for this
librados = ctypes.CDLL('librados.so.2')
handle = ctypes.c_void_p()
io = ctypes.c_void_p()
must_be('create', librados.rados_create(ctypes.byref(handle), None), 0)
must_be('parse', librados.rados_conf_parse_env(handle, None), 0)
must_be('connect', librados.rados_connect(handle), 0)
must_be('ioctx', librados.rados_ioctx_create(
    handle, sys.argv[1].encode(), ctypes.byref(io)), 0)


def checksum(name):
    CRC32C = 2
    result = ctypes.create_string_buffer(8)
    return librados.rados_checksum(
        io, name, CRC32C, bytes(4), ctypes.c_size_t(4), ctypes.c_size_t(1024),
        ctypes.c_uint64(0), ctypes.c_size_t(0), result, ctypes.c_size_t(8))


compare('good', b'g' * 1024)
must_be('the checksum of the good object', checksum(b'good'), 0)
# with the right data, and with what is there
must_fail('a compare of damaged data', errno.EIO, compare, 'bad', b'b' * 1024)
must_fail('a compare of damaged data', errno.EIO, compare, 'bad', b'x' * 1024)
must_be('the checksum of damaged data', checksum(b'bad'), -errno.EIO)

write_and_read('good')
must_be('the good object', ioctx.read('good'), NEW)
must_fail('a read of damaged data behind a write', errno.EIO,
          write_and_read, 'bad')
# The request did not change the object. A read can fail, or repair it.
try:
    data = ioctx.read('bad')
except rados.Error as e:
    must_be('the error of a read', e.errno, errno.EIO)
else:
    must_be('the damaged object', data, b'b' * 1024)
# new data has a new digest
ioctx.write_full('bad', NEW)
must_be('the object with new data', ioctx.read('bad'), NEW)

librados.rados_ioctx_destroy(io)
librados.rados_shutdown(handle)
EOF
    in_cluster_log $dir \
        "osd\.$id .*:bad:head found damaged data .* on the primary" || return 1
}

# damage_copies <dir> <osd>: each of the objects in another way
function damage_copies() {
    local dir=$1
    local id=$2
    # the store takes this as good, but it does not match the digest
    head -c 65536 /dev/urandom > $dir/wrong
    store_op $dir $id --force digest set-bytes $dir/wrong || return 1
    store_op $dir $id --force noinfo rm-attr _ || return 1
    # says that much more follows than there is
    printf '\377\001\377\377\377\377\377' > $dir/garbage
    store_op $dir $id --force info set-attr _ $dir/garbage || return 1
    # does not match the checksum of the store
    damage_device $dir $id $dir/checksum.data || return 1
}

# wait_for_replica_reads <dir> <osd> <object>: a replica leaves all reads to the
# primary until it knows the clock of the primary and has a lease
function wait_for_replica_reads() {
    local dir=$1
    local replica=$2
    local obj=$3
    local i
    for ((i = 0; i < 100; i++)); do
        # the client picks an OSD at random
        timeout 60 rados -p $POOL --rados-replica-read-policy=balance \
            get $obj $dir/out || return 1
        grep 'serving replica read on oid' $dir/osd.$replica.log |
            grep -q ":::$obj:head" && return 0
        sleep 0.5
    done
    echo "SETUP FAILED: osd.$replica serves no reads"
    return 1
}

# A client can read from a replica. If the copy there is damaged, the client
# has to get the data of the primary, and the cluster log has to tell.
function TEST_damaged_replica() {
    local dir=$1
    if ! setup_cluster $dir --debug-osd=20; then
        echo "SETUP FAILED: this says nothing about requests"
        return 1
    fi
    local name
    for name in good digest noinfo info checksum; do
        head -c 65536 /dev/urandom > $dir/$name.data
        timeout 120 rados -p $POOL put $name $dir/$name.data || return 1
    done
    local -a acting=($(get_osds $POOL digest))
    local replica=${acting[1]}
    echo "acting ${acting[*]}: osd.$replica has the damage"
    # until the data is in its place on the device
    sleep 5
    while_down $dir $replica damage_copies $dir $replica || return 1
    wait_for_replica_reads $dir $replica good || return 1

    CEPH_ARGS="$CEPH_ARGS --rados-replica-read-policy=balance" \
        run_client $dir <<'EOF' || return 1
import os

# A small read must see the damage too. This comes first, while the store has
# not read the rest of the object.
with open(f'{os.path.dirname(__file__)}/checksum.data', 'rb') as f:
    data = f.read(4096)
for i in range(20):
    if ioctx.read('checksum', len(data)) != data:
        sys.exit('WRONG checksum: not the right data in a small read')

for name in 'digest', 'noinfo', 'info', 'checksum':
    with open(f'{os.path.dirname(__file__)}/{name}.data', 'rb') as f:
        data = f.read()
    # the client picks an OSD at random: get at both
    for i in range(20):
        try:
            if ioctx.read(name, len(data)) != data:
                sys.exit(f'WRONG {name}: not the right data')
            # fails if it does not match
            with rados.ReadOpCtx() as op:
                op.cmpext(data)
                ioctx.operate_read_op(op, name,
                                      rados.LIBRADOS_OPERATION_BALANCE_READS)
        except rados.Error as e:
            sys.exit(f'WRONG {name}: the client got {e!r}')
EOF

    for name in digest noinfo info checksum; do
        in_cluster_log $dir \
            "osd\.$replica .*:$name:head from this replica" || return 1
    done
}

# A client older than Tentacle, and the kernel, give their requests the position
# of the primary in the pg_temp as the shard. In an EC pool that is another one
# than that of the primary, if the OSD of the first shard is down. The OSD has
# to correct it: else it looks for a PG that it does not have, and does not
# answer.
function TEST_wrong_shard_from_old_client() {
    local dir=$1
    local pool=ecpool

    setup_cluster $dir --debug-osd=20 || return 1
    run_store_osd $dir 2 --debug-osd=20 || return 1
    ceph osd erasure-code-profile set ecprofile k=2 m=1 stripe_unit=16K \
        crush-failure-domain=osd || return 1
    create_pool $pool 1 1 erasure ecprofile || return 1
    ceph osd pool set $pool min_size 2 || return 1
    wait_for_clean || return 1
    dd if=/dev/urandom of=$dir/data bs=1024 count=40 2>/dev/null || return 1
    timeout 120 rados -p $pool put obj $dir/data || return 1

    local -a acting=($(get_osds $pool obj))
    echo "acting ${acting[*]}: osd.${acting[0]} goes down"
    ceph osd set noout || return 1
    kill_daemons $dir KILL osd.${acting[0]} || return 1
    ceph osd down ${acting[0]} || return 1
    wait_for_osd down ${acting[0]} || return 1
    local id=$(ceph osd dump -f json |
        jq --arg pool $pool '.pools[] | select(.pool_name == $pool) | .pool')
    local i
    for ((i = 0; i < 60; i++)); do
        ceph osd dump -f json |
            jq -e --arg pg $id.0 'any(.pg_temp[]; .pgid == $pg)' > /dev/null && break
        sleep 1
    done
    if [ $i = 60 ]; then
        echo "SETUP FAILED: $id.0 has no pg_temp"
        return 1
    fi
    # it gets the pg_temp from the PG, which peers again then
    wait_for_peered || return 1
    if ! timeout 120 rados -p $pool get obj $dir/out || ! cmp $dir/data $dir/out; then
        echo "SETUP FAILED: a new client cannot read the object"
        return 1
    fi

    ceph osd getmap -o $dir/osdmap || return 1
    timeout 120 ceph_test_crimson_old_client $dir/osdmap $pool obj > $dir/out
    case $? in
        0) ;;
        2) echo "SETUP FAILED: there is no wrong shard to send"; return 1;;
        *) echo "WRONG obj: an old client got no data from the primary"; return 1;;
    esac
    if ! cmp $dir/data $dir/out; then
        echo "WRONG obj: an old client got the wrong data"
        return 1
    fi
    if grep 'Stopping all shards' $dir/osd.*.log; then
        echo "WRONG an OSD crashed"
        return 1
    fi
}

# The primary cannot read the object info of a clone. A client that rolls the
# object back to it must get EIO, and the object must stay as it is.
function TEST_rollback_to_damaged_clone() {
    local dir=$1
    if ! setup_cluster $dir; then
        echo "SETUP FAILED: this says nothing about requests"
        return 1
    fi
    run_client $dir <<'EOF' || return 1
for name in 'bad', 'good':
    ioctx.write_full(name, b'old')
ioctx.create_snap('snap1')
for name in 'bad', 'good':
    ioctx.write_full(name, b'new')
EOF
    local id=$(get_primary $POOL bad)
    while_down $dir $id damage_clone $dir $id bad || return 1
    if [ "$(get_primary $POOL bad)" != $id ]; then
        echo "SETUP FAILED: the damaged clone is not that of the primary"
        return 1
    fi

    run_client $dir <<'EOF' || return 1
must_fail('a rollback to a damaged clone', errno.EIO,
          ioctx.snap_rollback, 'bad', 'snap1')
must_be('the object after that', ioctx.read('bad'), b'new')
ioctx.snap_rollback('good', 'snap1')
must_be('the good object', ioctx.read('good'), b'old')
# the object can still be written to
ioctx.write_full('bad', b'newer')
must_be('the object after a write', ioctx.read('bad'), b'newer')
EOF
}

# damage_clone <dir> <osd> <object>: the object info of its only clone is gone
function damage_clone() {
    local dir=$1
    local id=$2
    local oid=$3
    local clone
    clone=$(store_op $dir $id --op list $oid | grep '"snapid":[0-9]') || return 1
    store_op $dir $id --force "$clone" rm-attr _ || return 1
}

main client-requests "$@"
