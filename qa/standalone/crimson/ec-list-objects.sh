#!/usr/bin/env bash
# A listing of an EC pool must end, and must show every object once: not the
# objects that a shard keeps to undo a write, not the clones of snapshots, not
# what is deleted already, and also what the primary has yet to recover.
#
# The OSDs list a few objects per request only (osd_max_pgls), so that a
# small pool takes many requests and each has to continue in the right place.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-list-objects.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7242" # git grep '\<7242\>' : there must be only one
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
# how many objects an OSD lists for one request
MAX_PGLS=4

# Three crimson OSDs on object store $2, and a k=2 m=1 pool with $3 PGs
function setup_cluster() {
    local dir=$1
    local store=$2
    local pg_num=$3

    local -a store_args=(--osd-objectstore=$store)
    if [ $store = seastore ]; then
        store_args+=(--seastore-device-size=8G)
    fi
    # the monitors take overwrites on BlueStore only
    run_mon $dir a --osd_pool_default_crimson=true \
        --mon-debug-no-require-bluestore-for-ec-overwrites=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        run_crimson_osd $dir $id "${store_args[@]}" --osd-max-pgls=$MAX_PGLS \
            --crimson-reactor-backend=epoll --debug-osd=20 || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
        crush-failure-domain=osd || return 1
    create_pool $POOL $pg_num $pg_num erasure ecprofile || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1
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

# stop_osd <dir> <id>: kill it, and wait until the PGs work without it
function stop_osd() {
    local dir=$1
    local id=$2
    kill_daemons $dir KILL osd.$id || return 1
    ceph osd down $id || return 1
    wait_for_osd down $id || return 1
    wait_for_peered || return 1
}

# start_osd <id> [<option>...]: with more options than before
function start_osd() {
    local id=$1
    shift
    eval "${OSD_CMDLINE[$id]} $*" '&'
    wait_for_osd up $id || return 1
}

function no_osd_crashed() {
    local dir=$1
    if grep -l 'Stopping all shards\|ceph_assert\|Assertion .* failed' $dir/osd.*.log; then
        echo "WRONG an OSD crashed"
        return 1
    fi
}

function make_file() {
    dd if=/dev/urandom of=$1 bs=1024 count=$2 2>/dev/null
}

# check_list <dir> <what> <file> <command>...
#
# The command must print the lines of the file, in any order.
function check_list() {
    local dir=$1
    local what=$2
    local expected=$3
    shift 3
    timeout 60 "$@" > $dir/list.raw
    local rc=$?
    if [ $rc = 124 ]; then
        echo "WRONG $what: the listing did not end in 60 seconds"
        return 1
    elif [ $rc != 0 ]; then
        echo "WRONG $what: the listing failed with $rc"
        return 1
    fi
    LC_ALL=C sort $expected > $dir/list.expected
    LC_ALL=C sort $dir/list.raw > $dir/list.sorted
    if ! diff $dir/list.expected $dir/list.sorted; then
        echo "WRONG $what: '<' is not in the listing, '>' must not be there"
        return 1
    fi
}

# check_data <dir> <object> <file>
function check_data() {
    local dir=$1
    local name=$2
    local expected=$3
    if ! timeout 60 rados -p $POOL get $name $dir/data.out; then
        echo "WRONG $name: cannot read it"
        return 1
    elif ! cmp $expected $dir/data.out; then
        echo "WRONG $name: wrong data"
        return 1
    fi
}

# how many sub-writes osd.$2 has committed
function commits() {
    grep -c 'transaction commited!' $1/osd.$2.log
}

# how many requests for object $3 osd.$2 has begun to process
function processed() {
    grep 'checking already_complete' $1/osd.$2.log | grep -c ":::$3:head"
}

# While a shard is stopped no write completes, and the other shards keep what
# they need to undo it: one more object for each write, which sorts in front
# of the object that was written. With as many of them as fit in one request
# the listing never got past them.
function rollback_objects_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store 1; then
        echo "SETUP FAILED: this says nothing about listings"
        return 1
    fi
    # fewer, as many and more than an OSD lists for one request
    local -A overwrites=([three]=3 [four]=4 [many]=9)
    local total=16
    local name
    make_file $dir/data 64
    for name in three four many before1 before2 before3 before4 before5; do
        timeout 120 rados -p $POOL put $name $dir/data || return 1
        echo $name >> $dir/names
    done
    check_list $dir "before the overwrites" $dir/names \
        rados -p $POOL ls || return 1

    local -a acting=($(get_osds $POOL many))
    local primary=${acting[0]}
    local frozen=${acting[1]}
    # the stopped OSD misses its heartbeats
    ceph osd set noout || return 1
    ceph osd set nodown || return 1
    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1

    local start=$(commits $dir $primary)
    local -a clients=()
    local i try
    for name in ${!overwrites[@]}; do
        local before=$(processed $dir $primary $name)
        for ((i = 1; i <= ${overwrites[$name]}; i++)); do
            make_file $dir/$name.$i 64
            timeout 240 rados -p $POOL put $name $dir/$name.$i &
            clients+=($!)
            # one after the other: the last one must win
            for ((try = 0; try < 150; try++)); do
                [ $(processed $dir $primary $name) -ge $((before + i)) ] && break
                sleep 0.2
            done
            if [ $try = 150 ]; then
                echo "SETUP FAILED: write $i to $name did not get to the primary in 30 seconds"
                return 1
            fi
        done
    done
    for ((try = 0; try < 150; try++)); do
        [ $(commits $dir $primary) -ge $((start + total)) ] && break
        sleep 0.2
    done
    if [ $try = 150 ]; then
        echo "SETUP FAILED: the primary did not commit all writes in 30 seconds"
        return 1
    fi

    local result=0
    check_list $dir "with rollback objects" $dir/names \
        rados -p $POOL ls || result=1
    # they are there until the first write to an object completes
    local id
    for id in ${clients[@]}; do
        if ! kill -0 $id; then
            echo "SETUP FAILED: a write completed without the stopped shard"
            result=1
        fi
    done
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    for id in ${clients[@]}; do
        if ! wait $id; then
            echo "WRONG a write did not complete after the stopped shard went on"
            result=1
        fi
    done
    [ $result = 0 ] || return 1

    wait_for_clean || return 1
    check_list $dir "after the overwrites" $dir/names \
        rados -p $POOL ls || result=1
    for name in ${!overwrites[@]}; do
        check_data $dir $name $dir/$name.${overwrites[$name]} || result=1
    done
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_rollback_objects_bluestore() {
    rollback_objects_test $1 bluestore
}

function TEST_rollback_objects_seastore() {
    rollback_objects_test $1 seastore
}

# put_object <dir> <namespace> <name>: and add it to $dir/names, which looks
# like the output of rados ls --all
function put_object() {
    local dir=$1
    local nspace=$2
    local name=$3
    if ! timeout 60 rados -p $POOL ${nspace:+--namespace="$nspace"} \
            put "$name" $dir/data; then
        echo "cannot write '$name' in namespace '$nspace'"
        return 1
    fi
    printf '%s\t%s\n' "$nspace" "$name" >> $dir/names
}

# the names in namespace $2, as rados ls shows them if it lists only that
function names_in() {
    awk -F '\t' -v nspace="$2" \
        '$1 == nspace { print substr($0, length(nspace) + 2) }' $1/names
}

function names_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store 4; then
        echo "SETUP FAILED: this says nothing about listings"
        return 1
    fi
    make_file $dir/data 4
    local -a names=('with space' ' space in front' 'a/b/c' '100%' '%5fescaped'
        '_underscore' 'under_score' '.hidden' 'dot.' 'quote"' "apostrophe'"
        'back\slash' '#hash' 'a:b' '*' 'ümlaut' "$(printf 'x%.0s' {1..400})")
    local name i
    for name in "${names[@]}"; do
        put_object $dir '' "$name" || return 1
    done
    for ((i = 1; i <= 20; i++)); do
        put_object $dir '' n$i || return 1
    done
    # the same names again
    for ((i = 1; i <= 10; i++)); do
        put_object $dir ns1 n$i || return 1
        put_object $dir 'ns 2' n$i || return 1
    done
    # rados ls shows the key after the name. SeaStore does not keep the key, so
    # there the name comes without it.
    timeout 60 rados -p $POOL --object-locator key put located $dir/data || return 1
    if [ $store = seastore ]; then
        printf '\tlocated\n' >> $dir/names
    else
        printf '\tlocated\tkey\n' >> $dir/names
    fi

    # deleted objects, among those that stay
    for ((i = 1; i <= 8; i++)); do
        timeout 60 rados -p $POOL put gone$i $dir/data || return 1
        timeout 60 rados -p $POOL --namespace=ns1 put gone$i $dir/data || return 1
    done
    for ((i = 1; i <= 8; i++)); do
        timeout 60 rados -p $POOL rm gone$i || return 1
        timeout 60 rados -p $POOL --namespace=ns1 rm gone$i || return 1
    done

    # Some objects get a clone. rados ls shows only the object itself.
    timeout 60 rados -p $POOL mksnap snap1 || return 1
    make_file $dir/new 4
    for ((i = 1; i <= 8; i++)); do
        timeout 60 rados -p $POOL put n$i $dir/new || return 1
        timeout 60 rados -p $POOL --namespace=ns1 put n$i $dir/new || return 1
    done
    if [ "$(timeout 60 rados -p $POOL listsnaps n1 | grep -c '^[0-9]')" != 1 ]; then
        echo "SETUP FAILED: the write after the snapshot did not make a clone"
        return 1
    fi

    local result=0
    check_list $dir "all namespaces" $dir/names \
        rados -p $POOL ls --all || result=1
    names_in $dir '' > $dir/names.default
    check_list $dir "default namespace" $dir/names.default \
        rados -p $POOL ls || result=1
    names_in $dir ns1 > $dir/names.ns1
    check_list $dir "namespace ns1" $dir/names.ns1 \
        rados -p $POOL --namespace=ns1 ls || result=1
    names_in $dir 'ns 2' > $dir/names.ns2
    check_list $dir "namespace 'ns 2'" $dir/names.ns2 \
        rados -p $POOL --namespace='ns 2' ls || result=1
    : > $dir/names.none
    check_list $dir "a namespace without objects" $dir/names.none \
        rados -p $POOL --namespace=ns ls || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_names_bluestore() {
    names_test $1 bluestore
}

function TEST_names_seastore() {
    names_test $1 seastore
}

function pg_state() {
    ceph pg ls-by-pool $POOL -f json | jq -r '.pg_stats[0].state'
}

# The primary was down while objects were made, changed and deleted. It has
# the PG log when it is back, but not the objects, and must not list what its
# own store has. Without a slot for recovery it stays like that.
function recovering_primary_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store 1; then
        echo "SETUP FAILED: this says nothing about listings"
        return 1
    fi
    make_file $dir/old 64
    make_file $dir/new 64
    local i name
    for ((i = 1; i <= 6; i++)); do
        for name in kept$i changed$i gone$i; do
            timeout 60 rados -p $POOL put $name $dir/old || return 1
        done
        printf '%s\n' kept$i changed$i new$i >> $dir/names
    done

    local primary=$(get_primary $POOL obj)
    ceph osd set noout || return 1
    stop_osd $dir $primary || return 1
    for ((i = 1; i <= 6; i++)); do
        timeout 60 rados -p $POOL put changed$i $dir/new || return 1
        timeout 60 rados -p $POOL put new$i $dir/new || return 1
        timeout 60 rados -p $POOL rm gone$i || return 1
    done
    local result=0
    check_list $dir "without the primary" $dir/names \
        rados -p $POOL ls || result=1

    start_osd $primary --osd-max-backfills=0 || return 1
    for ((i = 0; i < 90; i++)); do
        [[ "$(pg_state)" == active*recovery_wait* ]] && break
        sleep 1
    done
    if [ $i = 90 ] || [ "$(get_primary $POOL obj)" != $primary ]; then
        ceph pg ls-by-pool $POOL
        echo "SETUP FAILED: osd.$primary is not a primary that waits for its recovery"
        return 1
    fi
    check_list $dir "before the recovery" $dir/names \
        rados -p $POOL ls || result=1
    if [[ "$(pg_state)" != *recovery_wait* ]]; then
        echo "SETUP FAILED: the recovery began before the listing was done"
        return 1
    fi

    set_config osd $primary osd_max_backfills 1 || return 1
    ceph osd unset noout || return 1
    wait_for_clean || return 1
    check_list $dir "after the recovery" $dir/names \
        rados -p $POOL ls || result=1
    for ((i = 1; i <= 6; i++)); do
        check_data $dir kept$i $dir/old || result=1
        check_data $dir changed$i $dir/new || result=1
        check_data $dir new$i $dir/new || result=1
    done
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_recovering_primary_bluestore() {
    recovering_primary_test $1 bluestore
}

function TEST_recovering_primary_seastore() {
    recovering_primary_test $1 seastore
}

# rados ls has no option for the filter that the OSD can apply to a listing,
# and neither has the Python binding, but the C library has.
function write_filtered_ls() {
    cat > $1/filtered_ls.py <<'EOF'
"""filtered_ls.py <pool> <xattr> <value>

List the objects of all namespaces that have this value in this xattr, as
rados ls --all does. The OSDs do the filtering.
"""
import ctypes
import struct
import sys
from ctypes import POINTER, byref, c_char_p, c_int, c_size_t, c_void_p


class Item(ctypes.Structure):
    """rados_object_list_item"""
    _fields_ = [("oid_length", c_size_t), ("oid", c_void_p),
                ("nspace_length", c_size_t), ("nspace", c_void_p),
                ("locator_length", c_size_t), ("locator", c_void_p)]


ALL_NAMESPACES = b"\001"
PAGE = 3

lib = ctypes.CDLL("librados.so.2")
lib.rados_create.argtypes = [POINTER(c_void_p), c_char_p]
lib.rados_conf_parse_env.argtypes = [c_void_p, c_char_p]
lib.rados_connect.argtypes = [c_void_p]
lib.rados_shutdown.argtypes = [c_void_p]
lib.rados_shutdown.restype = None
lib.rados_ioctx_create.argtypes = [c_void_p, c_char_p, POINTER(c_void_p)]
lib.rados_ioctx_destroy.argtypes = [c_void_p]
lib.rados_ioctx_destroy.restype = None
lib.rados_ioctx_set_namespace.argtypes = [c_void_p, c_char_p]
lib.rados_ioctx_set_namespace.restype = None
lib.rados_object_list_begin.argtypes = [c_void_p]
lib.rados_object_list_begin.restype = c_void_p
lib.rados_object_list_end.argtypes = [c_void_p]
lib.rados_object_list_end.restype = c_void_p
lib.rados_object_list_is_end.argtypes = [c_void_p, c_void_p]
lib.rados_object_list_is_end.restype = c_int
lib.rados_object_list_cursor_free.argtypes = [c_void_p, c_void_p]
lib.rados_object_list_cursor_free.restype = None
lib.rados_object_list.argtypes = [
    c_void_p, c_void_p, c_void_p, c_size_t, c_char_p, c_size_t,
    POINTER(Item), POINTER(c_void_p)]
lib.rados_object_list.restype = c_int
lib.rados_object_list_free.argtypes = [c_size_t, POINTER(Item)]
lib.rados_object_list_free.restype = None


def check(what, result):
    if result < 0:
        sys.exit("%s: error %d" % (what, result))
    return result


def encode(string):
    return struct.pack("<I", len(string)) + string


pool, xattr, value = (arg.encode() for arg in sys.argv[1:])
# the OSD puts the xattrs of clients behind a "_"
filter_buf = encode(b"plain") + encode(b"_" + xattr) + encode(value)

cluster = c_void_p()
check("rados_create", lib.rados_create(byref(cluster), b"admin"))
check("rados_conf_parse_env", lib.rados_conf_parse_env(cluster, b"CEPH_ARGS"))
check("rados_connect", lib.rados_connect(cluster))
ioctx = c_void_p()
check("rados_ioctx_create", lib.rados_ioctx_create(cluster, pool, byref(ioctx)))
lib.rados_ioctx_set_namespace(ioctx, ALL_NAMESPACES)

cursor = c_void_p(lib.rados_object_list_begin(ioctx))
end = c_void_p(lib.rados_object_list_end(ioctx))
while not lib.rados_object_list_is_end(ioctx, cursor):
    items = (Item * PAGE)()
    count = check("rados_object_list", lib.rados_object_list(
        ioctx, cursor, end, PAGE, filter_buf, len(filter_buf), items,
        byref(cursor)))
    for item in items[:count]:
        nspace = ctypes.string_at(item.nspace, item.nspace_length) \
            if item.nspace_length else b""
        oid = ctypes.string_at(item.oid, item.oid_length)
        sys.stdout.buffer.write(nspace + b"\t" + oid + b"\n")
    lib.rados_object_list_free(PAGE, items)
lib.rados_object_list_cursor_free(ioctx, cursor)
lib.rados_object_list_cursor_free(ioctx, end)
lib.rados_ioctx_destroy(ioctx)
lib.rados_shutdown(cluster)
EOF
}

# filtered_ls <dir> <pool> <xattr> <value>
function filtered_ls() {
    local dir=$1
    shift
    local -a preload=()
    # as bin/ceph does in a build directory
    if grep -q '^WITH_ASAN:BOOL=ON' CMakeCache.txt 2>/dev/null; then
        preload=(LD_PRELOAD=$(sed -n 's/^ASAN_LIBRARY:[A-Z]*=//p' CMakeCache.txt)
                 ASAN_OPTIONS=detect_leaks=0)
    fi
    env "${preload[@]}" timeout 60 python3 $dir/filtered_ls.py "$@"
}

# check_filter <dir> <what>: compare with $dir/green
function check_filter() {
    local dir=$1
    local what=$2
    if ! filtered_ls $dir $POOL colour green > $dir/filtered; then
        echo "WRONG $what: the listing with a filter failed or did not end in 60 seconds"
        return 1
    fi
    check_list $dir "$what" $dir/green cat $dir/filtered
}

# paint <dir> <namespace> <name> [<colour>]: make the object
function paint() {
    local dir=$1
    local nspace=$2
    local name=$3
    local colour=$4
    put_object $dir "$nspace" $name || return 1
    if [ -n "$colour" ]; then
        timeout 60 rados -p $POOL ${nspace:+--namespace="$nspace"} \
            setxattr $name colour $colour || return 1
    fi
    if [ "$colour" = green ]; then
        printf '%s\t%s\n' "$nspace" $name >> $dir/green
    fi
}

function filter_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store 4; then
        echo "SETUP FAILED: this says nothing about listings"
        return 1
    fi
    make_file $dir/data 64
    write_filtered_ls $dir
    local i
    for ((i = 1; i <= 8; i++)); do
        paint $dir '' green$i green || return 1
        paint $dir '' red$i red || return 1
        paint $dir '' none$i || return 1
        paint $dir ns1 green$i green || return 1
    done
    # not the same value
    paint $dir '' greener1 greener || return 1

    local result=0
    if [ "$(timeout 60 rados -p $POOL getxattr green1 colour)" != green ]; then
        echo "SETUP FAILED: the xattr is not there"
        return 1
    fi
    check_filter $dir "filter" || result=1
    check_list $dir "no filter" $dir/names rados -p $POOL ls --all || result=1
    # With one of the OSDs down, the parity shard lists for some of the PGs.
    ceph osd set noout || return 1
    local id
    for id in $OSDS; do
        stop_osd $dir $id || return 1
        check_filter $dir "filter without osd.$id" || result=1
        start_osd $id || return 1
        wait_for_clean || return 1
    done
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_filter_bluestore() {
    filter_test $1 bluestore
}

function TEST_filter_seastore() {
    filter_test $1 seastore
}

main ec-list-objects "$@"
