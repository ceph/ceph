#!/usr/bin/env bash
# If more shards of an object of an EC pool fail to read than the erasure
# code can make up for, the client must get EIO and every OSD must keep
# running. An OSD that aborts leaves the read to the next primary, which
# aborts too: one bad object then takes down the whole PG.
#
# injectdataerr makes every read of one shard of one object fail, from the
# command on. The other shards and the other objects are not affected.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-read-eio.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7240" # git grep '\<7240\>' : there must be only one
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

# Three crimson OSDs on object store $2, and a k=2 m=1 pool with one PG
function setup_cluster() {
    local dir=$1
    local store=$2

    # The options must be there when the OSD starts: BlueStore gets a copy of
    # the configuration at that time.
    local -a store_args=(--osd-objectstore=$store
                         --bluestore-debug-inject-read-err=true
                         --seastore-debug-inject-read-err=true)
    if [ $store = seastore ]; then
        store_args+=(--seastore-device-size=8G)
    fi
    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        run_crimson_osd $dir $id "${store_args[@]}" \
            --crimson-reactor-backend=epoll --debug-osd=20 || return 1
    done
    # The first 16 KiB of an object are on shard 0, the next on shard 1, and
    # so on. Shard 2 is the parity.
    ceph osd erasure-code-profile set ecprofile k=2 m=1 stripe_unit=16K \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure ecprofile || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1
}

# fail_shards <object> <shard>...: reads of these shards fail from now on
function fail_shards() {
    local name=$1
    shift
    local -a acting=($(get_osds $POOL $name))
    local shard
    for shard in "$@"; do
        local out
        out=$(CEPH_ARGS='' timeout 60 ceph --admin-daemon \
            $(get_asok_path osd.${acting[$shard]}) \
            injectdataerr $POOL $name $shard)
        if [ "$out" != ok ]; then
            echo "SETUP FAILED: injectdataerr for shard $shard of $name: '$out'"
            return 1
        fi
    done
}

# how often a shard of object $2 answered a read with EIO
function shard_errors() {
    cat $1/osd.*.log | grep -c ":::$2:head.* error=5 reading"
}

# expect_data <dir> <object> <file> [<option of rados get>...]
function expect_data() {
    local dir=$1
    local name=$2
    local expected=$3
    shift 3
    rm -f $dir/out
    timeout 60 rados -p $POOL get $name $dir/out "$@"
    local rc=$?
    if [ $rc = 124 ]; then
        echo "WRONG $name $*: no reply to the read after 60 seconds"
        return 1
    elif [ $rc != 0 ]; then
        echo "WRONG $name $*: the read failed, but there are enough good shards"
        return 1
    elif ! cmp $expected $dir/out; then
        echo "WRONG $name $*: wrong data"
        return 1
    fi
}

# expect_eio <dir> <what> <command>...
function expect_eio() {
    local dir=$1
    local what=$2
    shift 2
    timeout 60 "$@" 2> $dir/err
    local rc=$?
    cat $dir/err
    if [ $rc = 124 ]; then
        echo "WRONG $what: no reply after 60 seconds"
        return 1
    elif [ $rc = 0 ]; then
        echo "WRONG $what: no error, but too few shards can be read"
        return 1
    elif ! grep -q '(5) Input/output error' $dir/err; then
        echo "WRONG $what: the error is not EIO"
        return 1
    fi
}

function all_osds_run() {
    local dir=$1
    local result=0
    local id
    for id in $OSDS; do
        if ! kill -0 $(cat $dir/osd.$id.pid); then
            echo "WRONG osd.$id does not run any more"
            result=1
        fi
    done
    if grep -l 'Stopping all shards\|ceph_assert\|Assertion .* failed' $dir/osd.*.log; then
        echo "WRONG an OSD crashed"
        result=1
    fi
    return $result
}

# Nothing may be left behind that makes the PG refuse other work.
function pg_still_works() {
    local dir=$1
    expect_data $dir good $dir/good.in || return 1
    if ! timeout 60 rados -p $POOL put good $dir/data_1.in; then
        echo "WRONG good: cannot write it"
        return 1
    fi
    expect_data $dir good $dir/data_1.in || return 1
}

function read_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about read errors"
        return 1
    fi
    # The names say which shards are going to fail.
    local name
    for name in good data_1 both_data data_and_parity; do
        # 64 KiB: two whole stripes
        dd if=/dev/urandom of=$dir/$name.in bs=1024 count=64 2>/dev/null
        timeout 120 rados -p $POOL put $name $dir/$name.in || return 1
        expect_data $dir $name $dir/$name.in || return 1
        # the last 4 KiB, which are on shard 1
        tail -c 4096 $dir/$name.in > $dir/$name.tail
    done
    fail_shards data_1 1 || return 1
    fail_shards both_data 0 1 || return 1
    fail_shards data_and_parity 0 2 || return 1

    # An error on one shard is no problem. That also shows that the injected
    # errors get where they should.
    expect_data $dir data_1 $dir/data_1.in || return 1
    expect_data $dir data_1 $dir/data_1.tail --offset 61440 -b 8192 || return 1
    if [ $(shard_errors $dir data_1) = 0 ]; then
        echo "SETUP FAILED: no shard returned the injected error"
        return 1
    fi

    local result=0
    for name in both_data data_and_parity; do
        expect_eio $dir "$name, whole object" \
            rados -p $POOL get $name $dir/out || result=1
        # only shard 0 has it
        expect_eio $dir "$name, first 4 KiB" \
            rados -p $POOL get $name $dir/out --offset 0 -b 4096 || result=1
        if [ $(shard_errors $dir $name) = 0 ]; then
            echo "SETUP FAILED: no shard returned the injected error"
            result=1
        fi
        # without its OSDs the PG lets every other read time out
        all_osds_run $dir || return 1
    done
    expect_eio $dir "both_data, last 4 KiB" \
        rados -p $POOL get both_data $dir/out --offset 61440 -b 8192 || result=1
    # the shard with this part is good
    expect_data $dir data_and_parity $dir/data_and_parity.tail \
        --offset 61440 -b 8192 || result=1

    pg_still_works $dir || result=1
    all_osds_run $dir || result=1
    return $result
}

function TEST_read_bluestore() {
    read_test $1 bluestore
}

function TEST_read_seastore() {
    read_test $1 seastore
}

function create_image() {
    env RBD_FORCE_ALLOW_V1=1 CEPH_ARGS="$CEPH_ARGS --rbd-validate-pool=false" \
        rbd create --image-format 1 --size 1 $POOL/$1
}

# TMAPUP reads the object that it changes. The only tool that sends it is rbd:
# an image in the old format is added to rbd_directory that way.
function tmapup_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about read errors"
        return 1
    fi
    local name
    for name in good data_1; do
        dd if=/dev/urandom of=$dir/$name.in bs=1024 count=64 2>/dev/null
    done
    timeout 120 rados -p $POOL put good $dir/good.in || return 1
    # two, so that rbd_directory is read once without an error
    for name in image1 image2; do
        if ! timeout 60 bash -c "$(declare -f create_image); POOL=$POOL; create_image $name"; then
            echo "SETUP FAILED: cannot create an image in the old format"
            return 1
        fi
    done
    if ! grep -q 'PGBackend::tmapup: .*:::rbd_directory:head' $dir/osd.*.log; then
        echo "SETUP FAILED: rbd did not send TMAPUP"
        return 1
    fi

    fail_shards rbd_directory 0 1 2 || return 1
    local result=0
    expect_eio $dir "add an image to rbd_directory" \
        bash -c "$(declare -f create_image); POOL=$POOL; create_image image3" || result=1
    if [ $(shard_errors $dir rbd_directory) = 0 ]; then
        echo "SETUP FAILED: no shard returned the injected error"
        result=1
    fi
    all_osds_run $dir || return 1

    pg_still_works $dir || result=1
    all_osds_run $dir || result=1
    return $result
}

function TEST_tmapup_bluestore() {
    tmapup_test $1 bluestore
}

function TEST_tmapup_seastore() {
    tmapup_test $1 seastore
}

# With fast_read the primary asks all shards, and takes the first answers that are
# enough. A shard that does not have the object must say so: without data and
# without an error, its answer counts as one of them, and there is nothing to
# decode the object from.
#
# Shard 1 has lost the object, and the parity answers last, as its OSD stands
# still.
function fast_read_test() {
    local dir=$1
    local store=$2

    local ORIG_ARGS=$CEPH_ARGS
    CEPH_ARGS+=' --osd_pool_default_ec_fast_read=true '
    setup_cluster $dir $store
    local rc=$?
    CEPH_ARGS=$ORIG_ARGS
    if [ $rc != 0 ]; then
        echo "SETUP FAILED: this says nothing about read errors"
        return 1
    fi
    local name
    for name in good data_1 lost; do
        dd if=/dev/urandom of=$dir/$name.in bs=1024 count=64 2>/dev/null
        timeout 120 rados -p $POOL put $name $dir/$name.in || return 1
    done
    local -a acting=($(get_osds $POOL lost))
    local id=${acting[1]} parity=${acting[2]}
    ceph osd set noout || return 1
    local -a cmd
    mapfile -d '' -t cmd < /proc/$(cat $dir/osd.$id.pid)/cmdline
    kill_daemons $dir KILL osd.$id || return 1
    ceph osd down $id || return 1
    wait_for_osd down $id || return 1
    local tool=ceph-objectstore-tool
    [ $store = seastore ] && tool=crimson-objectstore-tool
    if ! timeout 120 $tool --type $store --data-path $dir/$id --force lost remove; then
        echo "SETUP FAILED: cannot remove shard 1 of the object"
        return 1
    fi
    "${cmd[@]}" &
    wait_for_osd up $id || return 1
    wait_for_clean || return 1

    # a stopped OSD misses its heartbeats
    ceph osd set nodown || return 1
    kill -STOP $(cat $dir/osd.$parity.pid) || return 1
    expect_data $dir lost $dir/lost.in &
    local reader=$!
    # long enough for the answer of shard 1, and less than the read lease
    sleep 4
    kill -CONT $(cat $dir/osd.$parity.pid) || return 1
    local result=0
    wait $reader || result=1
    ceph osd unset nodown || return 1
    if ! grep -q ':::lost:head.* ENOENT reading, fast read' $dir/osd.$id.log; then
        echo "SETUP FAILED: shard 1 was not asked, or it has the object"
        result=1
    fi
    all_osds_run $dir || return 1

    pg_still_works $dir || result=1
    all_osds_run $dir || result=1
    return $result
}

function TEST_fast_read_bluestore() {
    fast_read_test $1 bluestore
}

function TEST_fast_read_seastore() {
    fast_read_test $1 seastore
}

main ec-read-eio "$@"
