#!/usr/bin/env bash
# A SeaStore must not be opened by two processes at the same time: not by two
# OSDs, and not by an OSD and crimson-objectstore-tool.
# Run from build/:
#   ../qa/run-standalone.sh crimson/seastore-lock.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7234" # git grep '\<7234\>' : there must be only one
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

function start_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    run_mgr $dir x || return 1
    run_crimson_osd $dir 0 --osd-objectstore=seastore \
        --crimson-reactor-backend=epoll || return 1
    create_pool test 4 4 || return 1
    wait_for_clean || return 1
    echo data > $dir/data
    timeout 60 rados -p test put obj $dir/data || return 1
}

# the OSD is the one that was started as $pid, and serves I/O
function check_osd() {
    local dir=$1
    local pid=$2

    kill -0 $pid || return 1
    timeout 60 rados -p test put obj $dir/data || return 1
    timeout 60 rados -p test get obj $dir/data.out || return 1
    cmp $dir/data $dir/data.out || return 1
    if grep 'Stopping all shards' $dir/osd.0.log; then
        echo "osd.0 crashed"
        return 1
    fi
}

# the tool must refuse to open the store
function expect_tool_locked() {
    local out=$1
    shift

    local rc=0
    timeout 120 crimson-objectstore-tool "$@" > $out 2>&1 || rc=$?
    cat $out
    if [ $rc -ne 1 ] || ! grep -q 'OSD has the store locked' $out; then
        echo "status $rc: crimson-objectstore-tool $@"
        return 1
    fi
}

# Run another OSD process on data directory $osd_data. Its exit status must
# be $expected, and the reason must be the lock.
function expect_osd_locked() {
    local dir=$1
    local osd_data=$2
    local expected=$3
    shift 3

    local crimson_osd=ceph-osd-crimson
    if [ -x ./bin/crimson-osd ]; then
        crimson_osd=./bin/crimson-osd
    fi
    local log=$dir/second-osd.log
    rm -f $log
    local rc=0
    timeout 120 $crimson_osd -i 0 $CEPH_ARGS --osd-data=$osd_data \
        --osd-objectstore=seastore --crimson-reactor-backend=epoll \
        --ms-bind-msgr2=true --ms-bind-msgr1=false \
        --run-dir=$dir --admin-socket=$dir/second-osd.asok \
        --pid-file=$dir/second-osd.pid --log-file=$log "$@" || rc=$?
    if [ $rc -ne $expected ] ||
            ! grep -q 'is locked by another process' $log; then
        tail -50 $log
        echo "status $rc, expected $expected: crimson-osd $@"
        return 1
    fi
}

# kill -9 and restart the OSD: the lock must not outlive the process
function restart_osd() {
    local dir=$1
    local count=$2

    local i
    for i in $(seq $count); do
        # crimson OSDs do not stop on TERM
        kill_daemons $dir KILL osd || return 1
        ceph osd down 0 || return 1
        activate_osd $dir 0 --crimson-reactor-backend=epoll || return 1
    done
    wait_for_clean || return 1
    check_osd $dir $(cat $dir/osd.0.pid) || return 1
}

function TEST_store_in_use() {
    local dir=$1

    start_cluster $dir || return 1
    local pid=$(cat $dir/osd.0.pid)
    local out=$dir/tool.out

    expect_tool_locked $out --data-path $dir/0 --op list-pgs || return 1
    expect_tool_locked $out --data-path $dir/0 --op gc || return 1
    expect_tool_locked $out --data-path $dir/0 --force \
        obj set-attr key $dir/data || return 1

    # these only read the start of the device
    crimson-objectstore-tool --data-path $dir/0 \
        --op dump-superblock > $dir/sb.data || return 1
    crimson-objectstore-tool --dev-path $dir/0/block \
        --op dump-superblock > $dir/sb.dev || return 1
    test -s $dir/sb.data || return 1
    cmp $dir/sb.data $dir/sb.dev || return 1

    expect_osd_locked $dir $dir/0 1 || return 1
    # EWOULDBLOCK, on which ceph-volume tries again
    expect_osd_locked $dir $dir/0 11 --mkfs --osd-uuid $(uuidgen) || return 1

    check_osd $dir $pid || return 1

    kill_daemons $dir KILL osd || return 1
    timeout 120 crimson-objectstore-tool --data-path $dir/0 \
        --op list-pgs > $out || return 1
    test $(wc -l < $out) -ge 4 || return 1

    restart_osd $dir 3 || return 1
}

# One block device with two device nodes, as a host and a container may have.
# Locks on files (flock(), fcntl()) do not help here.
function block_device_with_two_nodes() {
    local dir=$1
    local loop=$2

    local numbers=$(stat -L -c '0x%t 0x%T' $loop)
    local node
    for node in a b; do
        sudo mknod $dir/node.$node b $numbers || return 1
        sudo chown $(id -u) $dir/node.$node || return 1
    done

    mkdir $dir/0 $dir/second || return 1
    ln -s $(realpath $dir)/node.a $dir/0/block || return 1
    start_cluster $dir || return 1
    local pid=$(cat $dir/osd.0.pid)

    local f
    for f in $dir/0/*; do
        if [ $f != $dir/0/block ]; then
            cp $f $dir/second/ || return 1
        fi
    done
    ln -s $(realpath $dir)/node.b $dir/second/block || return 1

    local out=$dir/tool.out
    expect_tool_locked $out --data-path $dir/0 --op list-pgs || return 1
    expect_tool_locked $out --data-path $dir/second --op list-pgs || return 1
    crimson-objectstore-tool --data-path $dir/second \
        --op dump-superblock || return 1
    expect_osd_locked $dir $dir/second 1 || return 1
    expect_osd_locked $dir $dir/second 11 --mkfs --osd-uuid $(uuidgen) || return 1
    check_osd $dir $pid || return 1

    restart_osd $dir 5 || return 1

    kill_daemons $dir KILL osd || return 1
    timeout 120 crimson-objectstore-tool --data-path $dir/second \
        --op list-pgs > $out || return 1
    test $(wc -l < $out) -ge 4 || return 1
}

function TEST_two_nodes_of_one_block_device() {
    local dir=$1

    if ! sudo -n true; then
        echo "SKIPPED: a loop device requires passwordless sudo"
        return 0
    fi

    truncate -s 20G $dir/disk || return 1
    local loop
    loop=$(sudo losetup --find --show --sector-size 4096 $dir/disk) || return 1
    local rc=0
    block_device_with_two_nodes $dir $loop || rc=1
    kill_daemons $dir KILL osd
    sudo losetup --detach $loop || rc=1
    return $rc
}

main seastore-lock "$@"
