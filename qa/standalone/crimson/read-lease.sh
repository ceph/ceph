#!/usr/bin/env bash
# An OSD that is cut off from the cluster must not answer reads once the others
# may have gone on without it: a client would get old data after a newer write
# was completed.
#
# The OSD is stopped with SIGSTOP. For the others it is down, and a new write
# completes without it. Clients that do not know the new map send their reads
# to the stopped OSD, where they wait in the sockets. When it goes on, it finds
# them together with the news.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/read-lease.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7254" # git grep '\<7254\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=leasepool
CLIENTS=10

# setup_cluster <dir> <replicated or erasure>: one PG on three OSDs. Each OSD
# is on a host of its own, so that a client can choose the OSD it reads from.
function setup_cluster() {
    local dir=$1
    local type=$2

    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_size=3 || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_store_osd $dir $id --debug-osd=20 || return 1
        ceph osd crush add-bucket h$id host || return 1
        ceph osd crush move h$id root=default || return 1
        ceph osd crush set osd.$id 1.0 root=default host=h$id || return 1
    done
    if [ $type = erasure ]; then
        ceph osd erasure-code-profile set ecprofile k=2 m=1 \
            crush-failure-domain=osd || return 1
        create_pool $POOL 1 1 erasure ecprofile || return 1
        ceph osd pool set $POOL allow_ec_overwrites true || return 1
    else
        create_pool $POOL 1 1 replicated || return 1
    fi
    ceph osd pool set $POOL min_size 2 || return 1
    ceph osd set noout || return 1
    wait_for_clean || return 1
}

# 4 KiB: in an EC pool, the primary has them all
function make_file() {
    dd if=/dev/urandom of=$1 bs=1024 count=4 2>/dev/null
}

# <pool> <object> <directory> <host>
#
# Each client reads the object, which has the content of old, and creates
# ready. When go appears, each reads it once more, which must return the
# content of new. The clients are idle in between, so they do not get a new
# map. If a host is given, they read from the OSD there.
function read_client() {
    cat > $1 <<'EOF'
import os
import sys
import time
import rados

pool, obj, directory, host, count = sys.argv[1:]


def path(name):
    return os.path.join(directory, name)


def content(name):
    with open(path(name), 'rb') as f:
        return f.read()


def create(name):
    with open(path(name), 'w'):
        pass


old, new = content('old'), content('new')
clusters = []
ioctxs = []
for i in range(int(count)):
    cluster = rados.Rados(conffile='')
    cluster.conf_parse_env()
    # else a client asks for a new map when it was idle for two ticks
    cluster.conf_set('objecter_tick_interval', '60')
    if host:
        cluster.conf_set('crush_location', f'host={host}')
        cluster.conf_set('rados_replica_read_policy', 'localize')
    cluster.connect()
    ioctx = cluster.open_ioctx(pool)
    if ioctx.read(obj, len(old)) != old:
        sys.exit('SETUP FAILED: the first read did not return the old data')
    clusters.append(cluster)
    ioctxs.append(ioctx)
create('ready')
while not os.path.exists(path('go')):
    time.sleep(0.1)

results = []
reads = [ioctx.aio_read(obj, len(old), 0,
                        lambda _, data: results.append(data))
         for ioctx in ioctxs]
create('sent')
for read in reads:
    read.wait_for_complete_and_cb()
stale = results.count(old)
print(f'{len(results)} reads: {results.count(new)} new, {stale} old')
if stale:
    print('WRONG a read returned old data after a newer write was completed')
sys.exit(results.count(new) != len(reads))
EOF
}

# wait_for_file <file> <seconds>
function wait_for_file() {
    local i
    for ((i = 0; i < $2 * 5; i++)); do
        [ -e $1 ] && return 0
        sleep 0.2
    done
    return 1
}

# how often osd.$2 did not serve a read of object $3 because of the lease
function held_back() {
    grep 'wait_for_readable: .* waiting$\|the read lease has run out' \
        $1/osd.$2.log | grep -c ":::$3:head"
}

# how often osd.$2, a replica, served a read of object $3
function served_by_replica() {
    grep 'serving replica read on oid' $1/osd.$2.log | grep -c ":::$3:head"
}

# A replica takes reads once it knows the clock of the primary, has a lease,
# and has heard that the last write is complete.
function wait_for_replica_reads() {
    local dir=$1
    local replica=$2
    local obj=$3
    local i
    for ((i = 0; i < 60; i++)); do
        timeout 60 rados -p $POOL --rados_replica_read_policy=localize \
            --crush_location=host=h$replica get $obj $dir/out || return 1
        [ $(served_by_replica $dir $replica $obj) -gt 0 ] && return 0
        sleep 1
    done
    echo "WRONG osd.$replica does not serve reads, but nothing is wrong with it"
    return 1
}

# stale_read_test <dir> <replicated or erasure> <position in the acting set>
function stale_read_test() {
    local dir=$1
    local type=$2
    local position=$3

    if ! setup_cluster $dir $type; then
        echo "SETUP FAILED: this says nothing about read leases"
        return 1
    fi
    read_client $dir/client.py

    # The OSD may learn that it is down before it gets to the reads. Then the
    # round says nothing.
    local round
    for round in 1 2 3 4 5; do
        local obj=obj$round
        local work=$dir/round$round
        mkdir $work || return 1
        make_file $work/old
        make_file $work/new
        timeout 60 rados -p $POOL put $obj $work/old || return 1
        local i
        for i in 1 2 3; do
            timeout 60 rados -p $POOL put other $work/old || return 1
        done

        local -a acting=($(get_osds $POOL $obj))
        local victim=${acting[$position]}
        local host=
        if [ $position != 0 ]; then
            host=h$victim
            wait_for_replica_reads $dir $victim $obj || return 1
        fi
        timeout 240 python3 $dir/client.py $POOL $obj $work "$host" $CLIENTS \
            > $work/client.out 2>&1 &
        local client=$!
        if ! wait_for_file $work/ready 60; then
            cat $work/client.out
            echo "SETUP FAILED: the clients cannot read"
            return 1
        fi

        kill -STOP $(cat $dir/osd.$victim.pid) || return 1
        ceph osd down $victim || return 1
        # this has to wait until the lease of the stopped OSD is over
        if ! timeout 120 rados -p $POOL put $obj $work/new; then
            echo "WRONG cannot write without the stopped OSD"
            return 1
        fi
        touch $work/go
        if ! wait_for_file $work/sent 60; then
            echo "SETUP FAILED: the clients did not send their reads"
            return 1
        fi
        sleep 1
        kill -CONT $(cat $dir/osd.$victim.pid) || return 1

        wait $client
        local rc=$?
        cat $work/client.out
        if [ $rc != 0 ]; then
            echo "WRONG round $round: a read failed, or did not return the new data"
            return 1
        fi
        wait_for_osd up $victim || return 1
        wait_for_clean || return 1
        if grep 'Stopping all shards' $dir/osd.*.log; then
            echo "WRONG an OSD crashed"
            return 1
        fi
        [ $(held_back $dir $victim $obj) -gt 0 ] && return 0
        echo "round $round: osd.$victim got no read before the new map"
    done
    echo "SETUP FAILED: this says nothing about read leases"
    return 1
}

function TEST_stale_read_primary_replicated() {
    stale_read_test $1 replicated 0
}

function TEST_stale_read_primary_erasure() {
    stale_read_test $1 erasure 0
}

function TEST_stale_read_replica() {
    stale_read_test $1 replicated 1
}

# The primary alone goes on. It cannot know whether the others are gone, or
# have a new primary. So it must not answer, until it hears from them again.
function lapsed_lease_test() {
    local dir=$1
    local type=$2

    if ! setup_cluster $dir $type; then
        echo "SETUP FAILED: this says nothing about read leases"
        return 1
    fi
    make_file $dir/data
    timeout 60 rados -p $POOL put obj $dir/data || return 1
    local pgid=$(get_pg $POOL obj)
    local -a acting=($(get_osds $POOL obj))
    ceph osd set nodown || return 1
    kill -STOP $(cat $dir/osd.${acting[1]}.pid) \
        $(cat $dir/osd.${acting[2]}.pid) || return 1
    # a lease is for 16 seconds
    sleep 18

    timeout 120 rados -p $POOL get obj $dir/out &
    local client=$!
    sleep 5
    local result=0
    if ! kill -0 $client; then
        echo "WRONG the primary answered a read without a lease"
        result=1
    fi
    local state=$(timeout 60 ceph pg $pgid query | jq -r .state)
    if [[ $state != *laggy* ]]; then
        echo "WRONG the state of the PG is $state, not laggy"
        result=1
    fi

    kill -CONT $(cat $dir/osd.${acting[1]}.pid) \
        $(cat $dir/osd.${acting[2]}.pid) || return 1
    if ! wait $client; then
        echo "WRONG the read failed after the lease was renewed"
        result=1
    elif ! cmp $dir/data $dir/out; then
        echo "WRONG data"
        result=1
    fi
    if grep 'Stopping all shards' $dir/osd.*.log; then
        echo "WRONG an OSD crashed"
        result=1
    fi
    return $result
}

function TEST_lapsed_lease_replicated() {
    lapsed_lease_test $1 replicated
}

function TEST_lapsed_lease_erasure() {
    lapsed_lease_test $1 erasure
}

# An OSD that is stopped in an orderly way tells the monitor that it is dead.
# Then nobody has to wait until its lease is over, here for minutes.
function TEST_stopped_primary() {
    local dir=$1

    if ! setup_cluster $dir replicated \
            --osd_pool_default_read_lease_ratio=10; then
        echo "SETUP FAILED: this says nothing about read leases"
        return 1
    fi
    make_file $dir/data
    timeout 60 rados -p $POOL put obj $dir/data || return 1
    local -a acting=($(get_osds $POOL obj))
    kill_daemons $dir TERM osd.${acting[0]} || return 1
    wait_for_osd down ${acting[0]} || return 1
    if ! timeout 60 rados -p $POOL get obj $dir/out; then
        echo "WRONG no read after osd.${acting[0]} was stopped"
        ceph pg dump pgs
        return 1
    fi
    cmp $dir/data $dir/out || return 1
}

main read-lease "$@"
