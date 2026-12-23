#!/usr/bin/env bash
# An EC pool over two zones, on crimson OSDs. Each zone has a copy of all
# shards: with k=2 m=1, shards 0-2 are in one zone and 3-5 in the other. A lot
# of the code knows a shard by its number within its zone, and has to convert
# the numbers of the second zone. These tests need shard 4, the second zone's
# copy of data shard 1. Such a shard does not take part in each write.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-two-zones.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON_A="127.0.0.1:7391" # git grep '\<7391\>' : there must be only one
    export CEPH_MON_B="127.0.0.1:7392" # git grep '\<7392\>' : there must be only one
    export CEPH_MON_C="127.0.0.1:7393" # git grep '\<7393\>' : there must be only one
    export CEPH_MON="$CEPH_MON_A,$CEPH_MON_B,$CEPH_MON_C"
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=ecz
CHUNK=4096

# setup_cluster <dir> <fast_read> [<OSD option>...]
#
# osd.0-2 and mon.a in one zone, osd.3-5 and mon.b in the other, mon.c is the
# tiebreaker. The pool has one PG.
function setup_cluster() {
    local dir=$1
    local fast_read=$2
    shift 2

    local mon_args="--osd_pool_default_crimson=true --osd_pool_default_ec_fast_read=$fast_read"
    run_mon $dir a --public-addr $CEPH_MON_A $mon_args || return 1
    run_mon $dir b --public-addr $CEPH_MON_B $mon_args || return 1
    run_mon $dir c --public-addr $CEPH_MON_C $mon_args || return 1
    wait_for_quorum 300 3 || return 1
    run_mgr $dir x || return 1
    ceph config set global osd_crush_update_on_start false || return 1
    local osd
    for osd in $(seq 0 5); do
        run_store_osd $dir $osd --debug-osd=20 "$@" || return 1
    done
    ceph mon set_location a datacenter=zone1 || return 1
    ceph mon set_location b datacenter=zone2 || return 1
    ceph mon set_location c datacenter=zone3 || return 1
    for osd in $(seq 0 5); do
        ceph osd crush add osd.$osd 1.0 root=default \
            datacenter=zone$((osd / 3 + 1)) || return 1
    done
    ceph osd erasure-code-profile set ecz_profile plugin=isa k=2 m=1 \
        crush-failure-domain=osd stripe_unit=$CHUNK || return 1
    ceph osd pool create $POOL 1 1 erasure ecz_profile --num_zones 2 || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    wait_for_clean || return 1
}

# osd_of_shard <shard>. The PG knows its OSDs in the order of the shards, and
# the osdmap can have them in another order.
function osd_of_shard() {
    local shard=$1
    timeout 60 ceph pg $(get_pg $POOL obj) query | jq ".acting[$shard]"
}

# kill_osds <dir> <osd>...
function kill_osds() {
    local dir=$1
    shift
    local osd
    for osd in "$@"; do
        kill_daemons $dir KILL osd.$osd || return 1
    done
    ceph osd down "$@" || return 1
}

# The zone of shard 0 is gone, and its monitor with it. The shards 3-5 of the
# other zone have to do all the work.
function lose_first_zone() {
    local dir=$1
    local first=$(osd_of_shard 0)
    if [ $first -lt 3 ]; then
        kill_daemons $dir KILL mon.a || return 1
        kill_osds $dir 0 1 2 || return 1
    else
        kill_daemons $dir KILL mon.b || return 1
        kill_osds $dir 3 4 5 || return 1
    fi
    local i
    for ((i = 0; i < 120; i++)); do
        ceph osd dump -f json |
            jq -e '.stretch_mode.degraded_stretch_mode == 1' > /dev/null && break
        sleep 1
    done
    if [ $i = 120 ]; then
        echo "SETUP FAILED: the cluster is not in degraded stretch mode"
        ceph osd dump -f json | jq .stretch_mode
        return 1
    fi
    for ((i = 0; i < 120; i++)); do
        timeout 60 ceph pg $(get_pg $POOL obj) query |
            jq -e '.state | startswith("active")' > /dev/null && return 0
        sleep 1
    done
    echo "WRONG: the PG is not active in the second zone"
    timeout 60 ceph pg $(get_pg $POOL obj) query
    return 1
}

function make_file() {
    dd if=/dev/urandom of=$1 bs=$CHUNK count=$2 2>/dev/null
}

# write_chunk <dir> <object> <chunk>: overwrite this chunk of the object. The
# even ones are in shard 0, the odd ones in shard 1. Not chunk 0: rados put
# replaces the whole object then.
function write_chunk() {
    local dir=$1
    local oid=$2
    local chunk=$3
    make_file $dir/chunk 1
    timeout 120 rados -p $POOL put $oid $dir/chunk --offset $((chunk * CHUNK)) || return 1
    dd if=$dir/chunk of=$dir/$oid.data bs=$CHUNK seek=$chunk conv=notrunc 2>/dev/null
}

function put_objects() {
    local dir=$1
    local chunks=$2
    shift 2
    local oid
    for oid in "$@"; do
        make_file $dir/$oid.data $chunks
        timeout 120 rados -p $POOL put $oid $dir/$oid.data || return 1
    done
}

function check_objects() {
    local dir=$1
    local result=0
    local file oid
    for file in $dir/*.data; do
        oid=$(basename $file .data)
        rm -f $dir/got
        if ! timeout 120 rados -p $POOL get $oid $dir/got; then
            echo "WRONG $oid: cannot read it"
            result=1
        elif ! cmp $file $dir/got; then
            echo "WRONG $oid: not the right data"
            result=1
        fi
    done
    return $result
}

function no_osd_crashed() {
    local dir=$1
    if grep -l 'Stopping all shards\|ceph_assert\|Assertion .* failed' $dir/osd.*.log; then
        echo "WRONG: an OSD crashed"
        return 1
    fi
}

# without_shard_4 <dir> <command>...: run the command while the OSD of shard 4
# is down, start the OSD again, and wait until the PG is clean
function without_shard_4() {
    local dir=$1
    shift
    local target=$(osd_of_shard 4)
    echo "shard 4 is on osd.$target"
    local -a cmd
    mapfile -d '' -t cmd < /proc/$(cat $dir/osd.$target.pid)/cmdline
    ceph osd set noout || return 1
    kill_osds $dir $target || return 1
    wait_for_peered || return 1
    "$@" || return 1
    "${cmd[@]}" &
    wait_for_osd up $target || return 1
    wait_for_clean || return 1
    ceph osd unset noout || return 1
}

UPDATED=$(seq -f updated%g 1 10)
UNTOUCHED=$(seq -f untouched%g 1 10)

function write_to_both_data_shards() {
    local dir=$1
    local oid
    for oid in $UPDATED; do
        write_chunk $dir $oid 3 || return 1
    done
    for oid in $UNTOUCHED; do
        write_chunk $dir $oid 2 || return 1
    done
}

# Shard 4 was down for some writes to it. The primary counts the writes that a
# shard has no part in, and takes them as done there. If it counts these, the
# shard keeps the old data, and nobody notices before the first zone is gone.
function TEST_second_zone_shard_missed_writes() {
    local dir=$1

    setup_cluster $dir false || return 1
    put_objects $dir 4 $UPDATED $UNTOUCHED || return 1
    without_shard_4 $dir write_to_both_data_shards $dir || return 1
    lose_first_zone $dir || return 1
    local result=0
    check_objects $dir || result=1
    no_osd_crashed $dir || result=1
    return $result
}

# so many that the log does not go back to the last write that shard 4 had
function put_new_objects() {
    local dir=$1
    put_objects $dir 4 $(seq -f new%g 1 10) || return 1
}

# Backfill of shard 4. All objects had a write in which that shard had no part,
# so its version of them is older than that of the object. That is the right
# one, and it has to be left alone.
function TEST_backfill_leaves_second_zone_shard_alone() {
    local dir=$1

    setup_cluster $dir false $SHORT_PG_LOG || return 1
    put_objects $dir 4 $UNTOUCHED || return 1
    local oid
    for oid in $UNTOUCHED; do
        write_chunk $dir $oid 2 || return 1
    done
    # so that none of the writes above is in the log
    put_objects $dir 4 $(seq -f other%g 1 5) || return 1
    without_shard_4 $dir put_new_objects $dir || return 1
    if ! grep -q 'enter .*BackfillState::PrimaryScanning' $dir/osd.*.log; then
        echo "SETUP FAILED: there was no backfill"
        return 1
    fi
    local push='PGRecovery::enqueue_push: obj='
    if ! grep -h -- "$push" $dir/osd.*.log | grep -q ':new[0-9]*:head'; then
        echo "SETUP FAILED: the backfill has not pushed what the shard missed"
        return 1
    fi
    local result=0
    if grep -h -- "$push" $dir/osd.*.log | grep ':untouched[0-9]*:head'; then
        echo "WRONG: the backfill has pushed objects that shard 4 had already"
        result=1
    fi
    lose_first_zone $dir || return 1
    check_objects $dir || result=1
    no_osd_crashed $dir || result=1
    return $result
}

# read_without_answer <dir> <osd>: read the objects while the OSD does not
# answer. The primary can serve reads only until its lease ends, so all of them
# are sent at once.
function read_without_answer() {
    local dir=$1
    local osd=$2
    local result=0
    local -A clients=()
    local file oid
    kill -STOP $(cat $dir/osd.$osd.pid) || return 1
    for file in $dir/*.data; do
        oid=$(basename $file .data)
        timeout 20 rados -p $POOL get $oid $dir/$oid.got &
        clients[$oid]=$!
    done
    for oid in ${!clients[@]}; do
        wait ${clients[$oid]}
        case $? in
            0)
                if ! cmp $dir/$oid.data $dir/$oid.got; then
                    echo "WRONG $oid: not the right data"
                    result=1
                fi
                ;;
            124)
                echo "SETUP FAILED: the read of $oid waits for osd.$osd"
                result=1
                ;;
            *)
                echo "WRONG $oid: cannot read it"
                result=1
                ;;
        esac
    done
    kill -CONT $(cat $dir/osd.$osd.pid)
    return $result
}

# A fast read asks all shards, and is done with the first two. The objects end
# in shard 0, so the rest of the last stripe in shard 1 are zeros that nobody
# has to read. If the primary takes these for an answer of shard 4, which has
# not answered, it has two of three shards and nothing to decode shard 1 from.
function TEST_fast_read_without_second_zone_shard() {
    local dir=$1

    setup_cluster $dir true || return 1
    put_objects $dir 3 $(seq -f short%g 1 10) || return 1
    local target=$(osd_of_shard 4)
    lose_first_zone $dir || return 1
    check_objects $dir || return 1
    # the stopped OSD misses its heartbeats
    ceph osd set nodown || return 1
    local result=0
    read_without_answer $dir $target || result=1
    ceph osd unset nodown || return 1
    no_osd_crashed $dir || result=1
    return $result
}

main ec-two-zones "$@"
