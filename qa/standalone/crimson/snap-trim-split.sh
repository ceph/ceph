#!/usr/bin/env bash
# Snap trim after the PGs of a pool were split or merged, on crimson OSDs. Each
# PG has a snap mapper object of its own, which has to follow the clones to the
# other PG: a clone that the snap mapper does not know is never trimmed.
# Also OSDs that stop during a split, or get several splits and merges at once.
# Run from build/:
#   ../qa/run-standalone.sh crimson/snap-trim-split.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7213" # git grep '\<7213\>' : there must be only one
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

POOL=trimpool
OBJECTS=32
# a test can set its own as local variables
OSDS="0 1 2"
STORE=bluestore
REACTORS=1
OSD_ARGS=

# the OSD's command line, as run_crimson_osd built it
declare -A OSD_CMDLINE

# starts the cluster, and creates a pool of type $2 with $3 PGs
function start_cluster() {
    local dir=$1
    local type=$2
    local pg_num=${3:-4}
    local pgp_num=${4:-2}

    # many snapshots and merges, each a proposal
    run_mon $dir a --osd_pool_default_crimson=true \
        --paxos-propose-interval=0.1 || return 1
    run_mgr $dir x || return 1
    # a scrub would repair a snap mapper that lost keys
    ceph osd set noscrub || return 1
    ceph osd set nodeep-scrub || return 1
    local -a store_args=(--osd-objectstore=$STORE)
    if [ $STORE = seastore ]; then
        store_args+=(--seastore-device-size=8G)
    fi
    local id
    for id in $OSDS; do
        run_crimson_osd $dir $id "${store_args[@]}" $OSD_ARGS \
            --crimson_cpu_num=$REACTORS \
            --crimson-reactor-backend=epoll || return 1
    done
    if [ $type = erasure ]; then
        ceph osd erasure-code-profile set ecprofile k=2 m=1 \
            crush-failure-domain=osd || return 1
    fi
    create_test_pool $type $pg_num $pgp_num || return 1
}

function create_test_pool() {
    local type=$1
    local pg_num=$2
    local pgp_num=$3
    local -a type_args=()
    if [ $type = erasure ]; then
        type_args=(erasure ecprofile)
    fi
    # pgp_num is less than pg_num, and so does not follow it. No PG moves to
    # other OSDs then: recovery would give them the keys of the clones.
    create_pool $POOL $pg_num $pgp_num ${type_args[@]} || return 1
    wait_for_clean || return 1
}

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

# starts OSDs again, and waits for each to boot
function start_osds() {
    local -A before
    local id i
    for id in "$@"; do
        before[$id]=$(up_from $id)
        eval "${OSD_CMDLINE[$id]}" '&'
    done
    for id in "$@"; do
        for ((i = 0; i < 90; i++)); do
            [ "$(up_from $id)" != ${before[$id]} ] && break
            sleep 1
        done
        if [ $i = 90 ]; then
            echo "osd.$id did not boot"
            return 1
        fi
    done
}

# writes obj<from>..obj<to> from new files $dir/<prefix><i>
function write_objects() {
    local dir=$1
    local prefix=$2
    local from=$3
    local to=$4
    local i
    for i in $(seq $from $to); do
        head -c $((20000 + i * 1000)) /dev/urandom > $dir/$prefix$i
        timeout 60 rados -p $POOL put obj$i $dir/$prefix$i || return 1
    done
}

# reads all objects back from the head, or from a snapshot
function check_objects() {
    local dir=$1
    local prefix=$2
    local snap=$3
    local i
    for i in $(seq 1 $OBJECTS); do
        timeout 60 rados -p $POOL ${snap:+-s $snap} get obj$i $dir/actual ||
            return 1
        if ! cmp $dir/$prefix$i $dir/actual; then
            echo "obj$i ${snap:+at $snap }differs"
            return 1
        fi
    done
}

# counts the clones of the given objects, or of obj1..obj$OBJECTS: listsnaps
# lines that start with a clone id
function count_clones() {
    [ $# -gt 0 ] || set -- $(seq -f 'obj%g' 1 $OBJECTS)
    local name out n=0
    for name in "$@"; do
        if ! out=$(timeout 60 rados -p $POOL \
                ${LOCATOR:+--object-locator $LOCATOR} listsnaps $name); then
            echo "cannot list the clones of $name" >&2
            return 1
        fi
        n=$((n + $(grep -c '^[0-9]' <<< "$out")))
    done
    echo $n
}

function check_clones() {
    local expected=$1
    shift
    local n
    n=$(count_clones "$@") || return 1
    if [ "$n" != $expected ]; then
        echo "the objects have $n clones, not $expected"
        return 1
    fi
}

# removes snapshot $1, and waits until no clone is left
function remove_snap() {
    ceph osd pool rmsnap $POOL $1 || return 1
    wait_for_trim
}

# waits until the objects have no clones, see count_clones
function wait_for_trim() {
    local try n
    for try in $(seq 1 60); do
        n=$(count_clones "$@") || return 1
        if [ "$n" = 0 ] && ! ceph pg ls-by-pool $POOL | grep -q snaptrim; then
            return 0
        fi
        sleep 2
    done
    ceph pg ls-by-pool $POOL
    echo "$n clones left, or a PG is still trimming"
    return 1
}

# changes pg_num, and waits until the monitor made all the steps to it
function set_pg_num() {
    local pg_num=$1
    local try n
    ceph osd pool set $POOL pg_num $pg_num || return 1
    for try in $(seq 1 150); do
        n=$(ceph osd pool get $POOL pg_num -f json | jq '.pg_num')
        if [ "$n" = $pg_num ]; then
            return 0
        fi
        sleep 2
    done
    ceph osd pool ls detail
    echo "the pool has $n PGs, not $pg_num"
    return 1
}

function check_no_crash() {
    local dir=$1
    local id
    for id in $OSDS; do
        # a fatal signal, a failed assert included, logs "Aborting Got
        # SIG... on shard N - Stopping all shards"
        if grep 'Stopping all shards' $dir/osd.$id.log; then
            echo "osd.$id crashed"
            return 1
        fi
    done
}

# Most of the clones move to a new PG.
function split_test() {
    local dir=$1
    local type=$2

    start_cluster $dir $type || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $OBJECTS || return 1
    check_clones $OBJECTS || return 1

    set_pg_num 16 || return 1
    wait_for_clean || return 1
    check_clones $OBJECTS || return 1
    check_objects $dir old snap1 || return 1

    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

function TEST_replicated_split() {
    split_test $1 replicated
}

function TEST_ec_split() {
    split_test $1 erasure
}

# An OSD that comes back after the split gets several maps at once.
function split_behind_test() {
    local dir=$1
    local type=$2

    start_cluster $dir $type || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $OBJECTS || return 1
    check_clones $OBJECTS || return 1

    # The primary does the trimming, with the keys it has itself. Without a
    # change of the CRUSH map this OSD is primary again when it is back.
    local osd
    osd=$(ceph pg ls-by-pool $POOL -f json | jq '.pg_stats[0].acting_primary')
    kill -STOP $(cat $dir/osd.$osd.pid) || return 1
    ceph osd down $osd || return 1
    wait_for_osd down $osd || return 1
    local result=0
    set_pg_num 16 || result=1
    # more maps after the one with the split
    ceph osd pool set $POOL min_size 2 || result=1
    ceph osd pool mksnap $POOL snap2 || result=1
    kill -CONT $(cat $dir/osd.$osd.pid) || return 1
    [ $result = 0 ] || return 1
    wait_for_osd up $osd || return 1
    wait_for_clean || return 1
    check_clones $OBJECTS || return 1

    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

function TEST_replicated_split_behind() {
    split_behind_test $1 replicated
}

function TEST_ec_split_behind() {
    split_behind_test $1 erasure
}

# Half of the clones are made before the split, and move to the new PGs and
# back. The others are made in the new PGs: only those have their keys.
function merge_test() {
    local dir=$1
    local type=$2

    start_cluster $dir $type || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $((OBJECTS / 2)) || return 1

    set_pg_num 8 || return 1
    wait_for_clean || return 1
    write_objects $dir new $((OBJECTS / 2 + 1)) $OBJECTS || return 1
    check_clones $OBJECTS || return 1

    ceph osd pool set $POOL crimson_allow_pg_merge true || return 1
    set_pg_num 4 || return 1
    wait_for_clean || return 1
    check_clones $OBJECTS || return 1
    check_objects $dir old snap1 || return 1

    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

function TEST_replicated_merge() {
    merge_test $1 replicated
}

function TEST_ec_merge() {
    merge_test $1 erasure
}

# The OSDs load the new PGs from their stores.
function split_restart_test() {
    local dir=$1
    local type=$2

    start_cluster $dir $type || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $OBJECTS || return 1

    set_pg_num 16 || return 1
    wait_for_clean || return 1
    save_command_lines $dir
    ceph osd set noout || return 1
    kill_daemons $dir TERM osd || return 1
    start_osds $OSDS || return 1
    wait_for_clean || return 1
    check_clones $OBJECTS || return 1
    check_objects $dir old snap1 || return 1

    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

function TEST_ec_split_restart() {
    split_restart_test $1 erasure
}

function TEST_replicated_split_restart_seastore() {
    local STORE=seastore
    split_restart_test $1 replicated
}

# Objects bulk1..bulk$BULK have one clone each, which is in $BULK_SNAPS
# snapshots. The snap mapper has a key for each clone and snapshot, so that it
# takes a while to move them.
BULK=1000
BULK_SNAPS=100
# With this set, the objects are in the PG of an object of that name.
LOCATOR=
BULK_SAMPLE=$(seq -f 'bulk%g' 1 25 $BULK)

function put_bulk() {
    seq 1 $BULK | xargs -P 16 -I{} timeout 60 rados -p $POOL \
        ${LOCATOR:+--object-locator $LOCATOR} put bulk{} $1
}

function make_bulk() {
    local dir=$1
    head -c 4096 /dev/urandom > $dir/bulk.old
    head -c 4096 /dev/urandom > $dir/bulk.new
    put_bulk $dir/bulk.old || return 1
    seq 1 $BULK_SNAPS | xargs -P 16 -I{} \
        timeout 60 ceph osd pool mksnap $POOL bulksnap{} || return 1
    put_bulk $dir/bulk.new || return 1
    check_clones $(wc -w <<< "$BULK_SAMPLE") $BULK_SAMPLE || return 1
}

function check_bulk() {
    local dir=$1
    local content=$2
    local snap=$3
    local name
    for name in $BULK_SAMPLE; do
        timeout 60 rados -p $POOL ${snap:+-s $snap} \
            ${LOCATOR:+--object-locator $LOCATOR} get $name $dir/actual ||
            return 1
        if ! cmp $dir/bulk.$content $dir/actual; then
            echo "$name ${snap:+at $snap }differs"
            return 1
        fi
    done
}

# checks the clones, removes all snapshots, and waits until no clone is left
function check_and_trim_bulk() {
    local dir=$1
    check_clones $(wc -w <<< "$BULK_SAMPLE") $BULK_SAMPLE || return 1
    check_bulk $dir old bulksnap1 || return 1
    seq 1 $BULK_SNAPS | xargs -P 16 -I{} \
        timeout 60 ceph osd pool rmsnap $POOL bulksnap{} || return 1
    wait_for_trim $BULK_SAMPLE || return 1
    check_bulk $dir new || return 1
}

# waits until osd.$2 logs a line that matches $4, and $5 seconds later sends
# the OSD signal $3
function signal_on_log() {
    local dir=$1
    local osd=$2
    local signal=$3
    local pattern=$4
    local delay=$5
    local pid=$(cat $dir/osd.$osd.pid)
    if ! timeout 120 grep -q -m 1 "$pattern" \
            < <(tail -n 0 -F --pid=$pid $dir/osd.$osd.log); then
        echo "osd.$osd did not log '$pattern'"
        return 1
    fi
    sleep $delay
    kill -$signal $pid
}

# whether osd.$2 stopped after the split of a PG of the pool began, and before
# it was committed
function stopped_in_split() {
    local dir=$1
    local osd=$2
    local pool
    pool=$(ceph osd pool ls detail -f json |
        jq ".[] | select(.pool_name == \"$POOL\") | .pool_id") || return 1
    awk -v pool="$pool." '
        /PGAdvanceMap::split_pg: PGAdvanceMap\(pg=/ {
            pg = $0
            sub(/.*PGAdvanceMap\(pg=/, "", pg)
            sub(/ .*/, "", pg)
            if (index(pg, pool) != 1)
                next
            if (/: start/)
                splitting[pg] = 1
            else if (/: split committed/)
                delete splitting[pg]
        }
        END {
            n = 0
            for (pg in splitting) {
                print "stopped during the split of", pg
                n++
            }
            exit n == 0
        }' $dir/osd.$osd.log
}

# Splits the PGs and stops the OSDs, see split_stop_test
function split_and_stop() {
    local dir=$1
    local signal=$2
    shift 2

    local -a pids=() waiting=()
    local id
    for id in $OSDS; do
        pids[$id]=$(cat $dir/osd.$id.pid)
        signal_on_log $dir $id $signal "$1" $2 &
        waiting+=($!)
        shift 2
    done
    # let them open the logs
    sleep 1
    ceph osd pool set $POOL pg_num 16 || return 1
    local result=0
    local job
    for job in ${waiting[@]}; do
        wait $job || result=1
    done
    [ $result = 0 ] || return 1
    local i
    for id in $OSDS; do
        for ((i = 0; i < 60; i++)); do
            kill -0 ${pids[$id]} 2> /dev/null || break
            sleep 1
        done
        if [ $i = 60 ]; then
            echo "osd.$id does not stop"
            return 1
        fi
    done
}

# Splits the PGs, and stops each OSD at another moment of the split: signal $3
# for osd.0, osd.1 and osd.2, each with a pattern for the log and a delay in
# the arguments that follow. An OSD has done a split in full or not at all: it
# must start again, and do what is left. The moment for osd.0 has to be before
# its split is committed. If the split was faster, try again with more keys.
function split_stop_test() {
    local dir=$1
    local type=$2
    local signal=$3
    shift 3
    # the shutdown does not wait for the monitor to mark the OSD down
    local OSD_ARGS="--debug-osd=10 --osd-mon-shutdown-timeout=0"
    local BULK_SNAPS=$BULK_SNAPS

    start_cluster $dir $type 2 1 || return 1
    save_command_lines $dir
    ceph osd set noout || return 1

    local try
    for try in 1 2 3; do
        make_bulk $dir || return 1
        split_and_stop $dir $signal "$@" || return 1
        local hit=no
        stopped_in_split $dir 0 && hit=yes

        start_osds $OSDS || return 1
        set_pg_num 16 || return 1
        wait_for_clean || return 1
        [ $hit = yes ] && break
        if [ $try = 3 ]; then
            echo "SETUP FAILED: osd.0 never got SIG$signal during a split"
            return 1
        fi
        echo "osd.0 did not get SIG$signal during a split, trying more keys"
        BULK_SNAPS=$((BULK_SNAPS * 2))
        delete_pool $POOL || return 1
        create_test_pool $type 2 1 || return 1
    done

    check_and_trim_bulk $dir || return 1
    check_no_crash $dir || return 1
}

# while the keys move, when they have been moved, and when the first child runs
function split_kill_test() {
    split_stop_test $1 $2 KILL \
        'PGAdvanceMap::split_pg: .*: start' 0.1 \
        'moved [0-9]* snap mapper entries' 0 \
        'PGAdvanceMap::start new pg' 0
}

function TEST_ec_split_kill() {
    split_kill_test $1 erasure
}

function TEST_replicated_split_kill_seastore() {
    local STORE=seastore
    split_kill_test $1 replicated
}

function TEST_replicated_split_term() {
    split_stop_test $1 replicated TERM \
        'PGAdvanceMap::split_pg: .*: start' 0 \
        'PGAdvanceMap::split_pg: .*: start' 0.05 \
        'PGAdvanceMap::split_pg: .*: start' 0.2
}

# Sets pg_num to each of the values from $2 on while one OSD is down. It is out,
# too: PGs merge only when they are clean. When it is back, each of its PGs goes
# through all of the maps in one operation.
function change_pg_num_behind() {
    local dir=$1
    shift

    # pgp_num is 1, so all PGs are on the same OSDs
    local osd
    osd=$(ceph pg ls-by-pool $POOL -f json | jq '.pg_stats[0].acting_primary')
    save_command_lines $dir
    kill_daemons $dir TERM osd.$osd || return 1
    wait_for_osd down $osd || return 1
    ceph osd out $osd || return 1
    wait_for_clean || return 1

    ceph osd pool set $POOL crimson_allow_pg_merge true || return 1
    local pg_num
    for pg_num in "$@"; do
        set_pg_num $pg_num || return 1
        wait_for_clean || return 1
    done

    start_osds $osd || return 1
    ceph osd in $osd || return 1
    wait_for_clean || return 1
}

# A PG waits at the merge for the PGs that were split from it.
function TEST_replicated_split_merge_behind() {
    local dir=$1
    local OSDS="0 1 2 3"

    start_cluster $dir replicated 4 1 || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $OBJECTS || return 1

    change_pg_num_behind $dir 8 4 || return 1
    check_clones $OBJECTS || return 1
    check_objects $dir old snap1 || return 1

    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

# The PGs that were merged away are created anew by the split.
function TEST_ec_merge_split_behind() {
    local dir=$1
    local OSDS="0 1 2 3"

    start_cluster $dir erasure 8 1 || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $OBJECTS || return 1

    change_pg_num_behind $dir 4 8 || return 1
    check_clones $OBJECTS || return 1
    check_objects $dir old snap1 || return 1

    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

# The PGs merge one by one, and PG 0 takes in PG 8, then PG 4, then PG 2. All
# objects are in PG 12, which merges into PG 4 first. So PG 4 has many keys to
# copy, and PG 2 is likely to be ready for PG 0 before PG 4 is. The PGs of the
# new pool are on both reactors, so that some merges are between the two.
function TEST_replicated_merges_behind() {
    local dir=$1
    local OSDS="0 1 2 3"
    local REACTORS=2

    start_cluster $dir replicated 13 1 || return 1
    local LOCATOR= i
    for i in $(seq 1 200); do
        if [[ $(ceph osd map $POOL key$i -f json | jq -r '.pgid') == *.c ]]; then
            LOCATOR=key$i
            break
        fi
    done
    [ -n "$LOCATOR" ] || return 1
    make_bulk $dir || return 1

    change_pg_num_behind $dir 2 || return 1
    check_and_trim_bulk $dir || return 1
    check_no_crash $dir || return 1
}

main snap-trim-split "$@"
