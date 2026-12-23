#!/usr/bin/env bash
# Functions for the tests that split and merge the PGs of crimson OSDs:
# snap-trim-split.sh, pg-split-stop.sh and pg-merge.sh. ec-shared-osd.sh and
# objectstore-tool.sh use some of them, too.

POOL=trimpool
OBJECTS=32
# a test can set its own as local variables
OSDS="0 1 2"
STORE=bluestore
# each reactor gets a part, and its journal alone takes 5 GiB
SEASTORE_SIZE=${SEASTORE_SIZE:-16G}
REACTORS=1
# for the OSDs that have another number of them
declare -A OSD_REACTORS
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
    # The balancer would move PGs that are all on the same OSDs, once a minute.
    # The mgr does not know its options yet, therefore --force.
    ceph config set mgr mgr/balancer/active false --force || return 1
    # the mgr changes pg_num step by step, and each step waits for the stats
    run_mgr $dir x --mgr_stats_period=1 || return 1
    # a scrub would repair a snap mapper that lost keys
    ceph osd set noscrub || return 1
    ceph osd set nodeep-scrub || return 1
    # lets the mgr change pgp_num in one step, see create_test_pool
    ceph config set mgr mgr_debug_aggressive_pg_num_changes true || return 1
    local id
    for id in $OSDS; do
        create_osd $dir $id || return 1
    done
    create_test_pool $type $pg_num $pgp_num || return 1
}

function create_osd() {
    local dir=$1
    local id=$2
    local -a store_args=(--osd-objectstore=$STORE)
    if [ $STORE = seastore ]; then
        store_args+=(--seastore-device-size=$SEASTORE_SIZE)
    fi
    run_crimson_osd $dir $id "${store_args[@]}" $OSD_ARGS \
        --crimson_cpu_num=${OSD_REACTORS[$id]:-$REACTORS} \
        --crimson-reactor-backend=epoll || return 1
}

function create_test_pool() {
    local type=$1
    local pg_num=$2
    local pgp_num=$3
    local -a type_args=()
    if [ $type = erasure ]; then
        # each time: the profile is removed with the last pool that uses it
        ceph osd erasure-code-profile set ecprofile k=2 m=1 \
            crush-failure-domain=osd || return 1
        type_args=(erasure ecprofile)
    fi
    # pgp_num is less than pg_num, and so does not follow it. No PG moves to
    # other OSDs then: recovery would give them the keys of the clones.
    #
    # A new pool has pg_num as its pgp_num at first, and then the mgr lowers it.
    # The monitor only lets it do that in a pool whose PGs can merge.
    create_pool $POOL $pg_num $pgp_num ${type_args[@]} || return 1
    ceph osd pool set $POOL crimson_allow_pg_merge true || return 1
    local try now placements
    for try in $(seq 1 60); do
        wait_for_clean || return 1
        now=$(ceph osd pool get $POOL pgp_num -f json | jq '.pgp_num')
        # what the PGs report can be older than that
        placements=$(ceph pg ls-by-pool $POOL -f json |
            jq '[.pg_stats[].acting] | unique | length')
        if [ "$now" = $pgp_num ] && [ "$placements" -le $pgp_num ]; then
            ceph osd pool set $POOL crimson_allow_pg_merge false || return 1
            return 0
        fi
        sleep 2
    done
    ceph pg ls-by-pool $POOL
    echo "pgp_num is $now, not $pgp_num, or the PGs are on $placements sets of OSDs"
    return 1
}

function get_pool_id() {
    ceph osd pool ls detail -f json |
        jq ".[] | select(.pool_name == \"$POOL\") | .pool_id"
}

# the primary of all PGs, if pgp_num is 1
function get_pool_primary() {
    ceph pg ls-by-pool $POOL -f json | jq '.pg_stats[0].acting_primary'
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

# Has the OSD booted since it was up from epoch $2? An empty epoch does not
# tell: the command has failed.
function has_booted() {
    local now=$(up_from $1)
    [ -n "$now" ] && [ -n "$2" ] && [ "$now" != "$2" ]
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
            has_booted $id ${before[$id]} && break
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

# Objects bulk1..bulk$BULK have one clone each, which is in $BULK_SNAPS
# snapshots. The snap mapper has a key for each clone and snapshot, so that it
# takes a while to move them.
BULK=1000
BULK_SNAPS=100
# With this set, the objects are in the PG of an object of that name.
LOCATOR=
BULK_SAMPLE=$(seq -f 'bulk%g' 1 25 $BULK)

# an object name for LOCATOR: the objects are then in PG $1, in hex
function find_locator() {
    local i
    for i in $(seq 1 200); do
        if [[ $(ceph osd map $POOL key$i -f json | jq -r '.pgid') == *.$1 ]]; then
            echo key$i
            return 0
        fi
    done
    echo "no key in PG $1" >&2
    return 1
}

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

# writes $1 small objects, each with content of its own. With --reuse-bench,
# writes the same to the same objects again.
function write_many() {
    local objects=$1
    shift
    timeout 7200 rados -p $POOL bench 7200 write -b 4096 -t 64 \
        --max-objects $objects --run-name many --no-cleanup "$@" \
        > $dir/bench.out
}

# checks that the $1 objects are there, and their content
function check_many() {
    local n
    n=$(timeout 600 rados -p $POOL ls | grep -c '^benchmark_data_') || return 1
    if [ "$n" != $1 ]; then
        echo "the pool has $n objects, not $1"
        return 1
    fi
    timeout 7200 rados -p $POOL bench 7200 seq -t 64 --run-name many \
        > $dir/bench.out
}

# lists the objects that osd.$2 keeps to roll back EC writes. It must be down.
function list_rollback_objects() {
    local dir=$1
    local id=$2
    local tool=ceph-objectstore-tool
    [ $STORE = seastore ] && tool=crimson-objectstore-tool
    $tool --type $STORE --data-path $dir/$id --op list > $dir/list.$id ||
        return 1
    if ! grep -q '"oid"' $dir/list.$id; then
        echo "osd.$id: nothing listed" >&2
        return 1
    fi
    grep '"generation"' $dir/list.$id || true
}

# Stops all OSDs, and checks that the given ones keep nothing to roll back
# writes that are complete. A scrub would remove it, see start_cluster.
function no_rollback_objects() {
    local dir=$1
    shift
    local id objects
    # let the roll-forward of the last writes finish
    sleep 5
    kill_daemons $dir TERM osd || return 1
    for id in "$@"; do
        objects=$(list_rollback_objects $dir $id) || return 1
        if [ -n "$objects" ]; then
            head -5 <<< "$objects"
            echo "WRONG: osd.$id has $(wc -l <<< "$objects") rollback objects left"
            return 1
        fi
    done
}
