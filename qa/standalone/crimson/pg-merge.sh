#!/usr/bin/env bash
# PG merges on crimson OSDs that get the maps with several splits and merges at
# once, that have only some of the PGs of a merge, that can not merge them, or
# that are busy.
# Run from build/:
#   ../qa/run-standalone.sh crimson/pg-merge.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/split-merge-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7251" # git grep '\<7251\>' : there must be only one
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

# Stops osd.$2. It is out, too: PGs merge only when they are clean.
function leave_behind() {
    local dir=$1
    local osd=$2
    save_command_lines $dir
    kill_daemons $dir TERM osd.$osd || return 1
    wait_for_osd down $osd || return 1
    ceph osd out $osd || return 1
}

# sets pg_num to each of the values
function change_pg_num() {
    wait_for_clean || return 1
    ceph osd pool set $POOL crimson_allow_pg_merge true || return 1
    local pg_num
    for pg_num in "$@"; do
        set_pg_num $pg_num || return 1
        wait_for_clean || return 1
    done
}

# Starts osd.$1, which was left behind: each of its PGs goes through all of the
# maps in one operation. It has to be in before, or its PGs would be removed as
# soon as the primary finds them.
function catch_up() {
    local osd=$1
    ceph osd in $osd || return 1
    start_osds $osd || return 1
    wait_for_clean || return 1
}

# makes osd.$1 the primary of all PGs, so that the clients read what it has
function make_primary() {
    local osd=$1
    local id try primaries
    for id in $OSDS; do
        [ $id = $osd ] || ceph osd primary-affinity $id 0 || return 1
    done
    for try in $(seq 1 30); do
        wait_for_clean || return 1
        primaries=$(ceph pg ls-by-pool $POOL -f json |
            jq '.pg_stats[].acting_primary' | sort -u | xargs)
        [ "$primaries" = $osd ] && return 0
        sleep 2
    done
    ceph pg ls-by-pool $POOL
    echo "the primaries are $primaries, not $osd"
    return 1
}

# the primary of all PGs, as pgp_num is 1
function get_pool_primary() {
    ceph pg ls-by-pool $POOL -f json | jq '.pg_stats[0].acting_primary'
}

# A PG waits at the merge for the PGs that were split from it.
function TEST_replicated_split_merge_behind() {
    local dir=$1
    local OSDS="0 1 2 3"

    start_cluster $dir replicated 4 1 || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $OBJECTS || return 1

    local osd
    osd=$(get_pool_primary) || return 1
    leave_behind $dir $osd || return 1
    change_pg_num 8 4 || return 1
    catch_up $osd || return 1
    make_primary $osd || return 1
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

    local osd
    osd=$(get_pool_primary) || return 1
    leave_behind $dir $osd || return 1
    change_pg_num 4 8 || return 1
    catch_up $osd || return 1
    make_primary $osd || return 1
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

    local osd
    osd=$(get_pool_primary) || return 1
    leave_behind $dir $osd || return 1
    change_pg_num 2 || return 1
    catch_up $osd || return 1
    make_primary $osd || return 1
    check_and_trim_bulk $dir || return 1
    check_no_crash $dir || return 1
}

# waits until PG $1 is clean with osd.$2 and without osd.$3, which has removed
# its copy
function wait_for_move() {
    local pgid=$1
    local to=$2
    local from=$3
    local try has mapped
    for try in $(seq 1 60); do
        has=$(timeout 60 ceph tell osd.$from status | jq '.num_pgs')
        mapped=$(ceph pg ls-by-osd $from -f json | jq '.pg_stats | length')
        if ceph pg ls-by-pool $POOL clean -f json |
                jq -e ".pg_stats[] | select(.pgid == \"$pgid\") |
                       .acting | index($to) != null" > /dev/null &&
                [ -n "$has" ] && [ "$has" = "$mapped" ]; then
            return 0
        fi
        sleep 2
    done
    ceph pg ls-by-pool $POOL
    echo "$pgid did not move from osd.$from to osd.$to"
    return 1
}

# PG 1 merges into PG 0, and an OSD has only one of them, PG $3 being the
# missing one. PG 1 was on another OSD than PG 0, and moved while the OSD was
# down. The OSD has to start, and to be of use for the merged PG afterwards.
function merge_missing_test() {
    local dir=$1
    local type=$2
    local missing=$3
    local OSDS="0 1 2 3"

    start_cluster $dir $type 2 1 || return 1
    # it could move the PGs
    ceph balancer off || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $OBJECTS || return 1

    # Both PGs are on the same three OSDs. Move PG 1 from the first of them to
    # the fourth OSD.
    local pool acting id
    pool=$(get_pool_id) || return 1
    acting=($(ceph pg map $pool.0 -f json | jq '.acting[]'))
    local only_0=${acting[0]}
    local only_1=
    for id in $OSDS; do
        [[ " ${acting[*]} " == *" $id "* ]] || only_1=$id
    done
    ceph osd pg-upmap-items $pool.1 $only_0 $only_1 || return 1
    wait_for_move $pool.1 $only_1 $only_0 || return 1

    local osd=$only_1
    [ $missing = 1 ] && osd=$only_0
    leave_behind $dir $osd || return 1
    # to the OSDs of PG 0, as when pgp_num drops
    ceph osd rm-pg-upmap-items $pool.1 || return 1
    change_pg_num 1 || return 1
    if [ $missing = 0 ]; then
        # The OSD had the shard of PG 1 that $only_0 has of PG 0. Let it take
        # that place, or the merged PG would be removed.
        ceph osd out $only_0 || return 1
    fi
    catch_up $osd || return 1
    if ! grep "creating empty pg $pool\.$missing" $dir/osd.$osd.log; then
        echo "SETUP FAILED: osd.$osd had both PGs"
        return 1
    fi
    make_primary $osd || return 1
    check_clones $OBJECTS || return 1
    check_objects $dir old snap1 || return 1

    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

function TEST_replicated_merge_missing_source() {
    local REACTORS=2
    merge_missing_test $1 replicated 1
}

function TEST_ec_merge_missing_source() {
    merge_missing_test $1 erasure 1
}

function TEST_replicated_merge_missing_target_seastore() {
    local STORE=seastore
    merge_missing_test $1 replicated 0
}

function TEST_ec_merge_missing_target() {
    local REACTORS=2
    merge_missing_test $1 erasure 0
}

# waits until an OSD made the monitor stop the merges in the pool
function wait_for_refusal() {
    local try pool
    for try in $(seq 1 60); do
        pool=$(ceph osd pool ls detail -f json |
            jq -c ".[] | select(.pool_name == \"$POOL\")")
        if jq -e '.flags_names | contains("crimson_allow_pg_merge") | not' \
                <<< "$pool" > /dev/null; then
            wait_for_clean || return 1
            [ "$(jq '.pg_num_target' <<< "$pool")" = $1 ] && return 0
            break
        fi
        sleep 2
    done
    echo "the merge was not refused: $pool"
    return 1
}

# SeaStore can only merge PGs that are on the same core. The two PGs of the new
# pool are not on osd.2, the only OSD with two cores. As long as it is up, the
# pool must keep both. When the others have merged them without it, it must take
# what it has for incomplete. Its PG 1 must be gone, as a split would find it.
function TEST_replicated_merge_across_cores_seastore() {
    local dir=$1
    local STORE=seastore
    local OSDS="0 1 2"
    local -A OSD_REACTORS=([2]=2)

    start_cluster $dir replicated 2 1 || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $OBJECTS || return 1

    ceph osd pool set $POOL crimson_allow_pg_merge true || return 1
    ceph osd pool set $POOL pg_num 1 || return 1
    wait_for_refusal 2 || return 1
    check_clones $OBJECTS || return 1
    check_objects $dir old snap1 || return 1
    check_objects $dir new || return 1

    # the same with osd.3 in the place of osd.2
    leave_behind $dir 2 || return 1
    OSDS="0 1 2 3"
    create_osd $dir 3 || return 1
    change_pg_num 1 || return 1
    ceph osd out 3 || return 1
    catch_up 2 || return 1
    if ! grep 'another shard of the store, removing the pg' $dir/osd.2.log; then
        echo "SETUP FAILED: osd.2 could merge the PGs"
        return 1
    fi
    make_primary 2 || return 1
    check_clones $OBJECTS || return 1
    check_objects $dir old snap1 || return 1
    check_objects $dir new || return 1

    set_pg_num 2 || return 1
    wait_for_clean || return 1
    check_clones $OBJECTS || return 1
    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

# Writes until the file $2 exists, and some more after that. Fails if a write
# fails or hangs.
function write_until() {
    local dir=$1
    local stop=$2
    local last=0
    while [ $last = 0 ]; do
        [ -e $stop ] && last=1
        if ! timeout 120 rados -p $POOL bench 10 write -b 4096 -t 8 \
                --run-name busy --no-cleanup > $dir/bench.out 2>&1; then
            cat $dir/bench.out
            echo "the client failed, or a write did not complete"
            return 1
        fi
    done
}

# The clients still send to PGs that were merged away, and then the split
# creates these PGs again, perhaps on the other reactor.
function TEST_replicated_merge_split_busy() {
    local dir=$1
    local REACTORS=2

    start_cluster $dir replicated 8 2 || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $OBJECTS || return 1

    write_until $dir $dir/stop &
    local writer=$!
    local result=0
    change_pg_num 4 8 4 || result=1
    touch $dir/stop
    wait $writer || result=1
    check_no_crash $dir || return 1
    [ $result = 0 ] || return 1

    check_clones $OBJECTS || return 1
    check_objects $dir old snap1 || return 1
    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

main pg-merge "$@"
