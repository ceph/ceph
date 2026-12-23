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

# Waits until all PGs of the pool have osd.$1 ($2 is true), or none has it
# (false). The last reports may still be from before the change, and
# wait_for_clean returns at once then.
function wait_for_osd_in_pgs() {
    local osd=$1
    local expected=$2
    local try
    for try in $(seq 1 150); do
        if ceph pg ls-by-pool $POOL -f json |
                jq -e --argjson osd $osd --argjson expected $expected \
                    '.pg_stats | length > 0 and
                     all((.acting | index($osd) != null) == $expected)' \
                    > /dev/null; then
            return 0
        fi
        sleep 2
    done
    ceph pg ls-by-pool $POOL
    echo "waited in vain for osd.$osd in the PGs: $expected"
    return 1
}

# Stops osd.$2. It is out, too: PGs merge only when they are clean.
function leave_behind() {
    local dir=$1
    local osd=$2
    save_command_lines $dir
    kill_daemons $dir TERM osd.$osd || return 1
    wait_for_osd down $osd || return 1
    ceph osd out $osd || return 1
    wait_for_osd_in_pgs $osd false || return 1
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
    wait_for_osd_in_pgs $osd true || return 1
    wait_for_clean || return 1
}

# catch_up, but tells of an OSD that crashes on the way, or that waits for a PG
# that never comes and handles no more maps
function comes_through_maps() {
    local osd=$1
    catch_up $osd && return 0
    echo "WRONG: osd.$osd does not come through the maps that it has missed"
    return 1
}

# makes osd.$1 the primary of all PGs, so that the clients read what it has
function make_primary() {
    local osd=$1
    local id try primaries
    ceph osd primary-affinity $osd 1 || return 1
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
    comes_through_maps $osd || return 1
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
    local LOCATOR
    LOCATOR=$(find_locator c) || return 1
    make_bulk $dir || return 1

    local osd
    osd=$(get_pool_primary) || return 1
    leave_behind $dir $osd || return 1
    change_pg_num 2 || return 1
    comes_through_maps $osd || return 1
    make_primary $osd || return 1
    check_and_trim_bulk $dir || return 1
    check_no_crash $dir || return 1
}

# An OSD is killed during overwrites, and merges the PGs when it is back. It
# has kept what it needs to roll back the last of these writes. The merge must
# remove that, also when SeaStore moves the objects of the source ahead of it,
# which it does if there are more than 1024.
function TEST_ec_merge_many_after_kill_seastore() {
    local dir=$1
    local STORE=seastore
    local OSDS="0 1 2 3"
    local WAIT_FOR_CLEAN_TIMEOUT=600
    # half of them are in the source
    local objects=6000

    start_cluster $dir erasure 2 1 || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    write_many $objects || return 1
    wait_for_clean || return 1

    local pool osd try
    pool=$(get_pool_id) || return 1
    osd=$(get_pool_primary) || return 1
    save_command_lines $dir
    rm $dir/bench.out
    write_many $objects --reuse-bench &
    local writer=$!
    # a line with the seconds, and the writes in flight
    for try in $(seq 1 600); do
        grep -qs '^ *[1-9][0-9]* \+[1-9][0-9] ' $dir/bench.out && break
        sleep 0.1
    done
    kill_daemons $dir KILL osd.$osd || return 1
    ceph osd down $osd || return 1
    wait_for_osd down $osd || return 1
    ceph osd out $osd || return 1
    wait $writer || return 1

    local kept
    kept=$(list_rollback_objects $dir $osd) || return 1
    if ! grep "\"$pool\.1[s\"]" <<< "$kept" > /dev/null; then
        echo "SETUP FAILED: osd.$osd has nothing to roll back in PG 1"
        return 1
    fi

    change_pg_num 1 || return 1
    catch_up $osd || return 1
    check_many $objects || return 1
    check_no_crash $dir || return 1
    no_rollback_objects $dir $osd || return 1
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
    # It has no PG yet. A command about one must not decide where it goes.
    local answer
    if answer=$(timeout 60 ceph tell osd.$only_1 injectdataerr $POOL obj1 2>&1); then
        echo "WRONG: osd.$only_1 does not have the PG of obj1, but took the command"
        return 1
    fi
    if [[ $answer != *"does not have pg"* ]]; then
        echo "WRONG: osd.$only_1 did not answer that it has no such PG: $answer"
        return 1
    fi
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
    comes_through_maps $osd || return 1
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

# SeaStore can only merge PGs that are in one shard of the store. Starts three
# OSDs, and creates a pool with two PGs. osd.2 is the only OSD with two cores,
# and has the PGs in different shards: it puts a PG that it is not the primary
# of on the core with the fewest PGs.
function start_with_pgs_on_two_cores() {
    local dir=$1
    start_cluster $dir replicated 1 1 || return 1
    delete_pool $POOL || return 1
    ceph osd primary-affinity 2 0 || return 1
    # with a lower pgp_num, the PGs would meet
    create_test_pool replicated 2 2 || return 1
}

# Merges the PGs while osd.2 is down, with osd.3 in its place
function merge_without_osd_2() {
    local dir=$1
    leave_behind $dir 2 || return 1
    OSDS="0 1 2 3"
    create_osd $dir 3 || return 1
    change_pg_num 1 || return 1
    ceph osd out 3 || return 1
}

function check_pgs_were_on_two_cores() {
    local dir=$1
    if ! grep 'another shard of the store, removing the pg' $dir/osd.2.log; then
        echo "SETUP FAILED: osd.2 could merge the PGs"
        return 1
    fi
}

# As long as osd.2 is up, the pool must keep both PGs. When the others have
# merged them without it, it must take what it has for incomplete. Its PG 1 must
# be gone, as a split would find it.
function TEST_replicated_merge_across_cores_seastore() {
    local dir=$1
    local STORE=seastore
    local OSDS="0 1 2"
    local -A OSD_REACTORS=([2]=2)

    start_with_pgs_on_two_cores $dir || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $OBJECTS || return 1

    ceph osd pool set $POOL crimson_allow_pg_merge true || return 1
    ceph osd pool set $POOL pg_num 1 || return 1
    wait_for_refusal 2 || return 1
    check_clones $OBJECTS || return 1
    check_objects $dir old snap1 || return 1
    check_objects $dir new || return 1

    merge_without_osd_2 $dir || return 1
    catch_up 2 || return 1
    make_primary 2 || return 1
    if ! { check_clones $OBJECTS && check_objects $dir old snap1 &&
            check_objects $dir new; }; then
        echo "WRONG: osd.2 lost the objects of the PG that it could not merge"
        return 1
    fi
    check_pgs_were_on_two_cores $dir || return 1

    set_pg_num 2 || return 1
    wait_for_clean || return 1
    check_clones $OBJECTS || return 1
    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

# waits for a line of osd.$2 that matches $3, and kills the OSD
function kill_on_log() {
    local dir=$1
    local osd=$2
    local pattern=$3
    if ! timeout 180 grep -q -m 1 "$pattern" \
            < <(timeout 180 tail -n 0 -F $dir/osd.$osd.log); then
        echo "osd.$osd did not log '$pattern'"
        return 1
    fi
    kill -KILL $(cat $dir/osd.$osd.pid)
}

# Creates a pool with four PGs. osd.2 is the only OSD with two cores, and has
# PG 3 on another core than the rest. PG 3 merges into PG 1, and later that
# merges into PG 0.
function start_with_pg_3_apart() {
    local dir=$1
    local args=$OSD_ARGS
    local OSD_ARGS="$args --osd-crush-initial-weight=1"
    start_cluster $dir replicated 4 4 || return 1
    # osd.2 puts a PG that it is not the primary of on the core with the fewest
    ceph osd primary-affinity 2 0 || return 1
    # the spare one, which has only what is moved there by hand
    OSD_ARGS="$args --osd-crush-initial-weight=0.0001"
    create_osd $dir 3 || return 1
    OSDS="0 1 2 3"

    local pool pg
    pool=$(get_pool_id) || return 1
    for pg in 0 2 3; do
        ceph osd pg-upmap-items $pool.$pg 2 3 || return 1
    done
    for pg in 0 2 3; do
        wait_for_move $pool.$pg 3 2 || return 1
    done
    # only PG 1 is there now
    ceph osd rm-pg-upmap-items $pool.3 || return 1
    wait_for_move $pool.3 2 3 || return 1
    # The pool is about to shrink, so the others go to the first PG that they
    # merge with, which is PG 1.
    ceph osd pool set $POOL crimson_allow_pg_merge true || return 1
    ceph osd pool set $POOL pgp_num 1 || return 1
    for pg in 0 2; do
        ceph osd rm-pg-upmap-items $pool.$pg || return 1
    done
    for pg in 0 2; do
        wait_for_move $pool.$pg 2 3 || return 1
    done

    local -a cores
    for pg in 0 1 2 3; do
        cores[$pg]=$(sed -n "s/.*mapping pg $pool\.$pg to core \([0-9]*\) \
(primary): num_pgs.*/\1/p" $dir/osd.2.log | tail -1)
    done
    if [ -z "${cores[3]}" ] || [ "${cores[3]}" = "${cores[1]}" ] ||
            [ "${cores[0]}" != "${cores[1]}" ]; then
        echo "SETUP FAILED: osd.2 has PGs 0 to 3 on cores ${cores[*]}"
        return 1
    fi
}

# osd.2 takes a while to remove the objects of PG 3, which it can not merge. It
# must use the new maps in the meantime. When it is killed then, PG 3 is still
# there, but PG 1 is not. It must go on with the removal later, and not wait for
# a merge that is over. A split that creates PG 3 again must wait for it.
function TEST_replicated_merge_remove_many_seastore() {
    local dir=$1
    local STORE=seastore
    local OSDS="0 1 2"
    local -A OSD_REACTORS=([2]=2)
    # removes one object at a time
    local OSD_ARGS="--debug-osd=10 --osd-target-transaction-size=1"
    local WAIT_FOR_CLEAN_TIMEOUT=600
    # A quarter of them is in PG 3. The OSD has to be killed before it has
    # removed these: it takes less than a second for 2000.
    local objects=24000

    start_with_pg_3_apart $dir || return 1
    local pool
    pool=$(get_pool_id) || return 1
    write_many $objects || return 1

    # merge the PGs without osd.2
    leave_behind $dir 2 || return 1
    ceph osd crush reweight osd.3 1 || return 1
    change_pg_num 1 || return 1
    ceph osd out 3 || return 1

    ceph osd set noout || return 1
    ceph osd in 2 || return 1
    local size=$(stat -c %s $dir/osd.2.log)
    # the first map for the PGs is the one that marks the OSD up
    kill_on_log $dir 2 'broadcasted up to' &
    local killer=$!
    sleep 1
    start_osds 2 || return 1
    wait $killer || return 1
    check_pgs_were_on_two_cores $dir || return 1
    if grep 'removed the pg with' $dir/osd.2.log; then
        if tail -c +$((size + 1)) $dir/osd.2.log |
                grep -m 1 'broadcasted up to\|removed the pg with' |
                grep -q 'broadcasted up to'; then
            echo "SETUP FAILED: osd.2 was not killed before it had removed the PG"
        else
            echo "osd.2 had removed the PG before it used the new maps"
        fi
        return 1
    fi

    start_osds 2 || return 1
    set_pg_num 4 || return 1
    wait_for_clean || return 1
    if ! grep "removing pg $pool\.3 of .* left behind" $dir/osd.2.log; then
        echo "osd.2 did not find the rest of the PG"
        return 1
    fi
    if grep 'creating empty pg' $dir/osd.2.log; then
        echo "osd.2 created a PG for a merge that was over"
        return 1
    fi
    if ! grep 'removed the pg with' $dir/osd.2.log; then
        echo "osd.2 did not remove the rest of the PG"
        return 1
    fi

    make_primary 2 || return 1
    check_many $objects || return 1
    check_no_crash $dir || return 1
}

# waits until osd.$1 has removed all of its PGs
function wait_for_no_pgs() {
    local osd=$1
    local try n
    for try in $(seq 1 120); do
        n=$(timeout 60 ceph tell osd.$osd status | jq '.num_pgs')
        [ "$n" = 0 ] && return 0
        sleep 2
    done
    echo "osd.$osd still has $n PGs"
    return 1
}

# A pool that has its PGs on any core of an OSD can not shrink. Once pgp_num is
# lower, an OSD creates the PGs that will merge on the same core. So let osd.2,
# the only OSD with two cores, create its PGs anew, as pgmerging.rst says. It
# had some of the four PGs on each core before, so it could not merge them all.
function merge_meet_test() {
    local dir=$1
    local type=$2
    local STORE=seastore
    local OSDS="0 1 2"
    local -A OSD_REACTORS=([2]=2)

    start_cluster $dir $type 4 4 || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $OBJECTS || return 1

    ceph osd pool set $POOL crimson_allow_pg_merge true || return 1
    ceph osd pool set $POOL pgp_num 1 || return 1
    local try n
    for try in $(seq 1 60); do
        n=$(ceph osd pool get $POOL pgp_num -f json | jq '.pgp_num')
        [ "$n" = 1 ] && break
        sleep 2
    done
    if [ "$n" != 1 ]; then
        echo "pgp_num is $n, not 1"
        return 1
    fi
    wait_for_clean || return 1
    ceph osd out 2 || return 1
    OSDS="0 1 2 3"
    create_osd $dir 3 || return 1
    wait_for_clean || return 1
    wait_for_no_pgs 2 || return 1
    ceph osd in 2 || return 1
    ceph osd out 3 || return 1
    wait_for_clean || return 1

    # fails if an OSD stops the merges
    set_pg_num 1 || return 1
    wait_for_clean || return 1
    check_clones $OBJECTS || return 1
    check_objects $dir old snap1 || return 1
    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

function TEST_replicated_merge_meet_seastore() {
    merge_meet_test $1 replicated
}

function TEST_ec_merge_meet_seastore() {
    merge_meet_test $1 erasure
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
