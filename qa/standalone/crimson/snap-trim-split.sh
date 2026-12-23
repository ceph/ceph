#!/usr/bin/env bash
# Snap trim after the PGs of a pool were split or merged, on crimson OSDs. Each
# PG has a snap mapper object of its own, which has to follow the clones to the
# other PG: a clone that the snap mapper does not know is never trimmed.
# Run from build/:
#   ../qa/run-standalone.sh crimson/snap-trim-split.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/split-merge-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7375" # git grep '\<7375\>' : there must be only one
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

function TEST_ec_merge_seastore() {
    local STORE=seastore
    merge_test $1 erasure
}

# SeaStore merges only PGs of one reactor. The new PGs of a split stay on the
# reactor of the old one.
function TEST_replicated_merge_seastore_reactors() {
    local STORE=seastore
    local REACTORS=2
    merge_test $1 replicated
}

# waits until PG 0 has purged the snapshot, while PG 1 is still trimming it
function wait_for_half_trimmed() {
    local try pool
    pool=$(get_pool_id) || return 1
    for try in $(seq 1 60); do
        if ceph pg ls-by-pool $POOL -f json |
                jq -e "[.pg_stats[] |
                        select((.pgid == \"$pool.0\" and
                                (.purged_snaps | length) > 0) or
                               (.pgid == \"$pool.1\" and
                                (.state | contains(\"snaptrim\"))))] |
                       length == 2" > /dev/null; then
            return 0
        fi
        sleep 1
    done
    ceph pg ls-by-pool $POOL
    echo "PG 0 has not purged the snapshot, or PG 1 is not trimming"
    return 1
}

# PG 1 is merged into PG 0 before it has trimmed a snapshot that PG 0 has
# purged. All clones are in PG 1. The merged PG has to trim the rest.
function merge_while_trimming_test() {
    local dir=$1
    local type=$2
    local BULK=200
    local BULK_SNAPS=1
    local BULK_SAMPLE=$(seq -f 'bulk%g' 1 4 $BULK)

    start_cluster $dir $type 2 1 || return 1
    local LOCATOR
    LOCATOR=$(find_locator 1) || return 1
    make_bulk $dir || return 1
    ceph osd pool set $POOL crimson_allow_pg_merge true || return 1

    # two clones each second
    local id n
    for id in $OSDS; do
        ceph tell osd.$id config set osd_snap_trim_sleep 1 || return 1
    done
    ceph osd pool rmsnap $POOL bulksnap1 || return 1
    wait_for_half_trimmed || return 1
    set_pg_num 1 || return 1
    wait_for_clean || return 1
    n=$(count_clones $BULK_SAMPLE) || return 1
    if [ "$n" = 0 ]; then
        echo "SETUP FAILED: PG 1 has trimmed all clones before the merge"
        return 1
    fi

    for id in $OSDS; do
        ceph tell osd.$id config set osd_snap_trim_sleep 0 || return 1
    done
    wait_for_trim $BULK_SAMPLE || return 1
    check_bulk $dir new || return 1
    check_no_crash $dir || return 1
}

function TEST_replicated_merge_while_trimming() {
    local REACTORS=2
    merge_while_trimming_test $1 replicated
}

# pgp_num is 1, so the PGs are on one reactor, and SeaStore can merge them
function TEST_ec_merge_while_trimming_seastore() {
    local STORE=seastore
    local REACTORS=2
    merge_while_trimming_test $1 erasure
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

main snap-trim-split "$@"
