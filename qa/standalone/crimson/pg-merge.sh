#!/usr/bin/env bash
# PG merges on crimson OSDs that get the maps with several splits and merges at
# once.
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

main pg-merge "$@"
