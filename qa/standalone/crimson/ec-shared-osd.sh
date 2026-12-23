#!/usr/bin/env bash
# An EC pool whose CRUSH rule puts two shards of each PG on the same crimson
# OSD. The OSD has a PG for each of them, and sends messages to itself.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-shared-osd.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/split-merge-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7252" # git grep '\<7252\>' : there must be only one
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
OSDS="0 1"

# Adds a rule that chooses the same two OSDs twice. The third shard of a PG is
# then on the OSD that has the first.
function add_shared_rule() {
    local dir=$1
    ceph osd getcrushmap -o $dir/crush || return 1
    crushtool -d $dir/crush -o $dir/crush.txt || return 1
    cat >> $dir/crush.txt <<RULE
rule shared {
	id 10
	type erasure
	step take default
	step choose indep 2 type osd
	step emit
	step take default
	step choose indep 2 type osd
	step emit
}
RULE
    crushtool -c $dir/crush.txt -o $dir/crush.new || return 1
    ceph osd setcrushmap -i $dir/crush.new || return 1
}

# Two OSDs and a k=2 m=1 pool with two PGs. Sets TWO_SHARDS to the OSD with the
# first data shard and the parity, and ONE_SHARD to that with the second data
# shard. They are the same for both PGs, as pgp_num is 1.
function setup_cluster() {
    local dir=$1

    # the monitors take overwrites on BlueStore only
    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_size=2 \
        --mon-debug-no-require-bluestore-for-ec-overwrites=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        create_osd $dir $id || return 1
    done
    add_shared_rule $dir || return 1
    # a plugin and technique for which a deep scrub can check the parity
    ceph osd erasure-code-profile set ecprofile \
        plugin=isa technique=reed_sol_van k=2 m=1 \
        crush-failure-domain=osd || return 1
    create_pool $POOL 2 1 erasure ecprofile shared || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1

    local -a acting=($(get_osds $POOL obj1))
    if [ ${#acting[@]} != 3 ] || [ ${acting[0]} != ${acting[2]} ] ||
            [ ${acting[0]} = ${acting[1]} ]; then
        echo "SETUP FAILED: the shards are on ${acting[*]}"
        return 1
    fi
    TWO_SHARDS=${acting[0]}
    ONE_SHARD=${acting[1]}
    save_command_lines $dir
    ceph osd set noout || return 1
}

# Writes 4 KiB into the first and into the second data shard of each object, and
# into its copy $dir/<prefix><i>. The chunks are 16 KiB.
function overwrite_objects() {
    local dir=$1
    local prefix=$2
    local i offset
    for i in $(seq 1 $OBJECTS); do
        for offset in 8192 20480; do
            head -c 4096 /dev/urandom > $dir/piece
            timeout 60 rados -p $POOL put obj$i $dir/piece \
                --offset $offset || return 1
            dd if=$dir/piece of=$dir/$prefix$i bs=4096 \
                seek=$((offset / 4096)) conv=notrunc 2>/dev/null || return 1
        done
    done
}

function check_all() {
    local dir=$1
    check_objects $dir new || return 1
    check_objects $dir old snap1 || return 1
    check_clones $OBJECTS || return 1
}

# deep scrubs all PGs, which must find nothing
function scrub_is_clean() {
    local dir=$1
    local pg errors objects
    for pg in $(ceph pg ls-by-pool $POOL -f json | jq -r '.pg_stats[].pgid'); do
        if ! pg_deep_scrub $pg; then
            echo "$pg was not scrubbed"
            return 1
        fi
        errors=$(ceph pg ls-by-pool $POOL -f json |
            jq ".pg_stats[] | select(.pgid == \"$pg\") |
                .stat_sum.num_scrub_errors")
        timeout 60 rados list-inconsistent-obj $pg > $dir/inconsistent ||
            return 1
        objects=$(jq -r '.inconsistents[].object.name' $dir/inconsistent | xargs)
        if [ "$errors" != 0 ] || [ -n "$objects" ]; then
            echo "$pg has $errors scrub errors, inconsistent: $objects"
            jq . $dir/inconsistent
            return 1
        fi
    done
}

function stop_osd() {
    local dir=$1
    local id=$2
    kill_daemons $dir KILL osd.$id || return 1
    ceph osd down $id || return 1
    wait_for_osd down $id || return 1
}

function shared_osd_test() {
    local dir=$1

    setup_cluster $dir || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    local i
    for i in $(seq 1 $OBJECTS); do
        cp $dir/old$i $dir/new$i || return 1
    done
    ceph osd pool mksnap $POOL snap1 || return 1
    overwrite_objects $dir new || return 1
    check_all $dir || return 1
    scrub_is_clean $dir || return 1

    # The two shards that are left are enough to write. Recovery reads them
    # both from the same OSD.
    stop_osd $dir $ONE_SHARD || return 1
    wait_for_peered || return 1
    check_all $dir || return 1
    overwrite_objects $dir new || return 1
    start_osds $ONE_SHARD || return 1
    wait_for_clean || return 1
    check_all $dir || return 1
    scrub_is_clean $dir || return 1

    # both shards have to come back
    stop_osd $dir $TWO_SHARDS || return 1
    start_osds $TWO_SHARDS || return 1
    wait_for_clean || return 1
    check_all $dir || return 1

    set_pg_num 8 || return 1
    wait_for_clean || return 1
    check_all $dir || return 1
    overwrite_objects $dir new || return 1
    check_all $dir || return 1
    scrub_is_clean $dir || return 1

    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

function TEST_shared_osd_bluestore() {
    shared_osd_test $1
}

# The PGs are on two reactors, and so may be the two shards of a PG.
function TEST_shared_osd_bluestore_two_reactors() {
    local REACTORS=2
    shared_osd_test $1
}

function TEST_shared_osd_seastore() {
    local STORE=seastore
    shared_osd_test $1
}

main ec-shared-osd "$@"
