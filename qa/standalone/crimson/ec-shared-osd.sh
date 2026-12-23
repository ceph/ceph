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
# a test can have its own values of these
EC_PROFILE="k=2 m=1"
RULE=shared

# Adds two rules. "shared" chooses the same two OSDs twice: the third shard of a
# PG is on the OSD that has the first, and the fourth with the second. "pairs"
# puts the first two shards on osd.0 and the next two on osd.1.
function add_shared_rules() {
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
rule pairs {
	id 11
	type erasure
	step take osd.0
	step emit
	step take osd.0
	step emit
	step take osd.1
	step emit
	step take osd.1
	step emit
}
RULE
    crushtool -c $dir/crush.txt -o $dir/crush.new || return 1
    ceph osd setcrushmap -i $dir/crush.new || return 1
}

# Two OSDs and a pool with one PG. Sets ACTING: shard n is on osd.${ACTING[n]}.
# A second PG would have its shards the other way round. Shards 0 and 1 have the
# data and the others the parity.
function setup_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_size=2 || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        create_osd $dir $id || return 1
    done
    add_shared_rules $dir || return 1
    # a plugin and technique for which a deep scrub can check the parity
    ceph osd erasure-code-profile set ecprofile \
        plugin=isa technique=reed_sol_van stripe_unit=16K $EC_PROFILE \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure ecprofile $RULE || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1

    ACTING=($(get_osds $POOL obj1))
    local expected="0 1 0 1"
    [ "${ACTING[0]}" = 1 ] && expected="1 0 1 0"
    [ $RULE = pairs ] && expected="0 0 1 1"
    if [[ "$expected" != "${ACTING[*]}"* ]] || [ ${#ACTING[@]} -lt 3 ]; then
        echo "SETUP FAILED: the shards are on ${ACTING[*]}"
        return 1
    fi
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

function list_pgs() {
    ceph pg ls-by-pool $POOL -f json | jq -r '.pg_stats[].pgid'
}

# deep scrubs all PGs, which must find nothing
function scrub_is_clean() {
    local dir=$1
    local pg errors objects
    for pg in $(list_pgs); do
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
    stop_osd $dir ${ACTING[1]} || return 1
    wait_for_peered || return 1
    check_all $dir || return 1
    overwrite_objects $dir new || return 1
    start_osds ${ACTING[1]} || return 1
    wait_for_clean || return 1
    check_all $dir || return 1
    scrub_is_clean $dir || return 1

    # Nothing can be written without the OSD that has two shards, but both
    # have to come back.
    stop_osd $dir ${ACTING[0]} || return 1
    start_osds ${ACTING[0]} || return 1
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

# The two shards that an OSD has of the PG can be on different reactors.
function TEST_shared_osd_bluestore_two_reactors() {
    local REACTORS=2
    shared_osd_test $1
}

function TEST_shared_osd_seastore() {
    local STORE=seastore
    shared_osd_test $1
}

# lose_shard <dir> <shard> <object>
#
# Removes the head of the object from this shard, while the OSD is stopped. The
# OSD has another shard of it, so its name does not tell which one is meant.
function lose_shard() {
    local dir=$1
    local shard=$2
    local name=$3
    local tool=ceph-objectstore-tool
    [ $STORE = seastore ] && tool=crimson-objectstore-tool
    # --force: the object has a clone
    local -a cmd=($tool --type $STORE --data-path $dir/${ACTING[$shard]} --force)
    local object
    object=$("${cmd[@]}" --op list $name | grep '"oid"' |
        jq -c "select(.[1].shard_id == $shard and .[1].snapid == -2 and
            (.[1] | has(\"generation\") | not))")
    if [ -z "$object" ] || [ $(wc -l <<< "$object") != 1 ]; then
        echo "SETUP FAILED: shard $shard of $name is '$object'"
        return 1
    fi
    "${cmd[@]}" "$object" remove || return 1
}

# lists "<object> <shard> <errors>" for all that the last scrubs found
function list_damage() {
    local pg
    for pg in $(list_pgs); do
        timeout 60 rados list-inconsistent-obj $pg
    done | jq -r '.inconsistents[] | .object.name as $name | .shards[] |
        select(.errors | length > 0) |
        "\($name) \(.shard) \(.errors | join(","))"' | sort | xargs
}

# With k=2 m=2 each OSD has two shards of a PG, which are enough to write.
# Shards 0 and 3 are on different OSDs with both rules.
#
# Without the OSD of shard 0, the first shard left with "shared" is shard 1,
# which may not be the primary. Shard 3 on the same OSD has to be the primary.
function two_shards_each_test() {
    local dir=$1
    local RULE=$2
    local EC_PROFILE="k=2 m=2"

    setup_cluster $dir || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    local i
    for i in $(seq 1 $OBJECTS); do
        cp $dir/old$i $dir/new$i || return 1
    done
    ceph osd pool mksnap $POOL snap1 || return 1
    overwrite_objects $dir new || return 1
    check_all $dir || return 1

    # Recovery has to rebuild both shards of the OSD that was stopped. The
    # next round reads them, as the other OSD is stopped then. The primary is
    # shard 0, so in the second round it pushes a shard to its own OSD.
    local shard
    for shard in 3 0 3; do
        stop_osd $dir ${ACTING[$shard]} || return 1
        wait_for_peered || return 1
        check_all $dir || return 1
        overwrite_objects $dir new || return 1
        start_osds ${ACTING[$shard]} || return 1
        wait_for_clean || return 1
        check_all $dir || return 1
        scrub_is_clean $dir || return 1
    done

    # The same with a repair, which only rebuilds the shard that is lost.
    sleep 5
    stop_osd $dir ${ACTING[2]} || return 1
    for i in 1 2 3 4; do
        lose_shard $dir 2 obj$i || return 1
    done
    start_osds ${ACTING[2]} || return 1
    wait_for_clean || return 1
    local pg
    for pg in $(list_pgs); do
        pg_deep_scrub $pg || return 1
    done
    local damage=$(list_damage)
    if [ "$damage" != "$(echo obj{1,2,3,4}' 2 missing')" ]; then
        echo "WRONG damage: $damage"
        return 1
    fi
    for pg in $(list_pgs); do
        repair $pg || return 1
    done
    # each PG is scrubbed again after the repair
    for i in $(seq 1 60); do
        [ -z "$(list_damage)" ] && break
        sleep 5
    done
    wait_for_clean || return 1
    scrub_is_clean $dir || return 1
    # read the shard that was rebuilt: stop the other OSD
    stop_osd $dir $((1 - ACTING[2])) || return 1
    wait_for_peered || return 1
    check_all $dir || return 1
    check_no_crash $dir || return 1
}

function TEST_two_shards_each_bluestore() {
    two_shards_each_test $1 pairs
}

function TEST_two_shards_each_seastore() {
    local STORE=seastore
    two_shards_each_test $1 pairs
}

function TEST_shared_primary_bluestore() {
    two_shards_each_test $1 shared
}

function TEST_shared_primary_seastore() {
    local STORE=seastore
    two_shards_each_test $1 shared
}

main ec-shared-osd "$@"
