#!/usr/bin/env bash
#
# An erasure coded pool with allow_ec_optimizations whose CRUSH rule puts two
# shards of each PG on one OSD. When the OSD of shard 0 goes down, the first
# shard left on the other OSD is one that may not be the primary. The OSD has
# another one that may be, and the PG has to get to that.
#

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7257" # git grep '\<7257\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

POOL=ecpool
OBJECTS=16

# Two OSDs and a pool with one PG. The rule chooses the two OSDs twice, so
# shards 0 and 2 are on one OSD, and shards 1 and 3 on the other one.
function setup_shared_osds() {
    local dir=$1

    run_mon $dir a --osd_pool_default_size=2 || return 1
    run_mgr $dir x || return 1
    run_osd $dir 0 || return 1
    run_osd $dir 1 || return 1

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

    ceph osd erasure-code-profile set shared-profile \
        plugin=isa technique=reed_sol_van k=2 m=2 stripe_unit=16K \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure shared-profile shared || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL allow_ec_optimizations true || return 1
    # one OSD is enough to write
    ceph osd pool set $POOL min_size 2 || return 1
    ceph osd set noout || return 1
    wait_for_clean || return 1
}

# writes all objects, and keeps a copy of each
function write_objects() {
    local dir=$1
    local i
    for i in $(seq 1 $OBJECTS); do
        head -c $((i * 5000)) /dev/urandom > $dir/obj$i || return 1
        timeout 60 rados -p $POOL put obj$i $dir/obj$i || return 1
    done
}

function check_objects() {
    local dir=$1
    local i
    for i in $(seq 1 $OBJECTS); do
        timeout 60 rados -p $POOL get obj$i $dir/actual || return 1
        cmp $dir/obj$i $dir/actual || return 1
    done
}

# Waits until this shard is the primary. The primary answers the query, and
# "ceph tell" has to find it.
function wait_for_primary_shard() {
    local pgid=$1
    local shard=$2
    local actual i
    for i in $(seq 1 30); do
        actual=$(timeout 60 ceph tell $pgid query | jq -r '.info.pgid')
        [ "$actual" = ${pgid}s$shard ] && return 0
        sleep 2
    done
    ceph pg dump pgs
    echo "the primary of $pgid is '$actual', not shard $shard"
    return 1
}

# The PG needs no pg_temp to have shard 0 as its primary, but it can have one
# until a backfill ends, and be clean by then.
function wait_for_no_pg_temp() {
    local i
    for i in $(seq 1 30); do
        [ "$(ceph osd dump -f json | jq '.pg_temp | length')" = 0 ] && return 0
        sleep 2
    done
    ceph osd dump
    echo "a PG has kept its pg_temp"
    return 1
}

function TEST_primary_with_two_shards() {
    local dir=$1

    setup_shared_osds $dir || return 1
    local pgid=$(get_pg $POOL obj1)
    local -a acting=($(get_osds $POOL obj1))
    if [ "${acting[*]}" != "0 1 0 1" ] && [ "${acting[*]}" != "1 0 1 0" ]; then
        echo "SETUP FAILED: the shards are on ${acting[*]}"
        return 1
    fi
    write_objects $dir || return 1
    wait_for_primary_shard $pgid 0 || return 1

    # First the OSD with shards 1 and 3, then the one with shards 0 and 2. In
    # the second round shard 3 has to be the primary: shard 1 comes first.
    local -a primary=(3 0)
    local shard bench
    for shard in 1 0; do
        # ops in flight have to get to the new primary, too
        timeout 300 rados -p $POOL bench 20 write -b 32768 -t 8 &
        bench=$!
        sleep 5
        kill_daemons $dir KILL osd.${acting[$shard]} || return 1
        ceph osd down ${acting[$shard]} || return 1
        wait_for_osd down ${acting[$shard]} || return 1
        wait_for_peered || return 1
        wait_for_primary_shard $pgid ${primary[$shard]} || return 1
        if ! wait $bench; then
            echo "the ops in flight did not finish"
            return 1
        fi
        check_objects $dir || return 1
        write_objects $dir || return 1
        check_objects $dir || return 1

        activate_osd $dir ${acting[$shard]} || return 1
        wait_for_clean || return 1
        wait_for_primary_shard $pgid 0 || return 1
        wait_for_no_pg_temp || return 1
        check_objects $dir || return 1
        pg_deep_scrub $pgid || return 1
        test "$(rados list-inconsistent-obj $pgid |
            jq '.inconsistents | length')" = 0 || return 1
    done
}

main test-erasure-shared-osd "$@"

# Local Variables:
# compile-command: "cd ../../../build ; ../qa/run-standalone.sh test-erasure-shared-osd.sh"
# End:
