#!/usr/bin/env bash
#
# When ceph mon enable_stretch_mode, or ceph osd pool set num_zones or
# replica, cannot create the CRUSH rule that a pool needs, the error names
# the pool and the rule.

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON_A="127.0.0.1:7388" # git grep '\<7388\>' : there must be only one
    export CEPH_MON_B="127.0.0.1:7389" # git grep '\<7389\>' : there must be only one
    export CEPH_MON_C="127.0.0.1:7390" # git grep '\<7390\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON_A,$CEPH_MON_B,$CEPH_MON_C "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

# Three monitors, in datacenters dc1, dc2 and dc3 (the tiebreaker), and in
# each of dc1 and dc2 three hosts of one OSD. Only the monitors run: placing
# pools needs no OSD.
function setup_two_datacenters() {
    local dir=$1

    run_mon $dir a --public-addr $CEPH_MON_A || return 1
    run_mon $dir b --public-addr $CEPH_MON_B || return 1
    run_mon $dir c --public-addr $CEPH_MON_C || return 1
    wait_for_quorum 300 3 || return 1
    ceph mon set_location a datacenter=dc1 || return 1
    ceph mon set_location b datacenter=dc2 || return 1
    ceph mon set_location c datacenter=dc3 || return 1
    local osd
    for osd in 0 1 2 3 4 5; do
        local dc=dc$((osd / 3 + 1))
        test "$(ceph osd create)" == $osd || return 1
        ceph osd crush add osd.$osd 1.0 root=default datacenter=$dc \
             host=$dc-host$((osd % 3)) || return 1
    done
    ceph osd tree
}

function pool_field() {
    ceph osd pool ls detail -f json | \
        jq --arg p $1 ".[]|select(.pool_name==\$p)|.$2"
}

# an erasure coded pool of k data and m coding shards, one per host; only a
# FastEC pool can be stretched
function create_ec_pool() {
    local pool=$1
    local k=$2
    local m=$3

    ceph osd pool create $pool --pool_type erasure --k $k --m $m \
         --osd_failure_domain host || return 1
    ceph osd pool set $pool allow_ec_optimizations true || return 1
}

# run a command that must fail, and check that its error matches a pattern
function expect_error() {
    local dir=$1
    local pattern=$2
    shift 2

    if "$@" 2> $dir/err; then
        echo "'$*' succeeded but should have failed"
        return 1
    fi
    cat $dir/err
    grep -E -- "$pattern" $dir/err || return 1
}

# An erasure coded pool of k+m=6 OSDs per zone, over 3 hosts in each
# datacenter: its rule over 2 datacenters cannot be created.
function TEST_enable_names_pool_and_rule() {
    local dir=$1

    setup_two_datacenters $dir || return 1
    ceph osd pool create rep-1zone --pool_type replicated || return 1
    create_ec_pool ec-k4-m2 4 2 || return 1
    expect_error $dir \
        "Error EINVAL: pool 'ec-k4-m2': cannot create crush rule ec-k4-m2-stretch: zone dc[12] has only 3 items of type host; replica 6 per zone requires at least 6 hosts" \
        ceph mon enable_stretch_mode --dividing_bucket datacenter || return 1
    # nothing changed, and the rule made for rep-1zone is gone again
    test "$(ceph osd dump -f json | jq .stretch_mode.stretch_mode_enabled)" == \
         false || return 1
    test "$(pool_field ec-k4-m2 num_zones)" == 1 || return 1
    test "$(pool_field rep-1zone num_zones)" == 1 || return 1
    ceph osd crush rule ls
    ! ceph osd crush rule ls | grep -qx -e rep-1zone -e ec-k4-m2-stretch || \
        return 1
}

# Every pool whose rule cannot be created is named, in pool id order.
function TEST_enable_names_every_pool() {
    local dir=$1

    setup_two_datacenters $dir || return 1
    create_ec_pool ec-k4-m2 4 2 || return 1
    ceph osd pool create rep-1zone --pool_type replicated || return 1
    create_ec_pool ec-k5-m2 5 2 || return 1
    expect_error $dir \
        "Error EINVAL: pool 'ec-k4-m2': cannot create crush rule ec-k4-m2-stretch: zone dc[12] has only 3 items of type host; replica 6 per zone requires at least 6 hosts; pool 'ec-k5-m2': cannot create crush rule ec-k5-m2-stretch: zone dc[12] has only 3 items of type host; replica 7 per zone requires at least 7 hosts$" \
        ceph mon enable_stretch_mode --dividing_bucket datacenter || return 1
    ! grep -q rep-1zone $dir/err || return 1
    ceph osd crush rule ls
    ! ceph osd crush rule ls | grep -qx -e rep-1zone -e 'ec-k.-m2-stretch' || \
        return 1
}

# The same rule, created by ceph osd pool set num_zones.
function TEST_pool_set_num_zones_names_pool_and_rule() {
    local dir=$1

    setup_two_datacenters $dir || return 1
    create_ec_pool ec-k4-m2 4 2 || return 1
    expect_error $dir \
        "Error EINVAL: pool 'ec-k4-m2': cannot create crush rule ec-k4-m2-stretch: zone dc[12] has only 3 items of type host" \
        ceph osd pool set ec-k4-m2 num_zones 2 || return 1
    test "$(pool_field ec-k4-m2 num_zones)" == 1 || return 1
}

# A pool over 2 datacenters that moves to 2 copies in each gets a new rule,
# which needs 2 hosts with an OSD in each datacenter.
function TEST_pool_set_replica_names_pool_and_rule() {
    local dir=$1

    setup_two_datacenters $dir || return 1
    ceph osd pool create rep3 --pool_type replicated --replica 3 \
         --num_zones 2 || return 1
    # dc1 keeps one host with an OSD
    ceph osd crush rm osd.1 || return 1
    ceph osd crush rm osd.2 || return 1
    expect_error $dir \
        "Error EINVAL: pool 'rep3': cannot create crush rule rep3-replica-2: zone dc1 does not have 2 hosts with at least one OSD" \
        ceph osd pool set rep3 replica 2 || return 1
    test "$(pool_field rep3 replica)" == 3 || return 1
}

main mon-stretch-enable-errors "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh mon-stretch-enable-errors.sh"
# End:
