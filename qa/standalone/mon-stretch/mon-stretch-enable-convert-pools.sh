#!/usr/bin/env bash

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON_A="127.0.0.1:7293" # git grep '\<7293\>' : there must be only one
    export CEPH_MON_B="127.0.0.1:7294" # git grep '\<7294\>' : there must be only one
    export CEPH_MON_C="127.0.0.1:7295" # git grep '\<7295\>' : there must be only one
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

function pool_field() {
    ceph osd pool ls detail -f json | jq -r --arg p $1 ".[]|select(.pool_name==\$p)|.$2"
}

function rule_name() {
    ceph osd crush rule dump -f json | jq -r --argjson id $1 '.[]|select(.rule_id==$id)|.rule_name'
}

# Two datacenters of three hosts with one OSD each, and three monitors: one
# in each datacenter and the tiebreaker in a third location. No OSD runs:
# the monitors only check the CRUSH map.
function setup_two_datacenters() {
    local dir=$1

    run_mon $dir a --public-addr $CEPH_MON_A || return 1
    run_mon $dir b --public-addr $CEPH_MON_B || return 1
    run_mon $dir c --public-addr $CEPH_MON_C || return 1
    wait_for_quorum 300 3 || return 1
    ceph mon set election_strategy connectivity || return 1

    for dc in dc1 dc2; do
        ceph osd crush add-bucket $dc datacenter || return 1
        ceph osd crush move $dc root=default || return 1
    done
    for host in 1 2 3 4 5 6; do
        local dc=dc1
        if [ $host -gt 3 ]; then
            dc=dc2
        fi
        ceph osd crush add-bucket node-$host host || return 1
        ceph osd crush move node-$host datacenter=$dc || return 1
        local id=$(ceph osd new $(uuidgen)) || return 1
        ceph osd crush add osd.$id 1.0 host=node-$host || return 1
    done
    ceph mon set_location a datacenter=dc1 host=node-1 || return 1
    ceph mon set_location b datacenter=dc2 host=node-4 || return 1
    ceph mon set_location c datacenter=arbiter host=node-7 || return 1
}

# ceph mon enable_stretch_mode gives a pool over two zones with three
# replicas in each a rule of two replicas in each, and removes its old rule.
# The pools after it in the OSDMap, single-zone erasure coded and replicated
# pools and another such pool, must then still be converted: they were
# checked against the old rule of the first pool, which was gone, and
# refused with "crush rule <rule> does not place the pool in 2 buckets of type
# datacenter".
function TEST_enable_stretch_mode_after_replica_change() {
    local dir=$1

    setup_two_datacenters $dir || return 1

    # in pool id order, the order enable_stretch_mode changes them in
    ceph osd pool create rep3 8 8 replicated --num_zones 2 --replica 3 \
        --zone_failure_domain datacenter || return 1
    ceph osd pool create ec1 8 8 erasure --k 2 --m 1 --num_zones 1 \
        --osd_failure_domain osd || return 1
    ceph osd pool set ec1 allow_ec_optimizations true || return 1
    ceph osd pool create rep1 8 8 replicated --num_zones 1 || return 1
    ceph osd pool create rep3b 8 8 replicated --num_zones 2 --replica 3 \
        --zone_failure_domain datacenter || return 1
    ceph osd pool ls detail
    test "$(pool_field ec1 num_zones)" == 1 || return 1
    test "$(pool_field rep1 num_zones)" == 1 || return 1
    test "$(pool_field rep3 replica)" == 3 || return 1
    test "$(pool_field rep3b replica)" == 3 || return 1
    local rep3_rule=$(pool_field rep3 crush_rule)
    local rep3b_rule=$(pool_field rep3b crush_rule)
    test "$(rule_name $rep3_rule)" == rep3 || return 1
    test "$(rule_name $rep3b_rule)" == rep3b || return 1

    if ! ceph mon enable_stretch_mode --dividing_bucket datacenter \
            > $dir/out 2>&1; then
        cat $dir/out
        return 1
    fi
    cat $dir/out
    grep "stretch mode is enabled; 4 pool(s) changed" $dir/out || return 1
    ceph osd pool ls detail
    ceph osd crush rule ls

    for pool in rep3 ec1 rep1 rep3b; do
        test "$(pool_field $pool num_zones)" == 2 || return 1
    done
    for pool in rep3 rep1 rep3b; do
        test "$(pool_field $pool replica)" == 2 || return 1
        test "$(pool_field $pool size)" == 4 || return 1
    done
    test "$(pool_field ec1 size)" == 6 || return 1
    test "$(rule_name $(pool_field ec1 crush_rule))" == ec1-stretch || return 1
    test "$(rule_name $(pool_field rep1 crush_rule))" == rep1 || return 1
    test "$(rule_name $(pool_field rep3 crush_rule))" == rep3-replica-2 || return 1
    test "$(rule_name $(pool_field rep3b crush_rule))" == rep3b-replica-2 || return 1
    # the old rules of the pools over zones are gone
    ! ceph osd crush rule ls | grep -qx rep3 || return 1
    ! ceph osd crush rule ls | grep -qx rep3b || return 1
}

main mon-stretch-enable-convert-pools "$@"
