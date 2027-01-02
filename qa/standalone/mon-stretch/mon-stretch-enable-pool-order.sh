#!/usr/bin/env bash
#
# ceph mon enable_stretch_mode stretches every pool whatever the order the
# pools were created in. A pool over 2 zones with 3 copies in each gets a rule
# for 2 copies in each and loses its old rule; the pools after it must still
# be checked against the pools as that change leaves them.

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON_A="127.0.0.1:7296" # git grep '\<7296\>' : there must be only one
    export CEPH_MON_B="127.0.0.1:7297" # git grep '\<7297\>' : there must be only one
    export CEPH_MON_C="127.0.0.1:7298" # git grep '\<7298\>' : there must be only one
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
# each of dc1 and dc2 four hosts of one OSD. Only the monitors run: placing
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
    for osd in 0 1 2 3 4 5 6 7; do
        local dc=dc$((osd / 4 + 1))
        test "$(ceph osd create)" == $osd || return 1
        ceph osd crush add osd.$osd 1.0 root=default datacenter=$dc \
             host=$dc-host$((osd % 4)) || return 1
    done
    ceph osd tree
}

function pool_field() {
    ceph osd pool ls detail -f json | \
        jq --arg p $1 ".[]|select(.pool_name==\$p)|.$2"
}

# enable stretch mode, and check that every pool named is in 2 zones and
# that each replicated pool has 2 copies in each
function enable_and_check() {
    ceph mon enable_stretch_mode --dividing_bucket datacenter || return 1
    ceph osd pool ls detail
    test "$(ceph osd dump -f json | jq .stretch_mode.stretch_mode_enabled)" == \
         true || return 1
    local pool
    for pool in "$@"; do
        test "$(pool_field $pool num_zones)" == 2 || return 1
        test "$(pool_field $pool peering_crush_bucket_count)" == 2 || return 1
        if test "$(pool_field $pool type)" == 1; then
            test "$(pool_field $pool replica)" == 2 || return 1
            test "$(pool_field $pool size)" == 4 || return 1
        fi
    done
}

function TEST_replica3_then_replicated() {
    local dir=$1

    setup_two_datacenters $dir || return 1
    ceph osd pool create rep-stretch-pre --pool_type replicated --replica 3 \
         --num_zones 2 || return 1
    ceph osd pool create rep-1zone-pre --pool_type replicated || return 1
    enable_and_check rep-stretch-pre rep-1zone-pre || return 1
    # the replica-3 pool moved to a rule of its own, and its old one is gone
    ceph osd crush rule ls | grep -qx rep-stretch-pre-replica-2 || return 1
    ! ceph osd crush rule ls | grep -qx rep-stretch-pre || return 1
}

function TEST_replica3_then_custom_rule() {
    local dir=$1

    setup_two_datacenters $dir || return 1
    ceph osd pool create rep-stretch-custom --pool_type replicated \
         --replica 3 --num_zones 2 || return 1
    ceph osd crush rule create-replicated custom-1zone default host || return 1
    ceph osd pool create rep-1zone-custom --pool_type replicated \
         --crush_rule custom-1zone || return 1
    enable_and_check rep-stretch-custom rep-1zone-custom || return 1
}

function TEST_replica3_then_erasure() {
    local dir=$1

    setup_two_datacenters $dir || return 1
    ceph osd pool create rep-stretch-before-ec --pool_type replicated \
         --replica 3 --num_zones 2 || return 1
    ceph osd pool create ec-1zone-after --pool_type erasure || return 1
    ceph osd pool set ec-1zone-after allow_ec_optimizations true || return 1
    enable_and_check rep-stretch-before-ec ec-1zone-after || return 1
}

function TEST_replica3_then_replica3() {
    local dir=$1

    setup_two_datacenters $dir || return 1
    ceph osd pool create rep-stretch-1 --pool_type replicated --replica 3 \
         --num_zones 2 || return 1
    ceph osd pool create rep-stretch-2 --pool_type replicated --replica 3 \
         --num_zones 2 || return 1
    enable_and_check rep-stretch-1 rep-stretch-2 || return 1
}

# the order that worked before
function TEST_replicated_then_replica3() {
    local dir=$1

    setup_two_datacenters $dir || return 1
    ceph osd pool create rep-1zone-before --pool_type replicated || return 1
    ceph osd pool create rep-stretch --pool_type replicated --replica 3 \
         --num_zones 2 || return 1
    enable_and_check rep-1zone-before rep-stretch || return 1
}

main mon-stretch-enable-pool-order "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh mon-stretch-enable-pool-order.sh"
# End:
