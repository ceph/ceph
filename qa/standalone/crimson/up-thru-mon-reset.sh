#!/usr/bin/env bash
# The PGs of a pool over two zones must peer when the mon sessions of the
# crimson OSDs reset just after the pool is created. Creating the first pool
# over two zones engages stretch mode: each mon then closes the session of
# every OSD that is on a mon outside the OSD's zone (the tiebreaker counts as
# outside), and drops the message that came on it. The up_thru requests
# (MOSDAlive) that the OSDs sent just before are lost with the sessions. An
# OSD that does not send them again leaves its PGs in WaitUpThru
# (creating+peering). The OSD has to send its mon reports again on a new
# session, as the classic OSD does from ms_handle_connect().
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/up-thru-mon-reset.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON_A="127.0.0.1:7226" # git grep '\<7226\>' : there must be only one
    export CEPH_MON_B="127.0.0.1:7227" # git grep '\<7227\>' : there must be only one
    export CEPH_MON_C="127.0.0.1:7228" # git grep '\<7228\>' : there must be only one
    export CEPH_MON="$CEPH_MON_A,$CEPH_MON_B,$CEPH_MON_C"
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

# Wait up to $2 seconds until pool $1 has $3 PGs, all of them active.
function wait_for_pool_active() {
    local pool=$1
    local deadline=$((SECONDS + $2))
    local pgs=$3
    while [ $SECONDS -lt $deadline ]; do
        local active=$(timeout 30 ceph pg ls-by-pool $pool -f json 2>/dev/null |
            jq '[.pg_stats[] | select(.state | startswith("active"))] | length')
        [ "$active" = "$pgs" ] && return 0
        sleep 2
    done
    return 1
}

function TEST_up_thru_through_mon_resets() {
    local dir=$1
    local osd
    local pgs=16

    # crimson OSDs create only the PGs of pools with the crimson flag
    run_mon $dir a --public-addr $CEPH_MON_A \
        --osd_pool_default_crimson=true || return 1
    run_mon $dir b --public-addr $CEPH_MON_B \
        --osd_pool_default_crimson=true || return 1
    run_mon $dir c --public-addr $CEPH_MON_C \
        --osd_pool_default_crimson=true || return 1
    wait_for_quorum 300 3 || return 1
    run_mgr $dir x || return 1

    # the OSDs are added to CRUSH below, in their zones
    ceph config set global osd_crush_update_on_start false || return 1
    # debug-osd and debug-monc 1: log the session resets and what is sent
    # again
    for osd in $(seq 0 5); do
        run_crimson_osd $dir $osd --osd-objectstore=cyanstore \
            --crimson-memory=512M --crimson-reactor-backend=epoll \
            --debug-osd=1 --debug-monc=1 || return 1
    done

    # datacenter zone1 has osd.0-2 and its mon a, zone2 osd.3-5 and mon b,
    # and mon c, in zone3, is the tiebreaker
    ceph mon set_location a datacenter=zone1 || return 1
    ceph mon set_location b datacenter=zone2 || return 1
    ceph mon set_location c datacenter=zone3 || return 1
    # the zones are datacenters: osd_pool_default_zone_failure_domain
    for osd in $(seq 0 5); do
        ceph osd crush add osd.$osd 1.0 root=default \
            datacenter=zone$((osd / 3 + 1)) || return 1
    done

    ceph osd erasure-code-profile set ecz_profile plugin=isa k=2 m=1 \
        crush-failure-domain=osd || return 1
    # The pool is the first one over zones: it engages stretch mode, and the
    # mons close the sessions of the OSDs that are on a mon outside their zone.
    # A pool over zones has EC optimizations on.
    local osd_lines=()
    for osd in $(seq 0 5); do
        osd_lines[$osd]=$(wc -l < $dir/osd.$osd.log)
    done
    ceph osd pool create ecz $pgs $pgs erasure ecz_profile --num_zones 2 || return 1

    if ! wait_for_pool_active ecz 120 $pgs; then
        echo "FAIL: not all $pgs PGs of pool ecz are active"
        ceph pg ls-by-pool ecz
        ceph osd dump | grep up_thru
        local stuck=$(ceph pg ls-by-pool ecz -f json |
            jq -r '[.pg_stats[] | select(.state | startswith("active") | not)][0].pgid // empty')
        [ -n "$stuck" ] && timeout 60 ceph pg $stuck query
        return 1
    fi

    for osd in $(seq 0 5); do
        if grep 'Stopping all shards' $dir/osd.$osd.log; then
            echo "osd.$osd crashed"
            return 1
        fi
    done
    # the test is only worth something if mon sessions reset after the pool
    # was created
    local resets=0 again=0
    for osd in $(seq 0 5); do
        resets=$((resets + $(tail -n +$((osd_lines[$osd] + 1)) $dir/osd.$osd.log |
            grep -c 'active conn reset')))
        again=$((again + $(tail -n +$((osd_lines[$osd] + 1)) $dir/osd.$osd.log |
            grep -c 'new mon session: sending the reports again')))
    done
    echo "mon session resets: $resets, reports sent again: $again"
    # Without a reset the test proves nothing. It happens unless every OSD
    # was on its own zone's mon already, about one time in 700.
    if [ $resets -eq 0 ]; then
        echo "FAIL: no mon session reset after the pool was created"
        return 1
    fi
    # an active OSD that gets a new session sends its reports again
    if [ $again -eq 0 ]; then
        echo "FAIL: no OSD sent its mon reports again on a new session"
        return 1
    fi
}

main up-thru-mon-reset "$@"
