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
# The test runs with no auth and with cephx. With cephx, the OSDs also open
# OSD-to-OSD connections between mon sessions, and must build their
# authorizers from the last session.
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
    local args="$CEPH_ARGS"

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs; do
        CEPH_ARGS="$args"
        CEPH_ARGS+="--fsid=$(uuidgen) "
        CEPH_ARGS+="--mon-host=$CEPH_MON "
        case $func in
            *_cephx)
                # the test function creates the keyring
                CEPH_ARGS+="--auth_cluster_required=cephx --auth_service_required=cephx --auth_client_required=cephx "
                CEPH_ARGS+="--keyring=$dir/keyring "
                ;;
            *)
                CEPH_ARGS+="--auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
                ;;
        esac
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

function up_thru_through_mon_resets() {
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
            --debug-osd=1 --debug-monc=1 \
            ${cephx:+--keyring=$dir/$osd/keyring} || return 1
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

function TEST_up_thru_through_mon_resets() {
    local cephx=
    up_thru_through_mon_resets $1
}

# With cephx, an OSD that connects to another OSD between two mon sessions
# must build its authorizer from the last session.
function TEST_up_thru_through_mon_resets_cephx() {
    local dir=$1
    local cephx=true

    # One keyring for the mons, the ceph CLI and the mgr: the mons import
    # its keys when they are created. Each OSD has its own keyring, which
    # run_crimson_osd writes.
    ceph-authtool --create-keyring $dir/keyring --gen-key -n mon. \
        --cap mon 'allow *' || return 1
    ceph-authtool $dir/keyring --gen-key -n client.admin \
        --cap mon 'allow *' --cap osd 'allow *' --cap mgr 'allow *' \
        --cap mds 'allow *' || return 1
    ceph-authtool $dir/keyring --gen-key -n mgr.x \
        --cap mon 'allow profile mgr' --cap osd 'allow *' \
        --cap mds 'allow *' || return 1

    up_thru_through_mon_resets $dir || return 1
    # for the log only: how often it happened
    local osd
    for osd in $(seq 0 5); do
        echo "osd.$osd: $(grep -c 'from the last session' $dir/osd.$osd.log)" \
             "authorizers built between mon sessions"
    done
}

main up-thru-mon-reset "$@"
