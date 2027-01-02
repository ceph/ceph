#!/usr/bin/env bash
#
# The purged_snaps scrub of a crimson OSD (the counterpart of the Classic
# OSD's SnapMapper::Scrubber, see osd/osd-purged-snaps.sh): the snaps that
# the monitor has purged, but that still have a clone mapped in a PG's
# snap-mapper, are queued to be trimmed again.
#
source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

POOL=test

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7168" # git grep '\<7168\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    # crimson requires msgr2
    CEPH_ARGS+="--ms-bind-msgr2=true --ms-bind-msgr1=false "
    CEPH_ARGS+="--osd_pool_default_crimson=true "
    CEPH_ARGS+="--osd_pool_default_pg_autoscale_mode=off "

    # 'ceph tell osd.N scrub_purged_snaps' would run twice
    export -n CEPH_CLI_TEST_DUP_COMMAND
    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

# seastore: activate_osd() restarts an OSD as a crimson one only if its
# store is seastore, and as a classic OSD otherwise.
# The beacons carry the time of the OSD's last purged_snaps scrub to the
# monitor.
OSD_ARGS="--osd_objectstore=seastore --osd_beacon_report_interval=5"

function setup_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    run_mgr $dir x || return 1
    run_crimson_osd $dir 0 $OSD_ARGS || return 1
    create_pool $POOL 1 1 --autoscale_mode=off || return 1
    ceph osd pool application enable $POOL rados || return 1
    wait_for_clean || return 1
}

# the time of osd.0's last purged_snaps scrub, as the monitor knows it
function last_purged_snaps_scrub() {
    ceph osd dump -f json | jq -r '.osd_xinfo[0].last_purged_snaps_scrub'
}

# wait for the monitor to know of a purged_snaps scrub of osd.0 newer than $1
function wait_for_scrub_after() {
    local before=$1
    local i

    for ((i=0; i < $TIMEOUT; i++)); do
        ceph tell osd.0 send_beacon > /dev/null || return 1
        local now=$(last_purged_snaps_scrub)
        if [ "$now" != "$before" ]; then
            echo "last_purged_snaps_scrub: $before -> $now" >&2
            return 0
        fi
        sleep 1
    done
    echo "last_purged_snaps_scrub is still $before" >&2
    return 1
}

# the number of times that osd.0 reported strays, in its log
function count_strays_reported() {
    local dir=$1

    grep -c "purged snaps with stray clones" $dir/osd.0.log
}

# 'scrub_purged_snaps' scrubs, and the OSD's last scrub time moves on
function TEST_scrub_purged_snaps_command() {
    local dir=$1

    setup_cluster $dir || return 1
    local first=$(last_purged_snaps_scrub)
    for ((i=0; i < $TIMEOUT; i++)); do
        ceph tell osd.0 send_beacon > /dev/null || return 1
        first=$(last_purged_snaps_scrub)
        # still the time of the epoch
        [[ "$first" == 1970-* || "$first" == 0.* ]] || break
        sleep 1
    done
    [[ "$first" == 1970-* || "$first" == 0.* ]] && {
        echo "the first purged_snaps scrub did not complete" >&2
        return 1
    }

    ceph tell osd.0 scrub_purged_snaps || return 1
    wait_for_scrub_after "$first" || return 1
    # nothing was purged: no strays
    test "$(count_strays_reported $dir)" = 0 || return 1
}

# the ids of the clones of the object $1 of the pool (a clone's id is its
# newest snap)
function clone_ids() {
    local obj=$1

    rados -p $POOL listsnaps $obj --format=json 2>/dev/null |
      jq -r '[.clones[] | select(.id != "head") | .id] | join(" ")'
}

# the snap-mapper omap of the (only) PG of the pool, osd.0 being stopped
function snapmapper_tool() {
    local dir=$1
    shift

    _objectstore_tool_nodown $dir 0 --pgid $(get_pgid) snapmapper "$@"
}

function get_pgid() {
    echo "$(ceph osd dump -f json | jq ".pools[] | select(.pool_name == \"$POOL\") | .pool").0"
}

# Create a stray: a purged snap (also for the PG: it has trimmed it), and a
# clone that is still mapped to it. A lost trim leaves such a clone.
#  1. a snap, and a clone for it
#  2. the clone's mappings are removed from the snap-mapper
#  3. the snap is removed: the OSD has nothing to trim
#  4. the mappings are restored
function TEST_stray_clone_is_retrimmed() {
    local dir=$1
    local obj=obj

    setup_cluster $dir || return 1

    rados -p $POOL put $obj /etc/hosts || return 1
    ceph osd pool mksnap $POOL s1 || return 1
    # a write after the snap: the head is cloned
    rados -p $POOL put $obj /etc/hostname || return 1
    local snap=$(clone_ids $obj)
    echo "clone of snap '$snap'" >&2
    test -n "$snap" || return 1
    test "$(echo $snap | wc -w)" = 1 || return 1

    # 2.
    kill_daemons $dir TERM osd.0 >&2 || return 1
    snapmapper_tool $dir list-omap > $dir/mappings || return 1
    cat $dir/mappings >&2
    # the clone's mapping, and its reverse
    test "$(wc -l < $dir/mappings)" = 2 || return 1
    local i=0
    while read -r key ; do
        snapmapper_tool $dir get-omap "$key" > $dir/mapping.$i || return 1
        snapmapper_tool $dir rm-omap "$key" || return 1
        i=$((i + 1))
    done < $dir/mappings
    activate_osd $dir 0 $OSD_ARGS >&2 || return 1
    wait_for_osd up 0 || return 1
    wait_for_clean || return 1

    # 3. the snap is purged, and (with nothing mapped to it) trimmed
    ceph osd pool rmsnap $POOL s1 || return 1
    for ((i=0; i < $TIMEOUT; i++)); do
        test "$(ceph osd dump -f json | jq '.removed_snaps_queue | length')" = 0 && break
        sleep 1
    done
    test "$(ceph osd dump -f json | jq '.removed_snaps_queue | length')" = 0 || return 1
    wait_for_clean || return 1
    sleep 5
    # the clone is left behind
    test "$(clone_ids $obj)" = "$snap" || return 1

    # 4.
    kill_daemons $dir TERM osd.0 >&2 || return 1
    i=0
    while read -r key ; do
        snapmapper_tool $dir set-omap "$key" < $dir/mapping.$i || return 1
        i=$((i + 1))
    done < $dir/mappings
    snapmapper_tool $dir list-omap | diff - $dir/mappings || return 1
    activate_osd $dir 0 $OSD_ARGS >&2 || return 1
    wait_for_osd up 0 || return 1
    wait_for_clean || return 1
    test "$(clone_ids $obj)" = "$snap" || return 1

    # the scrub finds the stray, and the clone is trimmed
    local before=$(count_strays_reported $dir)
    ceph tell osd.0 scrub_purged_snaps || return 1
    test "$(count_strays_reported $dir)" -gt "$before" || return 1
    for ((i=0; i < $TIMEOUT; i++)); do
        test -z "$(clone_ids $obj)" && break
        sleep 1
    done
    test -z "$(clone_ids $obj)" || {
        echo "the clone of snap $snap was not trimmed" >&2
        return 1
    }
    wait_for_clean || return 1

    # and there are no more strays
    kill_daemons $dir TERM osd.0 >&2 || return 1
    test -z "$(snapmapper_tool $dir list-omap)" || return 1
    activate_osd $dir 0 $OSD_ARGS >&2 || return 1
    wait_for_osd up 0 || return 1
    before=$(count_strays_reported $dir)
    ceph tell osd.0 scrub_purged_snaps || return 1
    test "$(count_strays_reported $dir)" = "$before" || return 1
}

# wait for osd.0 to have the cluster's current OSDMap
function wait_for_osd_epoch() {
    local epoch=$(ceph osd dump -f json | jq .epoch)
    local i

    for ((i=0; i < $TIMEOUT; i++)); do
        if [ "$(ceph tell osd.0 status | jq -r .newest_map)" -ge "$epoch" ]; then
            return 0
        fi
        sleep 1
    done
    return 1
}

# While 'nosnaptrim' is set, the OSD does not trim the snaps that were
# removed: their clones stay, and the monitor does not purge them (the
# PGs have not trimmed them). Once the flag is cleared, they are trimmed.
function TEST_nosnaptrim() {
    local dir=$1
    local obj=obj
    local i

    setup_cluster $dir || return 1
    rados -p $POOL put $obj /etc/hosts || return 1
    ceph osd pool mksnap $POOL s1 || return 1
    rados -p $POOL put $obj /etc/hostname || return 1
    local snap=$(clone_ids $obj)
    test -n "$snap" || return 1

    ceph osd set nosnaptrim || return 1
    ceph osd pool rmsnap $POOL s1 || return 1
    wait_for_osd_epoch || return 1
    # (a trim, when not paused, takes a second or two)
    sleep 10
    test "$(clone_ids $obj)" = "$snap" || {
        echo "the clone of snap $snap was trimmed while nosnaptrim is set" >&2
        return 1
    }
    test "$(ceph osd dump -f json | jq '.removed_snaps_queue | length')" != 0 || return 1

    ceph osd unset nosnaptrim || return 1
    for ((i=0; i < $TIMEOUT; i++)); do
        test -z "$(clone_ids $obj)" && break
        sleep 1
    done
    test -z "$(clone_ids $obj)" || {
        echo "the clone of snap $snap was not trimmed once nosnaptrim was cleared" >&2
        return 1
    }
    # and the monitor purges the snap
    for ((i=0; i < $TIMEOUT; i++)); do
        test "$(ceph osd dump -f json | jq '.removed_snaps_queue | length')" = 0 && break
        sleep 1
    done
    test "$(ceph osd dump -f json | jq '.removed_snaps_queue | length')" = 0 || return 1
}

main purged-snaps "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh purged-snaps.sh"
# End:
