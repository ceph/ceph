#!/usr/bin/env bash
#
# A crimson OSD that comes back after the monitor has trimmed the maps
# that follow its newest one stores the maps it is sent, and the store is
# left with a gap in its epochs. Its PGs must skip the missing epochs when
# they advance to the new maps (as the classic OSD does), and not abort
# on the ENOENT of reading a missing map.
#
source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7103" # git grep '\<7103\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    # crimson requires msgr2
    CEPH_ARGS+="--ms-bind-msgr2=true --ms-bind-msgr1=false "
    CEPH_ARGS+="--osd_pool_default_crimson=true "
    CEPH_ARGS+="--osd_pool_default_pg_autoscale_mode=off "

    export -n CEPH_CLI_TEST_DUP_COMMAND
    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function osdmap_epoch() {
    ceph osd dump --format=json | jq '.epoch'
}

function osdmap_first_committed() {
    ceph report 2>/dev/null | jq '.osdmap_first_committed'
}

# fail if osd.$1 is not running, or is not up in the osdmap
function check_osd_alive() {
    local dir=$1
    local id=$2

    if ! kill -0 $(cat $dir/osd.$id.pid) 2>/dev/null ; then
        echo "osd.$id is not running:"
        tail -50 $dir/osd.$id.log
        return 1
    fi
    local up=$(ceph osd dump --format=json |
      jq ".osds[] | select(.osd == $id) | .up")
    if [ "$up" != "1" ] ; then
        echo "osd.$id is not up"
        return 1
    fi
}

function TEST_osdmap_gap() {
    local dir=$1
    local poolname=test
    # the monitor keeps at least 10 maps, and trims as soon as it can
    local mon_args="--mon_min_osdmap_epochs=10 --paxos_service_trim_min=5"
    mon_args+=" --osd_pool_default_size=2 --mon_allow_pool_size_one=true"
    # the monitor trims maps below the OSDs' last clean epoch, which they
    # report in their beacons.
    # seastore: activate_osd() restarts an OSD as a crimson one only if its
    # store is seastore, and as a classic OSD otherwise.
    local osd_args="--osd_objectstore=seastore --osd_beacon_report_interval=5"

    run_mon $dir a $mon_args || return 1
    ceph config set mon mon_allow_pool_delete true || return 1
    run_mgr $dir x || return 1
    for id in 0 1 2 ; do
        run_crimson_osd $dir $id $osd_args || return 1
    done

    create_pool $poolname 8 8 --autoscale_mode=off || return 1
    wait_for_clean || return 1
    for i in $(seq 1 10) ; do
        rados -p $poolname put obj$i /etc/hosts || return 1
    done

    # osd.2 goes away, and has no map newer than this one
    kill_daemons $dir TERM osd.2 || return 1
    local last_seen=$(osdmap_epoch)
    ceph osd down 2 || return 1
    ceph osd out 2 || return 1
    wait_for_clean || return 1

    # make enough new maps for the monitor to trim past last_seen
    local i
    for i in $(seq 1 30) ; do
        ceph osd set noscrub || return 1
        ceph osd unset noscrub || return 1
    done
    local first
    for i in $(seq 1 60) ; do
        first=$(osdmap_first_committed)
        if [ "$first" -gt $((last_seen + 1)) ] ; then
            break
        fi
        sleep 2
    done
    echo "osd.2 last saw epoch $last_seen; the monitor has epochs" \
         "$first..$(osdmap_epoch)"
    if [ "$first" -le $((last_seen + 1)) ] ; then
        echo "the monitor did not trim the maps that osd.2 lacks"
        return 1
    fi

    # osd.2 now gets the maps from $first on, and its PGs must advance
    # across the epochs it has no maps for
    if [ "$(cat $dir/2/type)" != "seastore" ] ; then
        echo "osd.2 is not on seastore: it would return as a classic OSD"
        return 1
    fi
    activate_osd $dir 2 $osd_args || return 1
    ceph osd in 2 || return 1
    wait_for_clean || return 1
    check_osd_alive $dir 2 || return 1

    for i in $(seq 1 10) ; do
        rados -p $poolname get obj$i $dir/obj$i || return 1
        cmp /etc/hosts $dir/obj$i || return 1
    done
}

main osdmap-gap "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh osdmap-gap.sh"
# End:
