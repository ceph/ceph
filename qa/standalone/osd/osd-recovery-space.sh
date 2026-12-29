#!/usr/bin/env bash
#
# Copyright (C) 2018 Red Hat <contact@redhat.com>
#
# Author: David Zafman <dzafman@redhat.com>
#
# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Library Public License as published by
# the Free Software Foundation; either version 2, or (at your option)
# any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU Library Public License for more details.
#

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7221" # git grep '\<7221\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    CEPH_ARGS+="--osd_max_backfills=10 "
    CEPH_ARGS+="--osd_mclock_override_recovery_settings=true "
    export objects=600
    export poolprefix=test

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}


function get_num_in_state() {
    local state=$1
    local expression
    expression+="select(contains(\"${state}\"))"
    ceph --format json pg dump pgs 2>/dev/null | \
        jq ".pg_stats | [.[] | .state | $expression] | length"
}


function wait_for_state() {
    local state=$1
    local cur_in_state
    local -a delays=($(get_timeout_delays $2 5))
    local -i loop=0

    flush_pg_stats || return 1
    while test $(get_num_pgs) == 0 ; do
	sleep 1
    done

    while true ; do
        cur_in_state=$(get_num_in_state ${state})
        test $cur_in_state -gt 0 && break
        if (( $loop >= ${#delays[*]} )) ; then
            ceph pg dump pgs
            return 1
        fi
        sleep ${delays[$loop]}
        loop+=1
    done
    return 0
}


function wait_for_recovery_toofull() {
    local timeout=$1
    wait_for_state recovery_toofull $timeout
    local ret=$?
    if [ $ret -ne 0 ]; then
      echo "Error: Recovery toofull timeout"
      return 1
    fi
}


# Create 1 pools with size 1
# set ful-ratio to 50%
# Write data 600 5K (3000K)
# Inject fake_statfs_for_testing to 3600K (83% full)
# Incresase the pool size to 2
# The pool shouldn't have room to recovery
function TEST_recovery_test_simple() {
    local dir=$1
    local pools=1
    local OSDS=2

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    export CEPH_ARGS

    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_osd $dir $osd || return 1
    done

    ceph osd set-nearfull-ratio .40
    ceph osd set-backfillfull-ratio .45
    ceph osd set-full-ratio .50

    for p in $(seq 1 $pools)
    do
      create_pool "${poolprefix}$p" 1 1
      ceph osd pool set "${poolprefix}$p" size 1 --yes-i-really-mean-it
    done

    wait_for_clean || return 1

    dd if=/dev/urandom of=$dir/datafile bs=1024 count=5
    for o in $(seq 1 $objects)
    do
      rados -p "${poolprefix}$p" put obj$o $dir/datafile
    done

    for o in $(seq 0 $(expr $OSDS - 1))
    do
      ceph tell osd.$o injectargs '--fake_statfs_for_testing 3686400' || return 1
    done
    sleep 5

    # Throttle recovery so that the target OSD's full-status check (driven by
    # the periodic osd_stat/heartbeat update, ~every few seconds) reliably
    # fires and marks the OSD full *while recovery is still in progress*.
    # fake_statfs_for_testing only reports the OSD as full once the recovered
    # data has actually landed, so on fast hardware the small (~3MB) recovery
    # can complete (PG active+clean) before the OSD ever reports itself full,
    # and recovery_toofull never triggers. 
    for o in $(seq 0 $(expr $OSDS - 1))
    do
      ceph tell osd.$o injectargs '--osd_recovery_sleep 0.05' || return 1
    done

    ceph pg dump pgs

    for p in $(seq 1 $pools)
    do
      ceph osd pool set "${poolprefix}$p" size 2
    done

    # If this times out, we'll detected errors below
    wait_for_recovery_toofull 120
    if [ $? -ne 0 ]; then
      echo "Error: Recovery toofull timeout"
      return 1
    fi

    ERRORS=0
    if [ "$(ceph pg dump pgs | grep +recovery_toofull | wc -l)" != "1" ];
    then
      echo "One pool should have been in recovery_toofull"
      ERRORS="$(expr $ERRORS + 1)"
    fi

    ceph pg dump pgs
    ceph status
    ceph status --format=json-pretty > $dir/stat.json

    eval SEV=$(jq '.health.checks.PG_RECOVERY_FULL.severity' $dir/stat.json)
    if [ "$SEV" != "HEALTH_ERR" ]; then
      echo "PG_RECOVERY_FULL severity $SEV not HEALTH_ERR"
      ERRORS="$(expr $ERRORS + 1)"
    fi
    eval MSG=$(jq '.health.checks.PG_RECOVERY_FULL.summary.message' $dir/stat.json)
    if [ "$MSG" != "Full OSDs blocking recovery: 1 pg recovery_toofull" ]; then
      echo "PG_RECOVERY_FULL message '$MSG' mismatched"
      ERRORS="$(expr $ERRORS + 1)"
    fi
    rm -f $dir/stat.json

    if [ $ERRORS != "0" ];
    then
      return 1
    fi

    for i in $(seq 1 $pools)
    do
      delete_pool "${poolprefix}$i"
    done
    kill_daemons $dir || return 1
}


# The number of recovery reservations (held or queued) in an OSD
function count_reservations() {
    local osd=$1
    ceph tell osd.$osd dump_recovery_reservations | \
        jq '[.. | objects | select(has("item")) | .item] | length'
}


# Wait for an OSD to have the specified number of recovery reservations
function wait_for_reservations() {
    local osd=$1
    local expected=$2
    local -a delays=($(get_timeout_delays 30 .1))
    local -i loop=0

    while test "$(count_reservations $osd)" != "$expected" ; do
        if (( $loop >= ${#delays[*]} )) ; then
            ceph tell osd.$osd dump_recovery_reservations
            return 1
        fi
        sleep ${delays[$loop]}
        loop+=1
    done
}


# Mark an OSD as full while a PG is waiting for its recovery reservations.
# The PG should give up on its reservations and become recovery_toofull, then
# recover once the OSD is no longer full.
#
# $2: the role ("primary" or "replica") of the OSD that does not grant
#     reservations. This determines whether the PG is waiting for its local or
#     for its remote reservation.
function recovery_toofull_while_waiting() {
    local dir=$1
    local blocking=$2
    local poolname=${poolprefix}1
    local OSDS=2

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_osd $dir $osd --osd_recovery_retry_interval=5 || return 1
    done

    create_pool $poolname 1 1
    ceph osd pool set $poolname size 1 --yes-i-really-mean-it || return 1
    wait_for_clean || return 1
    dd if=/dev/urandom of=$dir/datafile bs=1024 count=5
    for o in $(seq 1 20)
    do
      rados -p $poolname put obj$o $dir/datafile || return 1
    done

    local primary=$(get_primary $poolname obj1)
    local replica=$(expr 1 - $primary)
    local blocker=${!blocking}

    # no reservation is granted if below this priority
    ceph tell osd.$blocker config set osd_min_recovery_priority 255 || return 1
    ceph osd pool set $poolname size 2 || return 1
    wait_for_state recovery_wait 60 || return 1
    # (the PG is already in recovery_wait before the replica gets the request)
    wait_for_reservations $blocker 1 || return 1

    # full only after the PG has started waiting
    ceph tell osd.$replica injectfull full || return 1
    wait_for_health OSD_FULL || return 1
    wait_for_state recovery_toofull 60 || return 1
    test "$(get_num_in_state recovery_wait)" = "0" || return 1
    for osd in $primary $replica
    do
      wait_for_reservations $osd 0 || return 1
    done

    # Still full: no recovery, even if the reservations are now available
    ceph tell osd.$blocker config set osd_min_recovery_priority 0 || return 1
    sleep 10
    flush_pg_stats || return 1
    test "$(get_num_in_state recovery_toofull)" = "1" || return 1

    ceph tell osd.$replica injectfull none || return 1
    wait_for_clean || return 1

    delete_pool $poolname
    kill_daemons $dir || return 1
}


function TEST_recovery_toofull_waiting_for_local() {
    recovery_toofull_while_waiting $1 primary || return 1
}


function TEST_recovery_toofull_waiting_for_remote() {
    recovery_toofull_while_waiting $1 replica || return 1
}


main osd-recovery-space "$@"

# Local Variables:
# compile-command: "make -j4 && ../qa/run-standalone.sh osd-recovery-space.sh"
# End:
