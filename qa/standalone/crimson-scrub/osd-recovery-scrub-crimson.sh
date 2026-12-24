#! /usr/bin/env bash
#
# Copyright (C) 2017 Red Hat <contact@redhat.com>
# Copyright (C) 2024 Red Hat <contact@redhat.com> - Crimson adaptation
#
# Crimson adaptation: Based on osd-recovery-scrub.sh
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

    # Parse --debug and --noremove flags (may appear anywhere in the argument list).
    # --debug:    append --debug to CRIMSON_EXTRA_OPTS so only run_crimson_osd
    #             picks it up.  Must NOT go into EXTRA_OPTS because run_mon,
    #             run_mgr, etc. pass EXTRA_OPTS to ceph-mon/ceph-mgr which do
    #             not accept a bare --debug flag (they require --debug-<subsystem>).
    # --noremove: set NOREMOVE=1 so teardown() in ceph-helpers.sh skips "rm -fr $dir".
    local new_args=()
    for arg in "$@"; do
        case "$arg" in
            --debug)    CRIMSON_EXTRA_OPTS+=" --debug" ;;
            --noremove) NOREMOVE=1 ;;
            *)          new_args+=("$arg") ;;
        esac
    done
    set -- "${new_args[@]}"

    export CEPH_MON="127.0.0.1:7146" # git grep '\<7146\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    # Crimson requires msgr2
    CEPH_ARGS+="--ms-bind-msgr2=true --ms-bind-msgr1=false "
    # Critical: Mark pools as crimson-compatible by default
    CEPH_ARGS+="--osd_pool_default_crimson=true "
    # Disable PG autoscale for crimson (not supported yet)
    CEPH_ARGS+="--osd_pool_default_pg_autoscale_mode=off "

    export -n CEPH_CLI_TEST_DUP_COMMAND
    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}

    local passed=()
    local failed=()
    for func in $funcs ; do
        if ! setup $dir ; then
            echo "SETUP FAILED for $func — skipping"
            failed+=("$func (setup failed)")
            continue
        fi
        if $func $dir ; then
            passed+=("$func")
        else
            echo "FAILED: $func"
            failed+=("$func")
            display_logs $dir
        fi
        teardown $dir || true
    done

    echo ""
    echo "======== TEST RESULTS ========"
    echo "PASSED (${#passed[@]}):"
    for f in "${passed[@]}"; do echo "  [PASS] $f"; done
    echo "FAILED (${#failed[@]}):"
    for f in "${failed[@]}"; do echo "  [FAIL] $f"; done
    echo "=============================="

    if [ ${#failed[@]} -ne 0 ]; then
        return 1
    fi
}

function apply_crimson_config() {
    # Apply critical configurations that vstart.sh sets via config assimilate-conf
    # These are needed for proper Crimson operation and peering
    ceph config set mon mon_osd_reporter_subtree_level osd || return 1
    ceph config set mon mon_data_avail_warn 2 || return 1
    ceph config set mon mon_data_avail_crit 1 || return 1
    ceph config set mon mon_allow_pool_delete true || return 1
    ceph config set mon mon_allow_pool_size_one true || return 1
    ceph config set osd osd_scrub_load_threshold 2000 || return 1
    ceph config set osd osd_debug_op_order true || return 1
    ceph config set osd osd_debug_misdirected_ops true || return 1
}

# Simple test for "recovery in progress. Only high priority scrubs allowed."
# OSD::sched_scrub() called on all OSDs during ticks
function TEST_recovery_scrub_1() {
    local dir=$1
    local poolname=test

    TESTDATA="testdata.$$"
    OSDS=4
    PGS=1
    OBJECTS=100
    ERRORS=0

    setup $dir || return 1
    run_mon $dir a --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    apply_crimson_config || return 1
    run_mgr $dir x || return 1
    local ceph_osd_args="--osd_scrub_during_recovery=false "
    ceph_osd_args+="--osd-scrub-interval-randomize-ratio=0 "
    ceph_osd_args+="--osd_scrub_backoff_ratio=0 "
    ceph_osd_args+="--osd_stats_update_period_not_scrubbing=3 "
    ceph_osd_args+="--osd_stats_update_period_scrubbing=2"
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
        run_crimson_osd $dir $osd $ceph_osd_args || return 1
    done

    # Create a pool with $PGS pgs
    create_pool $poolname $PGS $PGS --autoscale_mode=off || return 1
    wait_for_clean || return 1
    poolid=$(ceph osd dump | grep "^pool.*[']test[']" | awk '{ print $2 }')

    ceph pg dump pgs

    dd if=/dev/urandom of=$TESTDATA bs=1M count=50
    for i in $(seq 1 $OBJECTS)
    do
        rados -p $poolname put obj${i} $TESTDATA
    done
    rm -f $TESTDATA

    ceph osd pool set $poolname size 4

    # Wait for recovery to start
    set -o pipefail
    count=0
    while(true)
    do
      if ceph --format json pg dump pgs |
        jq '.pg_stats | [.[] | .state | contains("recovering")]' | grep -q true
      then
        break
      fi
      sleep 2
      if test "$count" -eq "10"
      then
        echo "Recovery never started"
        return 1
      fi
      count=$(expr $count + 1)
    done
    set +o pipefail
    ceph pg dump pgs

    sleep 10

    declare -a err_strings
    err_strings[0]="recovery in progress.*scrubs"

    for osd in $(seq 0 $(expr $OSDS - 1))
    do
        grep "recovery in progress.*scrubs" $dir/osd.${osd}.log
    done
    for err_string in "${err_strings[@]}"
    do
        found=false
	count=0
        for osd in $(seq 0 $(expr $OSDS - 1))
        do
            if grep -q "$err_string" $dir/osd.${osd}.log
            then
                found=true
		count=$(expr $count + 1)
            fi
        done
        if [ "$found" = "false" ]; then
            echo "Missing log message '$err_string'"
            ERRORS=$(expr $ERRORS + 1)
        fi
        [ $count -eq $OSDS ] || return 1
    done

    teardown $dir || return 1

    if [ $ERRORS != "0" ];
    then
        echo "TEST FAILED WITH $ERRORS ERRORS"
        return 1
    fi

    echo "TEST PASSED"
    return 0
}

##
# a modified version of wait_for_scrub(), which terminates if the Primary
# of the to-be-scrubbed PG changes
#
# Given the *last_scrub*, wait for scrub to happen on **pgid**. It
# will fail if scrub does not complete within $TIMEOUT seconds. The
# repair is complete whenever the **get_last_scrub_stamp** function
# reports a timestamp different from the one given in argument.
#
# @param pgid the id of the PG
# @param the primary OSD when started
# @param last_scrub timestamp of the last scrub for *pgid*
# @return 0 on success, 1 on error
#
function wait_for_scrub_mod() {
    local pgid=$1
    local orig_primary=$2
    local last_scrub="$3"
    local sname=${4:-last_scrub_stamp}

    for ((i=0; i < $TIMEOUT; i++)); do
        sleep 0.2
        if test "$(get_last_scrub_stamp $pgid $sname)" '>' "$last_scrub" ; then
            return 0
        fi
        sleep 1
        # are we still the primary?
        local current_primary=`./bin/ceph pg $pgid query | jq '.acting[0]' `
        if [ $orig_primary != $current_primary ]; then
            echo $orig_primary no longer primary for $pgid
            return 0
        fi
    done
    return 1
}

##
# A modified version of pg_scrub()
#
# Run scrub on **pgid** and wait until it completes. The pg_scrub
# function will fail if repair does not complete within $TIMEOUT
# seconds. The pg_scrub is complete whenever the
# **get_last_scrub_stamp** function reports a timestamp different from
# the one stored before starting the scrub, or whenever the Primary
# changes.
#
# @param pgid the id of the PG
# @return 0 on success, 1 on error
#
function pg_scrub_mod() {
    local pgid=$1
    # wait for 'clean' state of the PG. Operator scrub commands are rejected
    # *and not remembered* if the PG is not clean
    wait_for_pg_clean $pgid
    wait_for_pg_clean $pgid || return 1

    local last_scrub=$(get_last_scrub_stamp $pgid)
    # locate the primary
    local my_primary=`./bin/ceph pg $pgid query | jq '.acting[0]' `
    local recovery=false
    ceph pg scrub $pgid
    #ceph --format json pg dump pgs | jq ".pg_stats | .[] | select(.pgid == \"$pgid\") | .state"
    if ceph --format json pg dump pgs | jq ".pg_stats | .[] | select(.pgid == \"$pgid\") | .state" | grep -q recovering
    then
      recovery=true
    fi
    wait_for_scrub_mod $pgid $my_primary "$last_scrub" || return 1
    if test $recovery = "true"
    then
      return 2
    fi
}

# Same as wait_background() except that it checks for exit code 2 and bumps recov_scrub_count
function wait_background_check() {
    # We extract the PIDS from the variable name
    pids=${!1}

    return_code=0
    for pid in $pids; do
        wait $pid
	retcode=$?
	if test $retcode -eq 2
	then
	  recov_scrub_count=$(expr $recov_scrub_count + 1)
	elif test $retcode -ne 0
	then
            # If one process failed then return 1
            return_code=1
        fi
    done

    # We empty the variable reporting that all process ended
    eval "$1=''"

    return $return_code
}

main osd-recovery-scrub-crimson "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && \
#    ../qa/run-standalone.sh osd-recovery-scrub-crimson.sh"
# End: